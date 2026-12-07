use super::*;
use bifrost_types::{AccountErrorBuilder, AccountOperation, AuthCause, PrimaryCause};

use crate::delivery::tests::account_change_checkpoint;
fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

pub(super) fn scope_tokens() -> ScopeTokens {
    Arc::new(StdMutex::new(HashMap::new()))
}

/// A worker-route reopen sender and the receiver its requests land on, as a
/// consumer assembling the multiplexer outside the engine would build it.
pub(super) fn reopen_channel(
    capacity: usize,
) -> (ReopenSender, tokio::sync::mpsc::Receiver<ReopenRequest>) {
    let (tx, rx) = tokio::sync::mpsc::channel(capacity);
    (tx.into(), rx)
}

#[test]
fn registry_replacement_and_scope_restart_retire_poll_ownership() {
    for replace_account in [false, true] {
        let cursors = CursorRegistry::new();
        let scope = CursorScope::Account;
        let cursor = crate::test_common::cursor_for(&scope, b"initial");
        cursors.put(cursor.clone());
        let tokens = scope_tokens();
        let token = CancellationToken::new();
        tokens.lock().expect("tokens").insert(
            scope.clone(),
            ScopeToken {
                generation: ScopeTokenGeneration::mint(),
                token: token.clone(),
                ownership: cursors.poll_registration(&scope).map(|(owner, _)| owner),
                wake: mpsc::channel(1).0,
            },
        );
        retire_stale_scope_token(&tokens, &cursors, &scope);
        assert!(!token.is_cancelled());
        assert!(tokens.lock().expect("tokens").contains_key(&scope));
        assert!(cursors.put(crate::test_common::cursor_for(&scope, b"replacement")));
        retire_stale_scope_token(&tokens, &cursors, &scope);
        assert!(
            !token.is_cancelled(),
            "cursor replacement keeps the poll owner"
        );
        if replace_account {
            let replacement = CursorRegistry::new();
            replacement.put(cursor);
            cursors.replace_topology_preserving_cursors(&replacement);
        } else {
            cursors.delete(&scope);
            cursors.put(cursor);
        }
        retire_stale_scope_token(&tokens, &cursors, &scope);
        assert!(token.is_cancelled(), "end the old provider's poll task");
        assert!(!tokens.lock().expect("tokens").contains_key(&scope));
    }
}

#[tokio::test]
async fn fresh_bad_checkpoint_terminates_only_its_cursor_scope() {
    let scope = CursorScope::Account;
    let cursor = crate::test_common::cursor_for(&scope, b"initial");
    let mut invalid = cursor.clone();
    invalid.envelope_version = bifrost_types::TraitEnvelopeVersion::new(u32::MAX);
    let mut account = crate::test_common::StubAccount::new(vec![scope.clone()]);
    account.changes_hook = Some(Arc::new(move |_| {
        vec![SyncEvent::Done(Some(Checkpoint::Change(invalid.clone())))]
    }));
    let cursors = Arc::new(CursorRegistry::new());
    cursors.put(cursor.clone());
    let delivery = Arc::new(ChangeDelivery::with_ring_capacity(4));
    let mut rx = delivery.observe();
    let (boundary, view) = crate::cancel::Boundary::new();
    let (priority, _priority) = watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth) = watch::channel(None);
    let control = SyncControl::new(AccountId("fresh".into()), boundary, priority, bandwidth);
    let generation = cursors.drive_generation(&scope);
    let result = drive_changes_stream(
        &account,
        scope.clone(),
        cursor,
        cursors,
        delivery,
        view,
        control,
        generation,
    )
    .await;
    let Err(Error::Account(error)) = result else {
        panic!("expected contract failure")
    };
    assert!(matches!(
        crate::recovery::plan_recovery(error.clone()),
        crate::recovery::RecoveryPlan::Terminal(_)
    ));
    assert_eq!(
        error.scope(),
        Some(&bifrost_types::ErrorScope::Cursor(scope))
    );
    assert!(matches!(
        &*rx.try_recv().expect("termination published").event,
        SyncEvent::Terminated(_)
    ));
}

/// The driven scope's identity a poll drive samples before its fence check.
fn drive_identity() -> (
    crate::cursor::LifecycleEpoch,
    crate::cursor::ScopeIncarnation,
) {
    (
        crate::cursor::LifecycleEpoch::for_test(2),
        crate::cursor::ScopeIncarnation::for_test(5),
    )
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_scope_does_not_wait_out_its_retry_hint() {
    let scope = CursorScope::Account;
    let (reopen_tx, _reopen_rx) = reopen_channel(1);
    let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Server(
        bifrost_types::ServerCause::RateLimited {
            throttle: Default::default(),
            retry_hint: Some(bifrost_types::RetryHint::After(
                std::time::Duration::from_secs(600),
            )),
        },
    ))
    .try_build()
    .expect("valid rate-limited server error");
    let scope_cancel = CancellationToken::new();
    scope_cancel.cancel();

    let started = tokio::time::Instant::now();
    let recovery = handle_drive_outcome(
        &scope,
        Ok(ChangesEvent::Terminated(error)),
        false,
        (
            crate::types::AccountGeneration::for_test(7),
            drive_identity(),
            CursorRegistry::new().drive_generation(&CursorScope::Account),
        ),
        &reopen_tx,
        &AccountId("cancelled".into()),
        &crate::throttle::ThrottleBucket::default(),
        &CancellationToken::new(),
        &scope_cancel,
    )
    .await;

    assert_eq!(recovery.exit, Some(PollExit::Retire));
    assert!(
        started.elapsed() < std::time::Duration::from_secs(600),
        "the cancelled scope must not sleep off the provider hint"
    );
}

#[tokio::test(start_paused = true)]
async fn account_error_from_driver_routes_through_recovery_plan() {
    let scope = CursorScope::Account;
    let cursors = CursorRegistry::new();
    cursors.put(match account_change_checkpoint(b"unchanged") {
        Checkpoint::Change(cursor) => cursor,
        _ => unreachable!(),
    });
    let (reopen_tx, mut reopen_rx) = reopen_channel(1);
    let error = crate::engine_errors::cursor_decode_failure(AccountOperation::SyncChanges);
    let recovery = handle_drive_outcome(
        &scope,
        Err(Error::Account(error.clone())),
        false,
        (
            crate::types::AccountGeneration::for_test(7),
            drive_identity(),
            CursorRegistry::new().drive_generation(&CursorScope::Account),
        ),
        &reopen_tx,
        &AccountId("routing".into()),
        &crate::throttle::ThrottleBucket::default(),
        &CancellationToken::new(),
        &CancellationToken::new(),
    )
    .await;

    assert!(recovery.exit.is_none());
    let request = reopen_rx.try_recv().expect("engine directive forwarded");
    assert!(matches!(
        request,
        ReopenRequest::Recovery { error: routed, stamp: Stamp::Incarnation(generation), .. }
            if routed.kind() == error.kind() && generation == crate::types::AccountGeneration::for_test(7)
    ));
}

/// A poll task is nobody's detach worker, so an engine directive parked
/// on a full reopen channel (the listener alive but busy) must be freed
/// by shutdown alone, leaving the scope retired.
#[tokio::test(start_paused = true)]
async fn shutdown_unparks_an_engine_directive_send_against_a_full_reopen_channel() {
    let (reopen_tx, reopen_rx) = reopen_channel(1);
    reopen_tx
        .try_send(ReopenRequest::ScopeCreated {
            scope: CursorScope::Account,
        })
        .expect("prefill");
    let shutdown = CancellationToken::new();
    let task = tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            let error = crate::engine_errors::cursor_decode_failure(AccountOperation::SyncChanges);
            handle_drive_outcome(
                &CursorScope::Account,
                Err(Error::Account(error)),
                false,
                (
                    crate::types::AccountGeneration::for_test(7),
                    drive_identity(),
                    CursorRegistry::new().drive_generation(&CursorScope::Account),
                ),
                &reopen_tx,
                &AccountId("parked".into()),
                &crate::throttle::ThrottleBucket::default(),
                &shutdown,
                &CancellationToken::new(),
            )
            .await
            .exit
        }
    });
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(!task.is_finished(), "parked on the full channel");
    shutdown.cancel();
    let exit = tokio::time::timeout(Duration::from_secs(60), task)
        .await
        .expect("shutdown frees the send")
        .expect("task");
    assert_eq!(exit, Some(PollExit::Retire));
    drop(reopen_rx);
}

/// Exercise the poll producer, not just its recovery projection: terminal
/// exit must install the verdict in the registry shared with reconciliation.
#[tokio::test]
async fn terminal_drive_outcome_parks_the_scope_instead_of_retiring_it() {
    let scope = CursorScope::Account;
    let (reopen_tx, mut reopen_rx) = reopen_channel(1);
    let error = AccountErrorBuilder::new(PrimaryCause::Auth(AuthCause::Expired))
        .operation(AccountOperation::SyncChanges)
        .try_build()
        .expect("valid terminal authentication error");
    let mut stub = crate::test_common::StubAccount::new(vec![scope.clone()]);
    stub.changes_hook = Some(Arc::new(move |_| {
        vec![SyncEvent::Terminated(error.clone())]
    }));
    let account: Arc<dyn Account> = Arc::new(stub);
    let account = Arc::new(ArcSwap::from_pointee(crate::types::Incarnation::new(
        account,
        crate::types::Incarnation::initial_generation(),
    )));
    let cursors = Arc::new(CursorRegistry::new());
    cursors.put(crate::test_common::cursor_for(&scope, b"live"));
    let (boundary, view) = crate::cancel::Boundary::new();
    let (priority, _) = watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _) = watch::channel(None);
    let account_id = AccountId("terminal".into());
    let control = SyncControl::new(account_id.clone(), boundary, priority, bandwidth);
    let delivery = Arc::new(ChangeDelivery::with_ring_capacity(4));
    let _events = delivery.observe();
    let scheduler = crate::scheduler::Scheduler::new(
        crate::types::SchedulerConfig::default(),
        crate::scheduler::BudgetGate::new(crate::scheduler::ConcurrencyBudget::default()),
    );
    let exit = spawn_scope_poll_inner(
        account_id,
        account,
        Arc::clone(&cursors),
        MultiplexerConfig::default(),
        view,
        delivery,
        control,
        CancellationToken::new(),
        cursors
            .poll_registration(&scope)
            .map(|(ownership, token)| (token.child_token(), ownership))
            .expect("poll registered"),
        reopen_tx,
        Arc::new(crate::throttle::ThrottleBucket::default()),
        scheduler,
        scope.clone(),
        mpsc::channel(1).1,
    )
    .await;

    assert_eq!(exit, PollExit::Park);
    assert!(cursors.scope_is_parked(&scope));
    assert!(
        reopen_rx.try_recv().is_err(),
        "terminal errors must not be handed to the reopen listener"
    );
}

pub(super) fn track(tokens: &ScopeTokens, scope: &CursorScope) -> ScopeTokenGeneration {
    let generation = ScopeTokenGeneration::mint();
    tokens.lock().expect("poisoned").insert(
        scope.clone(),
        ScopeToken {
            generation,
            token: CancellationToken::new(),
            ownership: None,
            wake: mpsc::channel(1).0,
        },
    );
    generation
}

/// The ordinary case: a task that is still the registered owner
/// clears its own entry, so the 1s scan can respawn the scope.
#[test]
fn an_exiting_poll_task_retires_its_own_token() {
    let tokens = scope_tokens();
    let scope = CursorScope::Account;
    let generation = track(&tokens, &scope);

    retire_scope_token(&tokens, &scope, generation);

    assert!(tokens.lock().expect("poisoned").is_empty());
}

/// The interleaving that produced duplicate poll tasks: task A
/// exits while its scope is momentarily absent from the cursor
/// registry, the scan spawns B under the same key, and A's cleanup
/// then lands. Removing by key would evict B, leaving it untracked
/// and the next scan free to spawn a third live poll for one
/// scope - two concurrent producers on a lane+scope the checkpoint
/// supersession rule assumes has exactly one.
#[test]
fn an_exiting_poll_task_does_not_retire_its_successors_token() {
    let tokens = scope_tokens();
    let scope = CursorScope::Account;
    let departing = track(&tokens, &scope);
    let successor = track(&tokens, &scope);
    assert_ne!(departing, successor);

    retire_scope_token(&tokens, &scope, departing);

    let guard = tokens.lock().expect("poisoned");
    let entry = guard.get(&scope).expect("the successor stays tracked");
    assert_eq!(entry.generation, successor);
}

/// A cancelled entry left behind by a `ScopeLifecycle::Deleted` or
/// a `restart_scope_admitted` is still the successor's to own; the departing
/// task must not remove it on the strength of the cancel flag
/// alone.
#[test]
fn retirement_ignores_the_cancellation_flag() {
    let tokens = scope_tokens();
    let scope = CursorScope::Folder(bifrost_types::FolderId("Inbox".into()));
    let departing = track(&tokens, &scope);
    let successor = track(&tokens, &scope);
    tokens
        .lock()
        .expect("poisoned")
        .get(&scope)
        .expect("successor")
        .cancel();

    retire_scope_token(&tokens, &scope, departing);

    let guard = tokens.lock().expect("poisoned");
    assert_eq!(
        guard
            .get(&scope)
            .expect("successor still tracked")
            .generation,
        successor
    );
}

#[test]
fn cadence_halves_on_change() {
    let cur = AdaptiveCadence {
        interval: ms(800),
        no_change_streak: 3,
    };
    let next = Multiplexer::updated_cadence(cur, true, ms(100), ms(60_000));
    assert_eq!(next.interval, ms(400));
    assert_eq!(next.no_change_streak, 0);
}

#[test]
fn cadence_doubles_after_five_idle() {
    let mut c = AdaptiveCadence {
        interval: ms(500),
        no_change_streak: 0,
    };
    for _ in 0..4 {
        c = Multiplexer::updated_cadence(c, false, ms(100), ms(60_000));
        assert_eq!(c.interval, ms(500));
    }
    c = Multiplexer::updated_cadence(c, false, ms(100), ms(60_000));
    assert_eq!(c.interval, ms(1000));
    assert_eq!(c.no_change_streak, 0);
}

#[test]
fn cadence_respects_floor_and_ceiling() {
    let c = AdaptiveCadence {
        interval: ms(150),
        no_change_streak: 0,
    };
    let next = Multiplexer::updated_cadence(c, true, ms(200), ms(60_000));
    assert_eq!(next.interval, ms(200));
    let c = AdaptiveCadence {
        interval: ms(30_000),
        no_change_streak: 4,
    };
    let next = Multiplexer::updated_cadence(c, false, ms(100), ms(30_000));
    assert_eq!(next.interval, ms(30_000));
}

/// A lifecycle delete cancels the scope's poll task AND retires its
/// registry entry. Cancelling without retiring leaves a cancelled
/// token behind, and `spawn_missing_scope_polls` then sees an entry
/// for the scope and never respawns it if the scope comes back.
#[test]
fn cancelling_a_scope_token_also_retires_its_entry() {
    let tokens: ScopeTokens = Arc::new(StdMutex::new(HashMap::new()));
    let scope = CursorScope::Account;
    let token = CancellationToken::new();
    tokens.lock().expect("poisoned").insert(
        scope.clone(),
        ScopeToken {
            generation: ScopeTokenGeneration(7),
            token: token.clone(),
            ownership: None,
            wake: mpsc::channel(1).0,
        },
    );

    cancel_scope_token(&tokens, &scope);

    assert!(token.is_cancelled(), "the poll task must be cancelled");
    assert!(
        !tokens.lock().expect("poisoned").contains_key(&scope),
        "a cancelled scope must leave no entry blocking a later respawn"
    );
}

/// Retirement is generation-checked, so a late retirement from a
/// previous incarnation cannot delete a freshly spawned task's entry.
#[test]
fn a_stale_retirement_leaves_the_current_entry_alone() {
    let tokens: ScopeTokens = Arc::new(StdMutex::new(HashMap::new()));
    let scope = CursorScope::Account;
    tokens.lock().expect("poisoned").insert(
        scope.clone(),
        ScopeToken {
            generation: ScopeTokenGeneration(9),
            token: CancellationToken::new(),
            ownership: None,
            wake: mpsc::channel(1).0,
        },
    );

    retire_scope_token(&tokens, &scope, ScopeTokenGeneration(8));

    assert!(
        tokens.lock().expect("poisoned").contains_key(&scope),
        "an older generation must not retire the current entry"
    );
}

fn replacement_test_mux(
    stub: crate::test_common::StubAccount,
) -> (Multiplexer, crate::delivery::ChangesReceiver) {
    let account_id = AccountId("replacement".into());
    let (boundary, view) = crate::cancel::Boundary::new();
    let (priority, _) = watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _) = watch::channel(None);
    let generation = crate::types::Incarnation::initial_generation();
    let delivery = Arc::new(ChangeDelivery::with_ring_capacity(8));
    let rx = delivery.observe();
    let scheduler = crate::scheduler::Scheduler::new(
        crate::types::SchedulerConfig::default(),
        crate::scheduler::BudgetGate::new(crate::scheduler::ConcurrencyBudget {
            global: 1,
            ..Default::default()
        }),
    );
    let control = SyncControl::new(account_id.clone(), boundary, priority, bandwidth);
    (
        Multiplexer {
            account_id,
            account: Arc::new(ArcSwap::from_pointee(crate::types::Incarnation::new(
                Arc::new(stub),
                generation,
            ))),
            account_generation: watch::channel(generation).1,
            cursors: Arc::new(CursorRegistry::new()),
            config: MultiplexerConfig::default(),
            boundary: view,
            delivery,
            control,
            shutdown: CancellationToken::new(),
            reopen_tx: reopen_channel(1).0,
            scope_tokens: scope_tokens(),
            throttles: Arc::new(crate::throttle::ThrottleBucket::default()),
            scheduler,
        },
        rx,
    )
}

#[tokio::test]
async fn register_cursor_cuts_the_drive_waiting_for_scheduler_admission() {
    use crate::cursor::DriveOutcome;
    use crate::scheduler::WorkKind;
    use crate::test_common::{StubAccount, cursor_for};

    let scope = CursorScope::Account;
    let driven = Arc::new(StdMutex::new(Vec::new()));
    let mut stub = StubAccount::new(vec![scope.clone()]);
    stub.changes_hook = Some(Arc::new({
        let driven = Arc::clone(&driven);
        move |cursor| {
            driven
                .lock()
                .expect("driven")
                .push(cursor.server_state.bytes.clone());
            vec![SyncEvent::Done(None)]
        }
    }));
    let (mux, mut events) = replacement_test_mux(stub);
    let lane = crate::LaneGeneration::default();
    mux.register_cursor(cursor_for(&scope, b"old"), lane)
        .expect("initial cursor");
    let old = mux.cursors.drive_generation(&scope);
    let blocker = mux
        .scheduler
        .budget()
        .acquire(&mux.account_id, WorkKind::Sync)
        .await
        .expect("hold budget");
    let gate = crate::engine::drive_start::DriveStart {
        current: &mux.account,
        control: &mux.control,
        scheduler: &mux.scheduler,
        throttles: &mux.throttles,
        account_id: &mux.account_id,
        shutdown: &mux.shutdown,
    };
    {
        let drive = mux.cursors.with_drive_entry(&scope, |_, _| async {
            let _admitted = gate
                .admit_drive(bifrost_types::ThrottleWork::Scope(&scope), WorkKind::Sync)
                .await;
            panic!("the old drive reached scheduler admission");
        });
        let mut drive = std::pin::pin!(drive);
        assert!(futures::poll!(&mut drive).is_pending(), "old drive queued");
        mux.register_cursor(cursor_for(&scope, b"new"), lane)
            .expect("replace cursor");
        assert!(matches!(
            futures::poll!(&mut drive),
            std::task::Poll::Ready(DriveOutcome::Superseded)
        ));
    }
    let stale = mux.cursors.publish_if_drive_generation(
        Some(cursor_for(&scope, b"stale")),
        &scope,
        old,
        || panic!("old status was published"),
    );
    assert_eq!(stale, None::<()>);
    assert!(events.try_recv().is_err());
    assert_eq!(
        mux.cursors.snapshot(&scope).unwrap().server_state.bytes,
        b"new"
    );
    assert!(driven.lock().expect("driven").is_empty());

    drop(blocker);
    let shutdown = mux.shutdown.clone();
    let poll = tokio::spawn(mux.run());
    let _ = events.recv().await.expect("replacement drive published");
    assert_eq!(&*driven.lock().expect("driven"), &[b"new".to_vec()]);
    shutdown.cancel();
    poll.await.expect("multiplexer stopped");
}

#[tokio::test]
async fn public_replacements_refuse_outstanding_and_owed_restart_retirement() {
    use crate::PurgeLane;
    use crate::test_common::{StubAccount, cursor_for};

    let scope = CursorScope::Account;
    let (mux, _events) = replacement_test_mux(StubAccount::new(vec![scope.clone()]));
    let store = crate::engine::writer::FencedStore::claim(
        Arc::new(crate::InMemoryCheckpointStore::new()),
        &mux.account_id,
    )
    .await
    .expect("claim store");
    let store = Arc::new(store);
    mux.control.bind_retirement_store(&store);
    let lane = crate::LaneGeneration::default();
    mux.register_cursor(cursor_for(&scope, b"old"), lane)
        .expect("initial cursor");
    let retired = mux.cursors.drive_generation(&scope);
    let op = mux
        .cursors
        .retire_for_restart(&scope, Some(retired), &mux.control)
        .flatten()
        .expect("restart reserved an op");
    let replacement = cursor_for(&scope, b"new");
    let assert_refused = || {
        assert!(matches!(
            mux.register_cursor(replacement.clone(), lane),
            Err(Error::LaneRetirementPending)
        ));
        assert!(matches!(
            mux.fuse_inventory_done(&scope, Some(Checkpoint::Change(replacement.clone())), lane),
            Err(Error::LaneRetirementPending)
        ));
        assert!(!mux.cursors.put(replacement.clone()));
        assert_eq!(
            mux.cursors
                .publish_if_generation(Some(replacement.clone()), retired.registry, || {
                    panic!("refused replacement invoked the callback")
                }),
            None::<()>
        );
        assert_eq!(
            mux.cursors.publish_if_drive_generation(
                Some(replacement.clone()),
                &scope,
                mux.cursors.drive_generation(&scope),
                || panic!("refused drive replacement invoked the callback"),
            ),
            None::<()>
        );
        assert!(mux.cursors.snapshot(&scope).is_none());
    };
    assert_refused();

    let mut ledger = store
        .get_ledger(&mux.account_id)
        .await
        .expect("load ledger");
    ledger.owe_retirement(scope.clone(), PurgeLane::Change, op);
    store
        .put_ledger(&mux.account_id, ledger)
        .await
        .expect("persist owed retirement");
    mux.control.lane_retirements().finish(op);
    assert_refused();
}

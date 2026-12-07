//! Which cursor, scope lifecycle and account replacement a queued recovery
//! directive may act on, and how a declined capability downgrade of a
//! cursorless scope is kept and announced.

use super::*;
use crate::engine::supervisor::{Stamp, scope_identity};
use crate::test_common as common;
use std::sync::atomic::{AtomicUsize, Ordering};

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(bifrost_types::FolderId(name.into()))
}

async fn turns() {
    for _ in 0..30 {
        tokio::task::yield_now().await;
    }
}

fn scoped_error(cause: bifrost_types::StateCause, scope: &CursorScope) -> AccountError {
    bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(cause))
        .operation(bifrost_types::AccountOperation::SyncChanges)
        .scope(ErrorScope::Cursor(scope.clone()))
        .try_build()
        .expect("valid scoped error")
}

fn revoked(scope: &CursorScope) -> AccountError {
    scoped_error(
        bifrost_types::StateCause::ScopeRevoked {
            scope: scope.clone(),
        },
        scope,
    )
}

fn capability_lost(scope: &CursorScope) -> AccountError {
    scoped_error(
        bifrost_types::StateCause::ScopeCapabilityLost {
            scope: scope.clone(),
        },
        scope,
    )
}

async fn attach(
    label: &str,
    factory: Arc<dyn bifrost_types::AccountFactory>,
) -> (SyncEngine, Arc<AccountSlot>, AccountId) {
    let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let id = AccountId(label.into());
    engine.attach(id.clone(), factory).await.expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    (engine, slot, id)
}

/// A quarantine raised by a drive of one cursor, queued while the scope was
/// deleted and established again at the same lifecycle epoch (an
/// establish-if-absent restoring it, say), must not quarantine the restored
/// cursor: the epoch did not move and the account was not replaced, so only
/// the cursor's registry incarnation tells the two apart. The same directive
/// stamped with the cursor actually registered still quarantines it.
///
/// Ablation: dropping the incarnation comparison from `stale_attribution`
/// quarantines the restored cursor.
#[tokio::test(start_paused = true)]
async fn a_queued_quarantine_spares_a_cursor_restored_since_its_drive() {
    let scope = folder("restored");
    let account = Arc::new(common::StubAccount::new(vec![scope.clone()]));
    let (engine, slot, id) = attach(
        "stale-quarantine",
        Arc::new(common::StubFactory::queue(vec![account])),
    )
    .await;
    let generation = slot.current.load().generation();
    let drove = scope_identity(&slot.cursors, &scope).expect("registered at attach");
    let request = |identity| ReopenRequest::Recovery {
        scope: Some(scope.clone()),
        error: revoked(&scope),
        stamp: Stamp::for_drive(
            generation,
            &scope,
            identity,
            slot.cursors.drive_generation(&scope),
            Some(&scope),
        ),
    };

    let cursor = slot.cursors.snapshot(&scope).expect("cursor");
    slot.cursors.delete(&scope);
    slot.cursors.put(cursor);
    let restored = scope_identity(&slot.cursors, &scope).expect("restored");
    assert_eq!(restored.0, drove.0, "the restore kept the lifecycle epoch");
    assert_ne!(restored.1, drove.1, "the restore minted a new incarnation");

    crate::engine::supervisor::dispatch(
        &slot,
        request(drove).into(),
        slot.deferred_schema_reset.completed(),
    )
    .await;
    assert!(
        slot.cursors.snapshot(&scope).is_some(),
        "a quarantine about the replaced cursor disabled the restored one"
    );
    assert_eq!(slot.cursors.lifecycle_epoch(&scope), drove.0);

    crate::engine::supervisor::dispatch(
        &slot,
        request(restored).into(),
        slot.deferred_schema_reset.completed(),
    )
    .await;
    assert!(slot.cursors.snapshot(&scope).is_none());
    engine.detach(&id).await.expect("detach");
}

/// A drive's directive about another scope carries no identity for it.
#[test]
fn a_drive_stamps_scope_identity_only_for_the_scope_it_drove() {
    let generation = crate::types::AccountGeneration::for_test(3);
    let identity = (
        crate::cursor::LifecycleEpoch::for_test(1),
        crate::cursor::ScopeIncarnation::for_test(4),
    );
    let driven = folder("driven");
    let drive = crate::cursor::CursorRegistry::new().drive_generation(&driven);
    assert_eq!(
        Stamp::for_drive(generation, &driven, identity, drive, Some(&folder("other"))),
        Stamp::Incarnation(generation)
    );
    assert_eq!(
        Stamp::for_drive(generation, &driven, identity, drive, None),
        Stamp::Incarnation(generation)
    );
    assert_eq!(
        Stamp::for_drive(generation, &driven, identity, drive, Some(&driven)),
        Stamp::Scope {
            generation,
            incarnation: identity.1,
            epoch: identity.0,
            drive: Some(drive),
        }
    );
}

/// A push refusal or campaign revocation sampled when it reached the engine,
/// queued while its scope was restored at the same lifecycle epoch, spares the
/// restored cursor; one sampled after the restore still quarantines it.
///
/// Ablation: stamping `Stamp::Incarnation` in `Stamp::at_receipt` (the stamp
/// push lanes and campaigns carried before) quarantines the restored cursor.
#[tokio::test(start_paused = true)]
async fn a_queued_receipt_stamped_quarantine_spares_a_cursor_restored_since() {
    let scope = folder("restored");
    let account = Arc::new(common::StubAccount::new(vec![scope.clone()]));
    let (engine, slot, id) = attach(
        "stale-receipt-quarantine",
        Arc::new(common::StubFactory::queue(vec![account])),
    )
    .await;
    let generation = slot.current.load().generation();
    let request = || ReopenRequest::Recovery {
        scope: Some(scope.clone()),
        error: revoked(&scope),
        stamp: Stamp::at_receipt(generation, &slot.cursors, Some(&scope), &revoked(&scope)),
    };
    let received = request();

    let cursor = slot.cursors.snapshot(&scope).expect("cursor");
    slot.cursors.delete(&scope);
    slot.cursors.put(cursor);

    crate::engine::supervisor::dispatch(
        &slot,
        received.into(),
        slot.deferred_schema_reset.completed(),
    )
    .await;
    assert!(
        slot.cursors.snapshot(&scope).is_some(),
        "a refusal received before the restore disabled the restored cursor"
    );

    crate::engine::supervisor::dispatch(
        &slot,
        request().into(),
        slot.deferred_schema_reset.completed(),
    )
    .await;
    assert!(slot.cursors.snapshot(&scope).is_none());
    engine.detach(&id).await.expect("detach");
}

#[tokio::test]
async fn restored_scope_walk_quarantine_rechecks_vacancy_under_the_establishment_owner() {
    let scope = folder("restored");
    let account = Arc::new(common::StubAccount::new(vec![]));
    let (engine, slot, id) = attach(
        "walk-recovery-owner",
        Arc::new(common::StubFactory::queue(vec![account])),
    )
    .await;
    let generation = slot.current.load().generation();
    let epoch = slot.cursors.lifecycle_epoch(&scope);
    let fence = slot.coverage.scope_fence(&scope);
    for park_after_restore in [false, true] {
        slot.cursors.delete(&scope);
        let stamp = Stamp::for_scope(generation, &slot.cursors, &scope, epoch);
        let owner = slot
            .coverage
            .establishment_owner(&scope)
            .acquire_preempting()
            .await;
        let mut recover = std::pin::pin!(slot.recover_walk(
            revoked(&scope),
            generation,
            (scope.clone(), epoch, stamp),
            fence,
            slot.deferred_schema_reset.completed(),
        ));
        assert!(futures::poll!(&mut recover).is_pending());
        let restored = common::cursor_for(&scope, b"restored");
        assert!(slot.cursors.put(restored.clone()));
        if park_after_restore {
            slot.cursors.delete(&scope);
        }
        drop(owner);
        recover.await;
        assert_eq!(slot.cursors.lifecycle_epoch(&scope), epoch);
        assert_eq!(
            slot.cursors.snapshot(&scope),
            (!park_after_restore).then_some(restored)
        );
    }
    let current = Stamp::for_scope(generation, &slot.cursors, &scope, epoch);
    slot.recover_walk(
        revoked(&scope),
        generation,
        (scope.clone(), epoch, current),
        fence,
        slot.deferred_schema_reset.completed(),
    )
    .await;
    assert_ne!(slot.cursors.lifecycle_epoch(&scope), epoch);
    engine.detach(&id).await.expect("detach");
}

#[tokio::test]
async fn scope_attribution_spares_a_cursor_restored_after_an_inline_refusal() {
    fn refusal() -> AccountError {
        revoked(&folder("shared"))
    }

    let scope = folder("shared");
    let mut account = common::StubAccount::new(vec![]);
    account.establish_error = Some(refusal);
    let (engine, slot, id) = attach(
        "inline-recovery-owner",
        Arc::new(common::StubFactory::queue(vec![Arc::new(account)])),
    )
    .await;
    let writer = slot.writer();
    let ctx = slot.recovery(&writer);
    let epoch = ctx.cursors.lifecycle_epoch(&scope);
    let fence = ctx.coverage.scope_fence(&scope);
    let reopen = ctx.reopen_lock.lock().await;
    let mut repair = std::pin::pin!(re_establish_scope_with_backoff(
        &ctx,
        scope.clone(),
        &ctx.control,
        fence,
        Continuation {
            epoch,
            origin: Origin::Resume
        },
    ));
    // The repair holds the owner across its first writer exchange. Queue the
    // install before it can return the refusal and reacquire the owner.
    assert!(futures::poll!(&mut repair).is_pending());
    let owner = ctx.coverage.establishment_owner(&scope);
    let mut install = std::pin::pin!(owner.acquire_preempting());
    assert!(futures::poll!(&mut install).is_pending());
    let restored = common::cursor_for(&scope, b"restored");
    tokio::join!(repair, async {
        let _owner = install.await;
        assert!(ctx.cursors.put(restored.clone()));
    });
    assert_eq!(ctx.cursors.snapshot(&scope), Some(restored));
    assert_eq!(ctx.cursors.lifecycle_epoch(&scope), epoch);
    // A refusal of the current registration still takes the folder offline.
    re_establish_scope_with_backoff(
        &ctx,
        scope.clone(),
        &ctx.control,
        fence,
        Continuation {
            epoch,
            origin: Origin::Resume,
        },
    )
    .await;
    assert!(ctx.cursors.snapshot(&scope).is_none());
    drop(reopen);
    engine.detach(&id).await.expect("detach");
}

/// Receipt stamps require an exact target even when the scope is vacant.
#[test]
fn a_receipt_stamp_names_only_the_directive_target() {
    let generation = crate::types::AccountGeneration::for_test(3);
    let cursors = crate::cursor::CursorRegistry::new();
    let scope = folder("unregistered");
    assert!(matches!(
        Stamp::at_receipt(generation, &cursors, Some(&scope), &revoked(&scope)),
        Stamp::VacantScope { .. }
    ));
    assert_eq!(
        Stamp::at_receipt(
            generation,
            &cursors,
            Some(&folder("other")),
            &revoked(&scope)
        ),
        Stamp::Incarnation(generation)
    );
    assert_eq!(
        Stamp::at_receipt(generation, &cursors, None, &revoked(&scope)),
        Stamp::Incarnation(generation)
    );
}

/// Serves its accounts in order. While the second open (the strategy
/// downgrade's own restart, holding the reopen lock) is in flight it queues a
/// consumer reattach on that lock, which therefore runs between the restart's
/// cutover and the tail's scope repair.
struct ReattachDuringRestart {
    accounts: std::sync::Mutex<std::collections::VecDeque<Arc<common::StubAccount>>>,
    opened: AtomicUsize,
    slot: Arc<std::sync::OnceLock<Arc<AccountSlot>>>,
}

impl bifrost_types::AccountFactory for ReattachDuringRestart {
    fn open(
        &self,
        _account_id: AccountId,
    ) -> bifrost_types::AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        let account = self
            .accounts
            .lock()
            .expect("accounts")
            .pop_front()
            .expect("an account to open");
        if self.opened.fetch_add(1, Ordering::SeqCst) == 1
            && let Some(slot) = self.slot.get()
        {
            let slot = Arc::clone(slot);
            tokio::spawn(async move {
                let writer = slot.writer();
                let ctx = slot.recovery(&writer);
                if let Ok((guard, activity, next)) =
                    crate::engine::reattach::open_replacement(&ctx).await
                    && let Ok(committed) =
                        crate::engine::reattach::reattach_account(&ctx, guard, activity, next).await
                {
                    drop(writer);
                    let _ = committed.answer().await;
                }
            });
        }
        Box::pin(async move {
            let account: Arc<dyn Account> = account;
            Ok(bifrost_types::OpenedAccount::complete(account))
        })
    }
}

/// An unattributed strategy downgrade (a consumer injection) whose own restart
/// is followed by another replacement before its trailing scope repair takes
/// the reopen lock must not restart the scope on that later account. Only the
/// generation the restart reported installing identifies it; the request has
/// no stamp to take a successor of.
///
/// Ablation: restoring the stamp-successor check restarts the scope on the
/// third account, replacing its cursor incarnation.
#[tokio::test(start_paused = true)]
async fn an_unattributed_downgrade_tail_declines_after_a_later_replacement() {
    let scope = folder("downgraded");
    let discovering = || Arc::new(common::StubAccount::new(vec![scope.clone()]));
    let third = discovering();
    let slot_cell = Arc::new(std::sync::OnceLock::new());
    let (engine, slot, id) = attach(
        "downgrade-tail-replaced",
        Arc::new(ReattachDuringRestart {
            accounts: std::sync::Mutex::new(
                [discovering(), discovering(), Arc::clone(&third)].into(),
            ),
            opened: AtomicUsize::new(0),
            slot: Arc::clone(&slot_cell),
        }),
    )
    .await;
    slot_cell.set(Arc::clone(&slot)).ok().expect("set once");
    let _consumer = engine.account_changes_stream(&id).expect("subscribe");
    let first = slot.current.load().generation();
    let before = crate::engine::supervisor::current_scope_incarnation(&slot.cursors, &scope)
        .expect("discovered at attach");
    let error = scoped_error(
        bifrost_types::StateCause::StrategyFailure {
            downgrade: bifrost_types::StrategyDowngrade::CondstoreToBasic,
        },
        &scope,
    );
    {
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        assert!(ctx.expected_generation.is_none(), "unattributed");
        let followup = handle_account_error(&ctx, None, error).await;
        assert!(matches!(followup, RecoveryFollowUp::None));
    }
    turns().await;
    assert_eq!(
        slot.current.load().generation(),
        first.successor().successor(),
        "the queued reattach ran after the restart's cutover"
    );
    // A scope restart deletes and re-establishes the cursor, minting a new
    // registry incarnation; both cutovers carried the original one.
    assert_eq!(
        crate::engine::supervisor::current_scope_incarnation(&slot.cursors, &scope),
        Some(before),
        "the tail restarted the scope on an account its restart did not install"
    );
    drop(third);
    engine.detach(&id).await.expect("detach");
}

fn downgrade_warnings(rx: &mut crate::ChangesReceiver) -> usize {
    let mut count = 0;
    while let Ok(event) = rx.try_recv() {
        if let SyncEvent::Warning(warning) = &*event.event
            && matches!(
                warning.kind,
                bifrost_types::WarningKind::Engine(
                    bifrost_types::EngineNotice::ScopeCapabilityDowngraded
                )
            )
        {
            count += 1;
        }
    }
    count
}

/// A capability downgrade of a cursorless scope (no poll will raise it again)
/// declined under a pause parks the scope's restart, as a declined
/// `RestartScope` does, and announces the downgrade once at the decline,
/// since the parked restart that runs after resume announces nothing. A
/// registered scope declined the same way is neither parked nor announced:
/// its poll re-raises the directive.
///
/// Ablation: returning nothing from the arm on a declined repair leaves no
/// park and no warning.
#[tokio::test(start_paused = true)]
async fn a_declined_capability_downgrade_of_a_cursorless_scope_parks_and_announces() {
    let cursorless = folder("cursorless");
    let registered = folder("registered");
    let account = Arc::new(common::StubAccount::new(vec![registered.clone()]));
    let (engine, slot, id) = attach(
        "downgrade-declined",
        Arc::new(common::StubFactory::queue(vec![account])),
    )
    .await;
    let mut rx = engine.account_changes_stream(&id).expect("subscribe");
    slot.control
        .engine_pause(PauseReason::OperatorOverrideRequired);
    turns().await;
    let writer = slot.writer();
    let ctx = slot.recovery(&writer);

    let followup =
        handle_account_error(&ctx, Some(registered.clone()), capability_lost(&registered)).await;
    assert!(matches!(followup, RecoveryFollowUp::None));
    assert_eq!(ctx.deferred_repairs.parked_repair(&registered), None);
    assert!(slot.cursors.snapshot(&registered).is_some());
    assert_eq!(downgrade_warnings(&mut rx), 0);

    let followup =
        handle_account_error(&ctx, Some(cursorless.clone()), capability_lost(&cursorless)).await;
    assert!(matches!(followup, RecoveryFollowUp::None));
    assert_eq!(
        ctx.deferred_repairs.parked_repair(&cursorless),
        Some(ScopeRepair::Restart),
        "the declined downgrade of a cursorless scope is parked"
    );
    assert_eq!(downgrade_warnings(&mut rx), 1);
    drop(ctx);
    engine.detach(&id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn a_restart_waiting_for_its_owner_spares_a_replaced_cursor() {
    let scope = folder("replaced");
    let account = Arc::new(common::StubAccount::new(vec![scope.clone()]));
    let (engine, slot, id) = attach(
        "stale-restart",
        Arc::new(common::StubFactory::queue(vec![account])),
    )
    .await;
    let stamp = Stamp::for_drive(
        slot.current.load().generation(),
        &scope,
        scope_identity(&slot.cursors, &scope).expect("registered"),
        slot.cursors.drive_generation(&scope),
        Some(&scope),
    );
    let owner = slot
        .coverage
        .establishment_owner(&scope)
        .acquire_preempting()
        .await;
    let restart = crate::engine::supervisor::dispatch(
        &slot,
        ReopenRequest::Recovery {
            scope: Some(scope.clone()),
            error: crate::engine_errors::restart_scope_error(
                scope.clone(),
                bifrost_types::AccountOperation::SyncChanges,
            ),
            stamp,
        }
        .into(),
        slot.deferred_schema_reset.completed(),
    );
    let mut restart = std::pin::pin!(restart);
    assert!(
        futures::poll!(&mut restart).is_pending(),
        "restart waits for its owner"
    );
    let replacement = common::cursor_for(&scope, b"replacement");
    assert!(slot.cursors.put(replacement.clone()));
    let generation = slot.cursors.drive_generation(&scope);
    let coverage_fence = slot.coverage.scope_fence(&scope);
    drop(owner);
    restart.await;
    assert_eq!(slot.cursors.snapshot(&scope), Some(replacement));
    assert_eq!(slot.cursors.drive_generation(&scope), generation);
    assert_eq!(slot.coverage.scope_fence(&scope), coverage_fence);
    engine.detach(&id).await.expect("detach");
}

/// A walk's verdict loses its authority under the scope's owner when the
/// coverage fence it walked under moved, even with the scope still vacant at
/// the same drive generation (a lineage begin), and the loss for the fence
/// alone hands the scope on through the producer's `superseded` flag, as
/// dispatch's `stale_attribution` does.
///
/// Ablation: without the fence comparison in `attribution_lost` the moved
/// fence is not seen and the old verdict would condemn or reset the new
/// lineage.
#[tokio::test]
async fn a_walk_verdict_loses_authority_under_the_owner_when_its_fence_moved() {
    let scope = folder("relineaged");
    let account = Arc::new(common::StubAccount::new(vec![]));
    let (engine, slot, id) = attach(
        "walk-fence-owner-recheck",
        Arc::new(common::StubFactory::queue(vec![account])),
    )
    .await;
    let generation = slot.current.load().generation();
    let epoch = slot.cursors.lifecycle_epoch(&scope);
    let stamp = Stamp::for_scope(generation, &slot.cursors, &scope, epoch);
    let fence = slot.coverage.scope_fence(&scope);
    let superseded = std::sync::atomic::AtomicBool::new(false);
    let writer = slot.writer();
    let mut ctx = slot.recovery(&writer);
    stamp.apply(&mut ctx, Some(&scope));
    ctx.attributed_fence = Some(fence);
    ctx.superseded = Some(&superseded);
    assert!(!scoped::attribution_lost(&ctx, &scope));
    assert!(!superseded.load(Ordering::Relaxed));
    let drive = slot.cursors.drive_generation(&scope);
    slot.coverage.raise_scope_fence(&scope);
    assert_eq!(slot.cursors.drive_generation(&scope), drive);
    assert!(slot.cursors.snapshot(&scope).is_none());
    assert!(scoped::attribution_lost(&ctx, &scope));
    assert!(superseded.load(Ordering::Relaxed));
    drop(ctx);
    engine.detach(&id).await.expect("detach");
}

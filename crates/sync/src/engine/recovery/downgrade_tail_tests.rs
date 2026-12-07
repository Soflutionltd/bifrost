//! The strategy-downgrade tail: which scope cursor its trailing repair may
//! reset, and when the downgrade is announced.

use super::*;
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

fn downgrade(scope: &CursorScope) -> AccountError {
    bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
        bifrost_types::StateCause::StrategyFailure {
            downgrade: bifrost_types::StrategyDowngrade::CondstoreToBasic,
        },
    ))
    .operation(bifrost_types::AccountOperation::SyncChanges)
    .scope(ErrorScope::Cursor(scope.clone()))
    .try_build()
    .expect("valid scoped error")
}

fn strategy_warnings(rx: &mut crate::ChangesReceiver) -> usize {
    let mut count = 0;
    while let Ok(event) = rx.try_recv() {
        if let SyncEvent::Warning(warning) = &*event.event
            && matches!(warning.kind, bifrost_types::WarningKind::StrategyDowngraded)
        {
            count += 1;
        }
    }
    count
}

/// What every open after the attach does.
enum Later {
    /// Refuse it, so the account restart exhausts its budget.
    Refuse,
    /// Run `action`, then serve the next account. The open runs inside the
    /// restart, under the reopen lock it holds, so the action lands after the
    /// tail's sample and before the cutover and the tail, deterministically,
    /// and within the generation the cutover installs (which carries the live
    /// cursor and its incarnation).
    DuringOpen {
        accounts: std::sync::Mutex<std::collections::VecDeque<Arc<common::StubAccount>>>,
        action: Action,
    },
}

enum Action {
    /// Delete and reinsert `scope`'s cursor, as a restart or a restored
    /// quarantine does, recording the incarnation that minted.
    Restore {
        scope: CursorScope,
        restored: Arc<std::sync::OnceLock<crate::cursor::ScopeIncarnation>>,
    },
    /// Move `scope`'s lifecycle epoch, as a quarantine does.
    Quarantine { scope: CursorScope },
    /// Nothing: the open only serves the next account.
    Nothing,
}

impl Action {
    fn run(&self, slot: &AccountSlot) {
        match self {
            Self::Restore { scope, restored } => {
                let cursor = slot.cursors.snapshot(scope).expect("registered cursor");
                slot.cursors.delete(scope);
                slot.cursors.put(cursor);
                let minted =
                    crate::engine::supervisor::current_scope_incarnation(&slot.cursors, scope)
                        .expect("restored");
                assert!(restored.set(minted).is_ok(), "one restore");
            }
            Self::Quarantine { scope } => slot.cursors.bump_lifecycle_epoch(scope),
            Self::Nothing => {}
        }
    }
}

struct Scripted {
    first: std::sync::Mutex<Option<Arc<common::StubAccount>>>,
    later: Later,
    opens: AtomicUsize,
    /// Weak: the slot owns this factory.
    slot: Arc<std::sync::OnceLock<std::sync::Weak<AccountSlot>>>,
}

impl bifrost_types::AccountFactory for Scripted {
    fn open(
        &self,
        _account_id: AccountId,
    ) -> bifrost_types::AccountFuture<Result<bifrost_types::OpenedAccount, AccountError>> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        let served = match self.first.lock().expect("first").take() {
            Some(first) => Some(first),
            None => match &self.later {
                Later::Refuse => None,
                Later::DuringOpen { accounts, action } => {
                    let slot = self
                        .slot
                        .get()
                        .and_then(std::sync::Weak::upgrade)
                        .expect("the slot is set before any restart");
                    action.run(&slot);
                    Some(
                        accounts
                            .lock()
                            .expect("accounts")
                            .pop_front()
                            .expect("an account to open"),
                    )
                }
            },
        };
        Box::pin(async move {
            match served {
                Some(account) => {
                    let account: Arc<dyn Account> = account;
                    Ok(bifrost_types::OpenedAccount::complete(account))
                }
                None => Err(common::close_refused()),
            }
        })
    }
}

async fn attach(
    label: &str,
    scope: &CursorScope,
    later: Later,
) -> (
    SyncEngine,
    Arc<AccountSlot>,
    AccountId,
    crate::ChangesReceiver,
) {
    let slot_cell = Arc::new(std::sync::OnceLock::new());
    let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let id = AccountId(label.into());
    let factory = Scripted {
        first: std::sync::Mutex::new(Some(Arc::new(common::StubAccount::new(vec![
            scope.clone(),
        ])))),
        later,
        opens: AtomicUsize::new(0),
        slot: Arc::clone(&slot_cell),
    };
    engine
        .attach(id.clone(), Arc::new(factory))
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    assert!(slot_cell.set(Arc::downgrade(&slot)).is_ok(), "set once");
    let rx = engine.account_changes_stream(&id).expect("subscribe");
    (engine, slot, id, rx)
}

/// A scope another directive replaces after the downgrade was dispatched and
/// before its trailing repair, without moving the account generation, keeps
/// the cursor that replacement installed: the tail is fenced by the
/// incarnation the scope held at dispatch, and the cutover carries the
/// replacement's. The downgrade itself is still announced, once, since the
/// account did restart.
///
/// Ablation: building the tail on the request's own context (no sampled
/// incarnation) restarts the scope again, replacing the restored cursor.
#[tokio::test(start_paused = true)]
async fn a_downgrade_tail_spares_a_scope_replaced_within_its_generation() {
    let scope = folder("replaced");
    let restored = Arc::new(std::sync::OnceLock::new());
    let (engine, slot, id, mut rx) = attach(
        "downgrade-tail-same-generation",
        &scope,
        Later::DuringOpen {
            accounts: std::sync::Mutex::new(
                [Arc::new(common::StubAccount::new(vec![scope.clone()]))].into(),
            ),
            action: Action::Restore {
                scope: scope.clone(),
                restored: Arc::clone(&restored),
            },
        },
    )
    .await;
    let first = slot.current.load().generation();
    let before = crate::engine::supervisor::current_scope_incarnation(&slot.cursors, &scope)
        .expect("discovered at attach");
    {
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        let followup = handle_account_error(&ctx, None, downgrade(&scope)).await;
        assert!(matches!(followup, RecoveryFollowUp::None));
    }
    turns().await;
    assert_eq!(
        slot.current.load().generation(),
        first.successor(),
        "one replacement, the downgrade's own"
    );
    let restored = *restored.get().expect("the queued restore ran");
    assert_ne!(restored, before, "the restore minted a new incarnation");
    assert_eq!(
        crate::engine::supervisor::current_scope_incarnation(&slot.cursors, &scope),
        Some(restored),
        "the tail restarted a scope another directive had already replaced"
    );
    assert_eq!(strategy_warnings(&mut rx), 1, "announced once");
    engine.detach(&id).await.expect("detach");
}

/// A downgrade about a scope that had no cursor when it was dispatched, and
/// that was quarantined before its trailing repair, must not
/// establish the quarantined scope: the tail is attributed to the epoch read
/// before the restart, which the quarantine moved.
///
/// Ablation: building the tail on the request's own (unattributed) context
/// lets the repair adopt the new epoch and establish the scope.
#[tokio::test(start_paused = true)]
async fn a_downgrade_tail_does_not_establish_a_scope_quarantined_since() {
    let discovered = folder("discovered");
    let quarantined = folder("quarantined");
    let (engine, slot, id, _rx) = attach(
        "downgrade-tail-quarantined",
        &discovered,
        Later::DuringOpen {
            accounts: std::sync::Mutex::new(
                [Arc::new(common::StubAccount::new(vec![discovered.clone()]))].into(),
            ),
            action: Action::Quarantine {
                scope: quarantined.clone(),
            },
        },
    )
    .await;
    let epoch = slot.cursors.lifecycle_epoch(&quarantined);
    assert!(slot.cursors.snapshot(&quarantined).is_none(), "cursorless");
    {
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        let followup = handle_account_error(&ctx, None, downgrade(&quarantined)).await;
        assert!(matches!(followup, RecoveryFollowUp::None));
    }
    turns().await;
    assert!(
        slot.cursors.lifecycle_epoch(&quarantined) > epoch,
        "the quarantine ran"
    );
    assert!(
        slot.cursors.snapshot(&quarantined).is_none(),
        "the tail established a scope quarantined after its dispatch"
    );
    assert_eq!(slot.deferred_repairs.parked_repair(&quarantined), None);
    engine.detach(&id).await.expect("detach");
}

/// A tail repair built for a scope that read cursorless (`ScopePresence::Absent`)
/// is rechecked under the scope's establishment owner: a cursor installed
/// after the tail's check (a deferred walk holding the owner, here installed
/// directly) is neither reset by the admitted repair nor condemned by the
/// pause-declined park.
///
/// Ablation: dropping the presence recheck from `attribution_lost` resets the
/// installed cursor and records a purge against it.
#[tokio::test(start_paused = true)]
async fn an_absent_tail_repair_leaves_a_cursor_installed_since_alone() {
    let discovered = folder("discovered");
    let late = folder("late");
    let (engine, slot, id, _rx) = attach("downgrade-tail-absent", &discovered, Later::Refuse).await;
    let epoch = slot.cursors.lifecycle_epoch(&late);
    let writer = slot.writer();
    let mut ctx = slot.recovery(&writer);
    ctx.attributed = Some((late.clone(), epoch));
    ctx.scope_presence = Some(ScopePresence::Absent);
    slot.cursors.put(common::cursor_for(&late, b"installed"));
    let installed = crate::engine::supervisor::current_scope_incarnation(&slot.cursors, &late);
    assert!(installed.is_some());

    let activity = scoped::begin_scope_repair(&ctx, &late).expect("running");
    scoped::restart_scope_admitted(&ctx, late.clone(), epoch, &activity, |_| {}).await;
    drop(activity);
    assert_eq!(
        crate::engine::supervisor::current_scope_incarnation(&slot.cursors, &late),
        installed,
        "the repair reset a cursor installed after it read the scope absent"
    );

    let followup =
        scoped::park_declined_restart(&ctx, late.clone(), epoch, scoped::Condemn::Directive).await;
    assert!(matches!(followup, RecoveryFollowUp::None));
    assert!(
        !slot.deferred_repairs.owes_purge(&late, epoch),
        "the park condemned a cursor installed after it read the scope absent"
    );
    drop(ctx);
    engine.detach(&id).await.expect("detach");
}

/// A downgrade raised against an incarnation that has since been replaced is
/// declined at once, before the account restart pays any pacing hold: left to
/// the restart's own check, an account hold past the wait allowance would
/// pause the account that replaced it, and the serial listener would wait the
/// hold out first.
///
/// Ablation: removing the pre-restart stale check pauses the account with
/// `RetryBudgetExhausted` after waiting out the allowance.
#[tokio::test(start_paused = true)]
async fn a_stale_downgrade_pays_no_hold_and_pauses_nothing() {
    let scope = folder("stale");
    let (engine, slot, id, mut rx) = attach("downgrade-stale", &scope, Later::Refuse).await;
    slot.throttles.record(
        bifrost_types::ThrottleKey::Account(id.clone()),
        tokio::time::Instant::now() + std::time::Duration::from_secs(350),
    );
    let started = tokio::time::Instant::now();
    {
        let writer = slot.writer();
        let mut ctx = slot.recovery(&writer);
        ctx.expected_generation = Some(slot.current.load().generation().successor());
        let followup = handle_account_error(&ctx, None, downgrade(&scope)).await;
        assert!(matches!(followup, RecoveryFollowUp::None));
    }
    assert_eq!(
        started.elapsed(),
        std::time::Duration::ZERO,
        "a stale request waited on a hold"
    );
    assert!(
        slot.control.begin_activity().is_some(),
        "a stale request paused the account"
    );
    assert_eq!(strategy_warnings(&mut rx), 0);
    engine.detach(&id).await.expect("detach");
}

/// The presence expectation the tail builds from its sample and the registry
/// it finds under the lock: absent now expects absence, registered at both
/// expects the sampled incarnation, and registered only now expects the
/// incarnation the restart's cutover reported, or declines when the cutover
/// reported none (a later establishment installed it). A request's own
/// presence is never replaced.
#[tokio::test(start_paused = true)]
async fn the_tail_context_expects_what_the_registry_shows_under_the_lock() {
    let registered = folder("registered");
    let cursorless = folder("cursorless");
    let (engine, slot, id, _rx) =
        attach("downgrade-tail-context", &registered, Later::Refuse).await;
    let writer = slot.writer();
    let ctx = slot.recovery(&writer);
    let epoch = slot.cursors.lifecycle_epoch(&cursorless);
    let sampled = crate::engine::supervisor::current_scope_incarnation(&slot.cursors, &registered)
        .expect("registered");
    let stale = crate::cursor::ScopeIncarnation::for_test(u64::MAX);

    let tail = dispatch::tail_context(&ctx, &cursorless, Some((epoch, Some(stale))), None)
        .expect("absent scope");
    assert_eq!(tail.attributed, Some((cursorless.clone(), epoch)));
    assert_eq!(tail.scope_presence, Some(ScopePresence::Absent));

    let at = slot.cursors.lifecycle_epoch(&registered);
    let tail = dispatch::tail_context(&ctx, &registered, Some((at, Some(sampled))), None)
        .expect("registered at both");
    assert_eq!(tail.attributed, Some((registered.clone(), at)));
    assert_eq!(
        tail.scope_presence,
        Some(ScopePresence::Registered(sampled))
    );

    // Registered only now, by the restart's own cutover.
    let tail = dispatch::tail_context(&ctx, &registered, Some((at, None)), Some(sampled))
        .expect("the cutover's cursor");
    assert_eq!(tail.attributed, Some((registered.clone(), at)));
    assert_eq!(
        tail.scope_presence,
        Some(ScopePresence::Registered(sampled))
    );
    // Registered only now, by an establishment after the cutover.
    assert!(dispatch::tail_context(&ctx, &registered, Some((at, None)), None).is_none());

    let mut stamped = slot.recovery(&writer);
    stamped.attributed = Some((registered.clone(), at));
    stamped.scope_presence = Some(ScopePresence::Registered(stale));
    let tail = dispatch::tail_context(&stamped, &registered, Some((at, Some(sampled))), None)
        .expect("stamped");
    assert_eq!(tail.scope_presence, Some(ScopePresence::Registered(stale)));
    drop((ctx, stamped));
    engine.detach(&id).await.expect("detach");
}

/// A scope cursorless when the downgrade was sampled and established by the
/// restart's own cutover is brought forward by the tail: the dispatch hands
/// the cutover's report to `tail_context`, which expects that cursor.
///
/// Ablation: dispatch passing `None` for the cutover's report declines the
/// tail, and the replacement establishes the scope only once.
#[tokio::test(start_paused = true)]
async fn a_downgrade_tail_brings_forward_a_scope_its_cutover_established() {
    let anchor = folder("anchor");
    let target = folder("target");
    let replacement = Arc::new(common::StubAccount::new(vec![
        anchor.clone(),
        target.clone(),
    ]));
    let (engine, slot, id, _rx) = attach(
        "downgrade-tail-cutover",
        &anchor,
        Later::DuringOpen {
            accounts: std::sync::Mutex::new(std::collections::VecDeque::from([Arc::clone(
                &replacement,
            )])),
            action: Action::Nothing,
        },
    )
    .await;
    assert!(slot.cursors.snapshot(&target).is_none());
    {
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        let followup = handle_account_error(&ctx, None, downgrade(&target)).await;
        assert!(matches!(followup, RecoveryFollowUp::None));
    }
    let established = replacement
        .established
        .lock()
        .expect("established")
        .iter()
        .filter(|scope| **scope == target)
        .count();
    assert_eq!(
        established, 2,
        "the cutover's cursor was not brought forward"
    );
    assert!(slot.cursors.snapshot(&target).is_some());
    engine.detach(&id).await.expect("detach");
}

/// A downgrade whose account restart exhausts its budget changed nothing the
/// user can see, so it is not announced: the account is paused instead, with
/// its own notice.
///
/// Ablation: broadcasting the warning before `restart_account` announces it.
#[tokio::test(start_paused = true)]
async fn an_exhausted_downgrade_is_not_announced() {
    let scope = folder("exhausted");
    let (engine, slot, id, mut rx) =
        attach("downgrade-exhausted-silent", &scope, Later::Refuse).await;
    {
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        let followup = handle_account_error(&ctx, None, downgrade(&scope)).await;
        assert!(matches!(followup, RecoveryFollowUp::None));
    }
    assert!(
        slot.control.begin_activity().is_none(),
        "the exhausted restart paused the account"
    );
    assert!(slot.cursors.snapshot(&scope).is_some());
    assert_eq!(strategy_warnings(&mut rx), 0);
    engine.detach(&id).await.expect("detach");
}

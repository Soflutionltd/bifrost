//! Reattach checkpoint rollback contract.

mod common;
#[path = "common/recovery.rs"]
mod recovery;

use bifrost_sync::{
    CheckpointStore, CheckpointTransition, DebtLedger, Error, InMemoryCheckpointStore, SyncEngine,
};
use bifrost_types::{AccountFactory, AccountId, ChangeCursor, CursorScope};
use bifrost_types::{BackfillCheckpoint, Checkpoint};
use common::cursor_for;
use recovery::*;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// A prior session persisted a cursor for a scope this session's account
/// never discovered. A replacement rediscovers the scope, so reattach
/// resumes from the stored row without creating anything - and an aborted
/// swap must therefore leave that row exactly as it found it. Treating
/// "absent from the live registry" as "newly created" would make the abort
/// path delete a legitimately persisted cursor.
#[tokio::test]
async fn aborted_reattach_preserves_preexisting_cursor_for_rediscovered_scope() {
    let account_id = AccountId("rediscovered-preexisting".to_owned());
    let live_scope = CursorScope::Account;
    let rediscovered = CursorScope::Type(bifrost_types::ObjectType::Email);
    let fresh = CursorScope::Type(bifrost_types::ObjectType::Contact);
    let factory = Arc::new(RotatingFactory {
        scopes: Mutex::new(VecDeque::from([
            vec![live_scope.clone()],
            vec![live_scope.clone(), rediscovered.clone(), fresh.clone()],
        ])),
        established: Arc::new(Mutex::new(Vec::new())),
        closed: Arc::new(AtomicUsize::new(0)),
        closed_generations: Arc::new(Mutex::new(Vec::new())),
        subscribed: Arc::new(Mutex::new(Vec::new())),
        unsubscribed: Arc::new(Mutex::new(Vec::new())),
        unsubscribe_failures: Arc::new(AtomicUsize::new(1)),
        lifecycle_calls: Arc::new(Mutex::new(Vec::new())),
        opens: AtomicUsize::new(0),
    });
    let store = Arc::new(InMemoryCheckpointStore::new());
    // The prior session's row: durable, valid, not in the live registry.
    let prior = cursor_for(&rediscovered, b"prior-session");
    let fence = store
        .claim_attachment(&account_id)
        .await
        .expect("claim seed ownership");
    store
        .put_change_cursor(&account_id, fence, prior.clone())
        .await
        .expect("seed prior-session cursor");

    let engine = SyncEngine::builder()
        .checkpoints(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .build()
        .expect("default engine config is valid");
    let factory_trait: Arc<dyn AccountFactory> = factory;

    engine
        .attach(account_id.clone(), factory_trait)
        .await
        .expect("attach");
    engine
        .subscribe_push(&account_id, std::slice::from_ref(&live_scope))
        .await
        .expect("subscribe");

    assert!(
        matches!(engine.reattach(&account_id).await, Err(Error::Account(_))),
        "the old-handle teardown failure must abort the swap"
    );
    let survived = store
        .get_change_cursor(&account_id, &rediscovered)
        .await
        .expect("rediscovered scope lookup")
        .expect("an aborted swap must not delete a preexisting durable cursor");
    assert_eq!(
        survived.server_state.bytes, prior.server_state.bytes,
        "the preexisting row must survive the aborted swap unchanged"
    );
    assert!(
        store
            .get_change_cursor(&account_id, &fresh)
            .await
            .expect("fresh scope lookup")
            .is_none(),
        "a freshly created cursor must not stay durable after the aborted swap"
    );

    engine.detach(&account_id).await.expect("detach");
}

/// Store wrapper whose next `get_change_cursor` for one scripted scope
/// fails once, then delegates. Models a transient store read failure at
/// the worst point of a reattach: the read that decides whether a
/// rediscovered scope's row is preexisting or freshly created.
struct FlakyGetStore {
    inner: Arc<InMemoryCheckpointStore>,
    fail_get_for: Mutex<Option<CursorScope>>,
}

impl CheckpointStore for FlakyGetStore {
    bifrost_sync::delegate_store_bookkeeping!(inner, custom_change_read);

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: bifrost_sync::cursor::AttachmentFence,
        ledger: bifrost_sync::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.clear_account_checkpoints(account, fence, ledger)
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        fence: bifrost_sync::cursor::AttachmentFence,
        transition: CheckpointTransition,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.apply_transition(account, fence, transition)
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: bifrost_sync::cursor::AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.put_ledger(account, fence, ledger)
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<DebtLedger, Error>> + Send + 'a>> {
        self.inner.get_ledger(account)
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>>
    {
        Box::pin(async move { Ok(self.read_change_lane(account, scope).await?.checkpoint) })
    }

    fn read_change_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<
        Box<
            dyn std::future::Future<Output = Result<bifrost_sync::ChangeLaneRead, Error>>
                + Send
                + 'a,
        >,
    > {
        {
            let mut scripted = self.fail_get_for.lock().expect("flaky get lock");
            if scripted.as_ref() == Some(scope) {
                scripted.take();
                return Box::pin(async {
                    Err(Error::CheckpointStore("transient read failure".to_owned()))
                });
            }
        }
        self.inner.read_change_lane(account, scope)
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<bifrost_sync::LaneRead<BackfillCheckpoint>, Error>,
                > + Send
                + 'a,
        >,
    > {
        self.inner.read_backfill_lane(account, scope)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: bifrost_sync::cursor::AttachmentFence,
        scope: &'a CursorScope,
        lane: bifrost_sync::PurgeLane,
        expect: bifrost_sync::RetireExpect,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Error>> + Send + 'a>> {
        self.inner.retire_lane(account, fence, scope, lane, expect)
    }
}

/// A transient store read failure while classifying a rediscovered
/// scope's row must never demote that preexisting row to "freshly
/// created": a scheme that swallows the error as "no row" hands the
/// abort path a legitimately persisted prior-session cursor to delete.
/// The reopen may fail - the read failed - but the row must survive.
#[tokio::test]
async fn transient_get_failure_cannot_demote_preexisting_cursor_to_created() {
    let account_id = AccountId("flaky-get-rediscovered".to_owned());
    let live_scope = CursorScope::Account;
    let rediscovered = CursorScope::Type(bifrost_types::ObjectType::Email);
    let factory = Arc::new(RotatingFactory {
        scopes: Mutex::new(VecDeque::from([
            vec![live_scope.clone()],
            vec![live_scope.clone(), rediscovered.clone()],
        ])),
        established: Arc::new(Mutex::new(Vec::new())),
        closed: Arc::new(AtomicUsize::new(0)),
        closed_generations: Arc::new(Mutex::new(Vec::new())),
        subscribed: Arc::new(Mutex::new(Vec::new())),
        unsubscribed: Arc::new(Mutex::new(Vec::new())),
        unsubscribe_failures: Arc::new(AtomicUsize::new(1)),
        lifecycle_calls: Arc::new(Mutex::new(Vec::new())),
        opens: AtomicUsize::new(0),
    });
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let store = Arc::new(FlakyGetStore {
        inner: Arc::clone(&inner),
        fail_get_for: Mutex::new(None),
    });
    let prior = cursor_for(&rediscovered, b"prior-session");
    let fence = inner
        .claim_attachment(&account_id)
        .await
        .expect("claim seed ownership");
    inner
        .put_change_cursor(&account_id, fence, prior.clone())
        .await
        .expect("seed prior-session cursor");

    let engine = SyncEngine::builder()
        .checkpoints(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .build()
        .expect("default engine config is valid");
    let factory_trait: Arc<dyn AccountFactory> = factory;

    engine
        .attach(account_id.clone(), factory_trait)
        .await
        .expect("attach");
    engine
        .subscribe_push(&account_id, std::slice::from_ref(&live_scope))
        .await
        .expect("subscribe");

    // Arm the transient failure only now, so it hits the reopen's
    // classification read for the rediscovered scope and nothing else.
    *store.fail_get_for.lock().expect("flaky get lock") = Some(rediscovered.clone());

    assert!(
        matches!(
            engine.reattach(&account_id).await,
            Err(Error::CheckpointStore(_))
        ),
        "a failed classification read must abort the swap"
    );
    let survived = inner
        .get_change_cursor(&account_id, &rediscovered)
        .await
        .expect("rediscovered scope lookup")
        .expect("a transient read failure must not cost a preexisting durable cursor");
    assert_eq!(
        survived.server_state.bytes, prior.server_state.bytes,
        "the preexisting row must survive the failed reopen unchanged"
    );

    engine.detach(&account_id).await.expect("detach");
}

/// Records which change scopes the writer mutates during rollback.
struct RecordingStore {
    inner: Arc<InMemoryCheckpointStore>,
    mutated_scopes: Mutex<Vec<CursorScope>>,
}

impl CheckpointStore for RecordingStore {
    bifrost_sync::delegate_store_bookkeeping!(inner);

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: bifrost_sync::cursor::AttachmentFence,
        ledger: bifrost_sync::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.clear_account_checkpoints(account, fence, ledger)
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        fence: bifrost_sync::cursor::AttachmentFence,
        transition: CheckpointTransition,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        if let Checkpoint::Change(cursor) = &transition.checkpoint {
            self.mutated_scopes
                .lock()
                .expect("mutations lock")
                .push(cursor.scope.clone());
        }
        self.inner.apply_transition(account, fence, transition)
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: bifrost_sync::cursor::AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.put_ledger(account, fence, ledger)
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<DebtLedger, Error>> + Send + 'a>> {
        self.inner.get_ledger(account)
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>>
    {
        self.inner.get_change_cursor(account, scope)
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<bifrost_sync::LaneRead<BackfillCheckpoint>, Error>,
                > + Send
                + 'a,
        >,
    > {
        self.inner.read_backfill_lane(account, scope)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: bifrost_sync::cursor::AttachmentFence,
        scope: &'a CursorScope,
        lane: bifrost_sync::PurgeLane,
        expect: bifrost_sync::RetireExpect,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Error>> + Send + 'a>> {
        match lane {
            bifrost_sync::PurgeLane::Change => {
                self.mutated_scopes
                    .lock()
                    .expect("mutations lock")
                    .push(scope.clone());
                self.inner.retire_lane(account, fence, scope, lane, expect)
            }
            bifrost_sync::PurgeLane::Backfill => {
                self.inner.retire_lane(account, fence, scope, lane, expect)
            }
            _ => unreachable!("unknown purge lane"),
        }
    }
}

/// The old account's ack writer is not serialized against a reopen, so a
/// consumer acknowledgement can persist a newer checkpoint at any point of
/// the reattach - including for a scope the replacement no longer
/// discovers. An aborted swap must leave that newer row standing: the
/// abort path may only delete rows the reattach itself created, and every
/// preexisting row (vanished or live) must remain untouched until the
/// cutover is committed.
#[tokio::test]
async fn aborted_reattach_cannot_clobber_concurrently_acked_vanished_cursor() {
    let account_id = AccountId("ack-race-vanished".to_owned());
    let live_scope = CursorScope::Account;
    let vanished = CursorScope::Type(bifrost_types::ObjectType::Mailbox);
    let fresh = CursorScope::Type(bifrost_types::ObjectType::Contact);
    let inner = Arc::new(InMemoryCheckpointStore::new());
    let newer_ack = cursor_for(&vanished, b"newer-acked-checkpoint");
    let store = Arc::new(RecordingStore {
        inner: Arc::clone(&inner),
        mutated_scopes: Mutex::new(Vec::new()),
    });
    let mut initial = common::StubAccount::new(vec![live_scope.clone(), vanished.clone()]);
    initial.caps.push = bifrost_types::PushCapability::Webhook;
    initial.push_lane_specs = common::StubAccount::registration_lanes();
    initial.lanes.push.push_subscribe = Some(Arc::new(|scopes| {
        let scopes = scopes.to_vec();
        Box::pin(async move {
            Ok(bifrost_types::PushSubscription::all_succeeded(
                bifrost_types::SubscriptionHandle("old".into()),
                &scopes,
            )
            .expect("subscription"))
        })
    }));
    let teardown_failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    initial.lanes.push.push_unsubscribe = Some(Arc::new(move |_| {
        let fail = !teardown_failed.swap(true, Ordering::SeqCst);
        Box::pin(async move {
            if fail {
                return Err(common::unsupported(
                    bifrost_types::AccountOperation::PushUnsubscribe,
                ));
            }
            Ok(())
        })
    }));
    let publish = Arc::new(tokio::sync::Notify::new());
    initial.lanes.changes.changes_stream = Some(Arc::new({
        let newer_ack = newer_ack.clone();
        let publish = Arc::clone(&publish);
        move |cursor| {
            let newer_ack = newer_ack.clone();
            let publish = Arc::clone(&publish);
            Box::pin(futures::stream::once(async move {
                if cursor.scope != newer_ack.scope {
                    return std::future::pending().await;
                }
                publish.notified().await;
                bifrost_types::SyncEvent::Done(Some(Checkpoint::Change(newer_ack)))
            }))
        }
    }));
    let replacement = common::StubAccount::new(vec![live_scope.clone(), fresh.clone()]);
    let gate = Arc::new(tokio::sync::Notify::new());
    let (probe, parked, _) = common::StallProbe::install();
    *replacement.memberships_stall.lock().expect("stall lock") =
        Some((Arc::clone(&gate), Some(probe)));
    let factory_trait: Arc<dyn AccountFactory> = Arc::new(common::StubFactory::queue(vec![
        Arc::new(initial),
        Arc::new(replacement),
    ]));
    let engine = SyncEngine::builder()
        .checkpoints(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .build()
        .expect("default engine config is valid");
    let engine = Arc::new(engine);
    engine
        .attach(account_id.clone(), factory_trait)
        .await
        .expect("attach");
    engine
        .subscribe_push(&account_id, std::slice::from_ref(&live_scope))
        .await
        .expect("subscribe");
    let mut stream = engine.account_changes_stream(&account_id).expect("changes");
    publish.notify_one();
    let token = loop {
        let event = stream.recv().await.expect("published event");
        if matches!(&event.checkpoint, Some(Checkpoint::Change(cursor)) if cursor.server_state.bytes == newer_ack.server_state.bytes)
        {
            break event.ack_token().expect("checkpoint token").clone();
        }
    };
    let reattach = tokio::spawn({
        let engine = Arc::clone(&engine);
        let account_id = account_id.clone();
        async move { engine.reattach(&account_id).await }
    });
    parked.await.expect("replacement is reading memberships");
    assert_eq!(
        engine.ack(&account_id, token).await.expect("ack"),
        bifrost_sync::AckOutcome::Durable
    );
    // Only mutations after the live ack can clobber its durable position.
    store.mutated_scopes.lock().expect("mutations lock").clear();
    gate.notify_waiters();
    assert!(
        matches!(
            reattach.await.expect("reattach task"),
            Err(Error::Account(_))
        ),
        "the old-handle teardown failure must abort the swap"
    );
    let survived = inner
        .get_change_cursor(&account_id, &vanished)
        .await
        .expect("vanished scope lookup")
        .expect("an aborted swap must not delete a vanished scope's durable cursor");
    assert_eq!(
        survived.server_state.bytes, newer_ack.server_state.bytes,
        "the concurrently acked checkpoint must survive the aborted swap"
    );
    assert!(
        inner
            .get_change_cursor(&account_id, &fresh)
            .await
            .expect("fresh scope lookup")
            .is_none(),
        "a freshly created cursor must not stay durable after the aborted swap"
    );
    let mutated = store.mutated_scopes.lock().expect("mutations lock").clone();
    assert!(
        mutated.iter().all(|scope| *scope == fresh),
        "an aborted reopen may only mutate rows it created itself, got {mutated:?}"
    );

    engine.detach(&account_id).await.expect("detach");
}

/// A reattach that COMMITS must clear the provisional set, or the NEXT
/// reattach's abort deletes cursors belonging to a reattach that succeeded.
///
/// The rollback path is a conditional delete driven by the provisional set:
/// only rows the current reattach inserted may be destroyed. If the commit that
/// promotes those rows to ordinary durable state never runs, the set carries
/// them forward, and the following abort - a routine outcome, since teardown of
/// the outgoing handle is allowed to fail - takes the earlier reattach's work
/// with it. The account then resumes with a scope whose durable cursor silently
/// vanished, and re-establishes it by re-walking inventory.
#[tokio::test]
async fn a_committed_reattach_is_not_rolled_back_by_the_next_aborted_one() {
    let account_id = AccountId("reattach-commit-clears-provisional".to_owned());
    let live = CursorScope::Account;
    let second = CursorScope::Type(bifrost_types::ObjectType::Email);
    let third = CursorScope::Type(bifrost_types::ObjectType::Contact);
    let unsubscribe_failures = Arc::new(AtomicUsize::new(0));
    let factory = Arc::new(RotatingFactory {
        scopes: Mutex::new(VecDeque::from([
            vec![live.clone()],
            vec![live.clone(), second.clone()],
            vec![live.clone(), third.clone()],
        ])),
        established: Arc::new(Mutex::new(Vec::new())),
        closed: Arc::new(AtomicUsize::new(0)),
        closed_generations: Arc::new(Mutex::new(Vec::new())),
        subscribed: Arc::new(Mutex::new(Vec::new())),
        unsubscribed: Arc::new(Mutex::new(Vec::new())),
        unsubscribe_failures: Arc::clone(&unsubscribe_failures),
        lifecycle_calls: Arc::new(Mutex::new(Vec::new())),
        opens: AtomicUsize::new(0),
    });
    let store = Arc::new(InMemoryCheckpointStore::new());
    let engine = SyncEngine::builder()
        .checkpoints(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .build()
        .expect("default engine config is valid");
    let factory_trait: Arc<dyn AccountFactory> = Arc::clone(&factory) as Arc<dyn AccountFactory>;

    engine
        .attach(account_id.clone(), factory_trait)
        .await
        .expect("initial attach");
    engine
        .subscribe_push(&account_id, std::slice::from_ref(&live))
        .await
        .expect("initial push subscription");

    // First reopen succeeds: `second` becomes ordinary durable state.
    engine.reattach(&account_id).await.expect("first reattach");
    assert!(
        store
            .get_change_cursor(&account_id, &second)
            .await
            .expect("second scope lookup")
            .is_some(),
        "a successful reattach must leave the scope it discovered durable"
    );

    // Second reopen aborts on old-handle teardown. Its rollback may destroy
    // only what IT inserted.
    unsubscribe_failures.store(1, Ordering::SeqCst);
    assert!(
        matches!(engine.reattach(&account_id).await, Err(Error::Account(_))),
        "the old-handle teardown failure must abort the second swap"
    );

    assert!(
        store
            .get_change_cursor(&account_id, &second)
            .await
            .expect("second scope lookup")
            .is_some(),
        "an aborted reattach must not delete a cursor a COMMITTED reattach created"
    );
    assert!(
        store
            .get_change_cursor(&account_id, &third)
            .await
            .expect("third scope lookup")
            .is_none(),
        "the aborted reattach must still destroy the rows it created itself"
    );

    engine.detach(&account_id).await.expect("detach");
}

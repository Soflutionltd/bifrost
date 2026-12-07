//! A provider deletion the lifecycle reader has raised blocks every fresh
//! establishment of its scope until the reopen listener has handled it.

use super::*;
use crate::engine::supervisor::{ReopenRequest, SupervisorRequest};
use crate::test_common as common;

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(bifrost_types::FolderId(name.into()))
}

async fn attach(
    label: &str,
    scopes: Vec<CursorScope>,
) -> (
    SyncEngine,
    Arc<AccountSlot>,
    AccountId,
    crate::ChangesReceiver,
) {
    let engine = SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine");
    let id = AccountId(label.into());
    let factory = common::StubFactory::queue(vec![Arc::new(common::StubAccount::new(scopes))]);
    engine
        .attach(id.clone(), Arc::new(factory))
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("slot").value());
    let rx = engine.account_changes_stream(&id).expect("subscribe");
    (engine, slot, id, rx)
}

/// What the lifecycle reader does for a `Deleted`: mark, then retire.
fn reader_deletes(slot: &AccountSlot, scope: &CursorScope) -> crate::multiplexer::DeletionMark {
    let mark = slot.pending_deletions.mark(scope.clone());
    crate::multiplexer::retire_deleted_scope(&slot.cursors, &slot.control, scope);
    mark
}

async fn dispatch(slot: &Arc<AccountSlot>, request: SupervisorRequest) {
    let observed = slot.deferred_schema_reset.completed();
    crate::engine::supervisor::dispatch(slot, request, observed).await;
}

fn created(scope: &CursorScope) -> SupervisorRequest {
    SupervisorRequest::from(ReopenRequest::ScopeCreated {
        scope: scope.clone(),
    })
}

/// `Deleted`, `Created`, `Deleted` queued: the create sits between two
/// deletions of its folder, and the listener's handling of the first one
/// moves the epoch past anything the second could be told apart by. It must
/// not establish the folder, while a create behind the last deletion (a
/// genuine recreation) does.
///
/// Ablation: dropping the pending check from `establish_if_absent`
/// establishes the folder between the two deletions.
#[tokio::test(start_paused = true)]
async fn a_create_queued_between_two_deletions_establishes_nothing() {
    let gone = folder("gone");
    let (engine, slot, id, _rx) = attach("deletion-dcd", vec![gone.clone()]).await;
    assert!(slot.cursors.snapshot(&gone).is_some(), "discovered");
    let first = reader_deletes(&slot, &gone);
    let second = reader_deletes(&slot, &gone);

    dispatch(
        &slot,
        SupervisorRequest::Deletion {
            scope: gone.clone(),
            mark: first,
            retirement: None,
        },
    )
    .await;
    dispatch(&slot, created(&gone)).await;
    assert!(
        slot.cursors.snapshot(&gone).is_none(),
        "established a folder whose second deletion is still queued"
    );
    dispatch(
        &slot,
        SupervisorRequest::Deletion {
            scope: gone.clone(),
            mark: second,
            retirement: None,
        },
    )
    .await;
    assert!(!slot.pending_deletions.pending(&gone));

    dispatch(&slot, created(&gone)).await;
    assert!(
        slot.cursors.snapshot(&gone).is_some(),
        "a create behind the last deletion is a recreation"
    );
    engine.detach(&id).await.expect("detach");
}

/// A deletion that finds a cursor established after it was raised (one the
/// pending mark does not cover: an unmarked deletion from a consumer-built
/// reader, reattach discovery) retires that cursor before purging its rows,
/// rather than leaving a live cursor for a deleted folder.
///
/// Ablation: dropping the listener arm's `retire_deleted_scope` leaves the
/// cursor registered.
#[tokio::test(start_paused = true)]
async fn an_unmarked_deletion_retires_a_cursor_established_since() {
    let gone = folder("unmarked");
    let (engine, slot, id, _rx) = attach("deletion-unmarked", vec![gone.clone()]).await;
    let epoch = slot.cursors.lifecycle_epoch(&gone);
    assert!(slot.cursors.snapshot(&gone).is_some(), "registered");
    dispatch(
        &slot,
        SupervisorRequest::from(ReopenRequest::ScopeDeleted {
            scope: gone.clone(),
        }),
    )
    .await;
    assert!(
        slot.cursors.snapshot(&gone).is_none(),
        "a deleted folder kept its live cursor"
    );
    assert!(slot.cursors.lifecycle_epoch(&gone) > epoch);
    engine.detach(&id).await.expect("detach");
}

/// A restart admitted at one epoch does not adopt a later one: a provider
/// deletion or quarantine retiring the scope after the admission owns it,
/// even for an unattributed request, whose epoch used to be read afresh
/// inside the restart.
///
/// Ablation: reading the epoch afresh in `restart_scope_admitted` (or dropping
/// its epoch recheck under the owner) resets the cursor in the first half;
/// dropping its pending-mark recheck resets it in the second.
#[tokio::test(start_paused = true)]
async fn an_unattributed_restart_does_not_adopt_an_epoch_moved_since_admission() {
    let scope = folder("moved");
    let (engine, slot, id, _rx) = attach("deletion-restart-epoch", vec![scope.clone()]).await;
    let before = crate::engine::supervisor::current_scope_incarnation(&slot.cursors, &scope)
        .expect("registered");
    let admitted_at = slot.cursors.lifecycle_epoch(&scope);
    slot.cursors.bump_lifecycle_epoch(&scope);
    {
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        let activity = scoped::begin_scope_repair(&ctx, &scope).expect("running");
        let announced = std::cell::Cell::new(false);
        scoped::restart_scope_admitted(&ctx, scope.clone(), admitted_at, &activity, |_| {
            announced.set(true);
        })
        .await;
        assert!(!announced.get(), "a declined restart is not announced");
    }
    assert_eq!(
        crate::engine::supervisor::current_scope_incarnation(&slot.cursors, &scope),
        Some(before),
        "the restart reset a scope whose epoch moved after its admission"
    );

    // A deletion marked after the admission but not yet retired (the reader
    // between its mark and its epoch bump) declines it too.
    let current = slot.cursors.lifecycle_epoch(&scope);
    let mark = slot.pending_deletions.mark(scope.clone());
    {
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        let activity = scoped::begin_scope_repair(&ctx, &scope).expect("running");
        scoped::restart_scope_admitted(&ctx, scope.clone(), current, &activity, |_| {}).await;
    }
    assert_eq!(
        crate::engine::supervisor::current_scope_incarnation(&slot.cursors, &scope),
        Some(before),
        "the restart reset a scope whose deletion was marked after its admission"
    );
    drop(mark);
    engine.detach(&id).await.expect("detach");
}

/// A scope restart (`RestartScope`, a capability downgrade, the strategy
/// downgrade's tail) of a folder whose deletion is pending is declined
/// outright, neither run nor parked: the queued deletion retires and purges
/// the folder.
///
/// Ablation: the dispatch check in `repair_or_park` and the recheck under the
/// owner in `restart_scope_admitted` are each sufficient here; dropping both
/// re-establishes the deleted folder. The owner-side one alone is pinned by
/// `an_unattributed_restart_does_not_adopt_an_epoch_moved_since_admission`.
#[tokio::test(start_paused = true)]
async fn a_restart_of_a_folder_whose_deletion_is_pending_does_nothing() {
    let gone = folder("gone-restart");
    let (engine, slot, id, _rx) = attach("deletion-restart", vec![gone.clone()]).await;
    let mark = reader_deletes(&slot, &gone);
    {
        let writer = slot.writer();
        let ctx = slot.recovery(&writer);
        let followup = handle_account_error(
            &ctx,
            Some(gone.clone()),
            crate::engine_errors::restart_scope_error(
                gone.clone(),
                bifrost_types::AccountOperation::SyncChanges,
            ),
        )
        .await;
        assert!(matches!(followup, RecoveryFollowUp::None));
    }
    assert!(
        slot.cursors.snapshot(&gone).is_none(),
        "restarted a folder whose deletion is pending"
    );
    assert_eq!(slot.deferred_repairs.parked_repair(&gone), None);
    drop(mark);
    engine.detach(&id).await.expect("detach");
}

#[tokio::test(start_paused = true)]
async fn dispatched_ingress_deletion_preserves_replacement_rows() {
    let scope = folder("recreated");
    let (engine, slot, id, _rx) = attach("deletion-ingress-replay", vec![scope.clone()]).await;
    let mark = reader_deletes(&slot, &scope);
    let retirement = slot
        .control
        .retire_at_ingress(std::slice::from_ref(&scope), &crate::PurgeLane::ALL)
        .await;
    assert!(retirement.is_some());
    let replacement = common::cursor_for(&scope, b"replacement");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match slot.writer().persist_established(replacement.clone()).await {
                Ok(()) => break,
                Err(Error::LaneRetirementPending) => {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(error) => panic!("replacement write failed: {error}"),
            }
        }
    })
    .await
    .expect("retirement settles");
    let before = engine
        .checkpoints
        .read_change_lane(&id, &scope)
        .await
        .unwrap();
    dispatch(
        &slot,
        SupervisorRequest::Deletion {
            scope: scope.clone(),
            mark,
            retirement,
        },
    )
    .await;
    let after = engine
        .checkpoints
        .read_change_lane(&id, &scope)
        .await
        .unwrap();

    assert_eq!(after.checkpoint, Some(replacement));
    assert_eq!(after.generations(), before.generations());
    engine.detach(&id).await.unwrap();
}

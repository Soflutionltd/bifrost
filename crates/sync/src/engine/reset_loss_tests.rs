//! A row-preserving scope reset and the backfill loss it would outdate, and the
//! lanes the reset paths drop from the durable snapshot `pause` reports.

use std::sync::Arc;

use bifrost_types::{AccountId, BackfillCheckpoint, Checkpoint, CursorScope};

use crate::control::SyncControl;
use crate::cursor::store::CheckpointStore;
use crate::cursor::{InMemoryCheckpointStore, PendingCoverage, PurgeLane};
use crate::engine::WriterHandle;

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(bifrost_types::FolderId(name.into()))
}

fn backfill_row(scope: &CursorScope, partition: &[u8]) -> BackfillCheckpoint {
    BackfillCheckpoint {
        scope: scope.clone(),
        partition: bifrost_types::Partition(partition.to_vec()),
        progress_marker: None,
        progress: bifrost_types::BackfillProgress {
            items_done: 1,
            items_estimated: None,
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    }
}

struct Harness {
    account: AccountId,
    store: Arc<InMemoryCheckpointStore>,
    coverage: Arc<PendingCoverage>,
    control: SyncControl,
    writer: WriterHandle,
    task: tokio::task::JoinHandle<()>,
    _views: (
        crate::cancel::BoundaryView,
        tokio::sync::watch::Receiver<bifrost_types::Priority>,
        tokio::sync::watch::Receiver<Option<bifrost_types::BandwidthCap>>,
    ),
}

async fn harness(seed: Option<BackfillCheckpoint>) -> Harness {
    let account = AccountId("reset-loss".into());
    let store = Arc::new(InMemoryCheckpointStore::new());
    if let Some(seed) = seed {
        let fence = store
            .claim_attachment(&account)
            .await
            .expect("seed ownership");
        store
            .put_backfill(&account, fence, seed)
            .await
            .expect("row seeded");
    }
    let dyn_store: Arc<crate::cursor::DynCheckpointStore> =
        Arc::clone(&store) as Arc<crate::cursor::DynCheckpointStore>;
    let coverage = Arc::new(PendingCoverage::new());
    let (boundary, view) = crate::cancel::Boundary::new();
    let (priority, p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, b) = tokio::sync::watch::channel(None);
    let control = SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    let task = tokio::spawn(crate::engine::ack_writer(
        account.clone(),
        dyn_store,
        control.clone(),
        Arc::clone(&coverage),
        rx,
    ));
    Harness {
        account,
        store,
        coverage,
        control,
        writer: WriterHandle::new(tx),
        task,
        _views: (view, p, b),
    }
}

/// A loss recorded after `detach` copied the outstanding requests (a worker
/// aborted mid-send, or a queued writer turn importing debt) must still be
/// acted on: the writer takes its own last look once its channel closes.
///
/// Ablation: dropping the `settle_final_discards` call from the writer's exit
/// path leaves the row past the hole in the store.
#[tokio::test]
async fn a_loss_recorded_after_the_detach_copy_is_settled_by_the_writer_exit() {
    let scope = folder("inbox");
    let h = harness(Some(backfill_row(&scope, b"past-the-hole"))).await;
    // Detach's copy finds nothing; the loss lands after it.
    assert!(h.coverage.outstanding_backfill_discards().is_empty());
    h.coverage.note_undelivered(&scope, 1);

    let Harness {
        account,
        store,
        coverage,
        writer,
        task,
        control,
        ..
    } = h;
    drop(writer);
    drop(control);
    task.await.expect("writer exits");

    assert_eq!(
        store.get_backfill(&account, &scope).await.expect("read"),
        None,
        "the row past the lost page must not survive into the next attachment"
    );
    assert!(!coverage.backfill_loss_outstanding(&scope));
}

/// The account clear takes exactly the requests its fence raise outdated. A
/// loss recorded after the raise is current and stays outstanding.
///
/// Pins the primitive only: the race it closes in `reset_account_for_schema_recovery`
/// (a loss recorded during the await after pass 2's raise) needs a store hook
/// inside the reconcile await to reproduce, which no test double offers.
#[test]
fn the_account_clear_takes_requests_in_its_fence_cut() {
    let coverage = PendingCoverage::new();
    let old = folder("old");
    let late = folder("late");
    coverage.note_undelivered(&old, 1);
    let (_, taken) = coverage.invalidate_account_taking_discards();
    assert_eq!(taken.len(), 1);
    assert_eq!(taken[0].scope, old);
    coverage.note_undelivered(&late, 1);
    assert!(coverage.backfill_loss_outstanding(&late));
    assert_eq!(coverage.outstanding_backfill_discards().len(), 1);
}

/// A restart or disable keeps the scope's backfill rows but raises the fence
/// that made the loss's discard request current. The loss must survive as a
/// durable purge mark, and the next resume read must not hand back the row
/// that points past the lost page.
///
/// Ablation: dropping the `carry_backfill_loss` calls from `reset_scope`
/// leaves the mark unowed and the read answers the seeded row.
#[tokio::test]
async fn a_row_preserving_reset_carries_a_recorded_loss_as_a_purge() {
    for disable in [false, true] {
        let scope = folder("inbox");
        let h = harness(Some(backfill_row(&scope, b"past-the-hole"))).await;
        h.coverage.note_undelivered(&scope, 1);
        assert!(h.coverage.backfill_loss_outstanding(&scope));

        if disable {
            h.writer.reset_scope_for_disable(scope.clone()).await
        } else {
            h.writer.reset_scope_for_restart(scope.clone()).await
        }
        .expect("reset");

        let durable = h.store.get_ledger(&h.account).await.expect("ledger");
        assert!(
            durable.purge_owed(&scope, PurgeLane::Backfill),
            "the replay obligation must be durable after the reset (disable: {disable})"
        );
        let (_, resume) = h
            .writer
            .issue_backfill_permit(scope.clone())
            .await
            .expect("resume read");
        assert_eq!(
            resume, None,
            "a walk after the reset must not resume past the lost page (disable: {disable})"
        );
        assert_eq!(
            h.store
                .get_backfill(&h.account, &scope)
                .await
                .expect("read"),
            None
        );
    }
}

/// `detach` sends the outstanding requests outside writer order. A restart
/// queued ahead of the sent copy must still find the loss and carry it, and
/// the copy must then be refused rather than act.
///
/// Ablation: making `outstanding_backfill_discards` drain the map leaves the
/// restart nothing to carry, so no purge is owed and the resume read answers
/// the seeded row.
#[tokio::test]
async fn a_reset_ahead_of_a_detach_copy_still_carries_the_loss() {
    let scope = folder("inbox");
    let h = harness(Some(backfill_row(&scope, b"past-the-hole"))).await;
    h.coverage.note_undelivered(&scope, 1);
    let copies = h.coverage.outstanding_backfill_discards();
    assert_eq!(copies.len(), 1);

    h.writer
        .reset_scope_for_restart(scope.clone())
        .await
        .expect("restart");
    let reply = h
        .writer
        .discard_backfill_progress(copies[0].clone())
        .await
        .expect("writer alive")
        .expect("discard answered");
    assert!(
        matches!(reply, crate::engine::writer::DiscardReply::Stale(_)),
        "the copy arrives after the reset took its request: {reply:?}"
    );

    let durable = h.store.get_ledger(&h.account).await.expect("ledger");
    assert!(durable.purge_owed(&scope, PurgeLane::Backfill));
    let (_, resume) = h
        .writer
        .issue_backfill_permit(scope)
        .await
        .expect("resume read");
    assert_eq!(resume, None, "the next walk must replay the lost page");
}

/// A detach copy of a request the writer already settled must not delete
/// again: under the same scope fence it would remove progress made since.
///
/// Ablation: dropping the map-membership check from
/// `backfill_discard_is_current` answers the second copy `Deleted`.
#[tokio::test]
async fn a_settled_request_refuses_its_detach_copy() {
    let scope = folder("inbox");
    let h = harness(Some(backfill_row(&scope, b"past-the-hole"))).await;
    h.coverage.note_undelivered(&scope, 1);
    let copy = h.coverage.outstanding_backfill_discards().remove(0);
    let first = h
        .writer
        .discard_backfill_progress(copy.clone())
        .await
        .expect("writer alive")
        .expect("discard answered");
    assert!(matches!(
        first,
        crate::engine::writer::DiscardReply::Deleted(_)
    ));
    assert!(!h.coverage.backfill_loss_outstanding(&scope));
    let second = h
        .writer
        .discard_backfill_progress(copy)
        .await
        .expect("writer alive")
        .expect("discard answered");
    assert!(
        matches!(second, crate::engine::writer::DiscardReply::Stale(_)),
        "a settled request's copy must not act again: {second:?}"
    );
}

/// A deletion settles the scope's request in the cut that raises its fence:
/// left in the map, a later restart would take it by scope and owe a purge
/// against the replacement walk's rows.
///
/// Ablation: `reset_scope` calling plain `invalidate_scope` for a deletion
/// leaves the entry for the restart to take.
#[tokio::test]
async fn a_deletion_settles_the_request_it_outdates() {
    let scope = folder("inbox");
    let h = harness(None).await;
    h.coverage.note_undelivered(&scope, 1);
    h.writer
        .reset_scope_for_deletion(scope.clone())
        .await
        .expect("deletion");
    assert!(
        !h.coverage.take_backfill_discard(&scope),
        "the deletion owes its own purge; the request must not outlive it"
    );
}

/// Without a recorded loss the same resets keep the rows, which the next
/// incarnation is entitled to resume from.
#[tokio::test]
async fn a_row_preserving_reset_without_a_loss_keeps_the_resume_row() {
    let scope = folder("inbox");
    let row = backfill_row(&scope, b"page");
    let h = harness(Some(row.clone())).await;
    h.writer
        .reset_scope_for_disable(scope.clone())
        .await
        .expect("disable");
    let (_, resume) = h
        .writer
        .issue_backfill_permit(scope)
        .await
        .expect("resume read");
    assert_eq!(resume, Some(row));
}

/// While the orchestrator waits for a stream subscriber it settles a standing
/// loss, so a consumer driving only the backfill checkpoint helper is no longer
/// answered `Superseded` until a subscriber returns. Afterwards the walk's own
/// loss decision finds nothing to delete, so the progress that consumer earns
/// next survives the subscriber's return.
///
/// Ablation: swapping the service for the plain `wait_for_real_subscriber`
/// leaves the request standing and the permit refused.
#[tokio::test]
async fn the_subscriber_gate_settles_a_loss_for_a_helper_only_consumer() {
    let scope = folder("inbox");
    let h = harness(Some(backfill_row(&scope, b"past-the-hole"))).await;
    h.coverage.note_undelivered(&scope, 1);
    assert!(matches!(
        h.writer.issue_backfill_permit(scope.clone()).await,
        Err(crate::Error::Superseded)
    ));

    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(4));
    let notify = Arc::new(tokio::sync::Notify::new());
    let shutdown = tokio_util::sync::CancellationToken::new();
    let gate = {
        let (delivery, notify, shutdown) =
            (Arc::clone(&delivery), Arc::clone(&notify), shutdown.clone());
        let (coverage, writer, account) =
            (Arc::clone(&h.coverage), h.writer.clone(), h.account.clone());
        tokio::spawn(async move {
            super::wait_for_subscriber_servicing_discards(
                &delivery,
                &notify,
                &shutdown,
                &coverage,
                &writer,
                &account,
                &std::collections::HashSet::new(),
            )
            .await
        })
    };
    for _ in 0..10_000 {
        if !h.coverage.backfill_loss_outstanding(&scope) {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(
        !h.coverage.backfill_loss_outstanding(&scope),
        "the gate must settle the loss with no stream subscriber"
    );
    assert_eq!(
        h.store
            .get_backfill(&h.account, &scope)
            .await
            .expect("read"),
        None,
        "the row past the hole is gone"
    );
    let (_, resume) = h
        .writer
        .issue_backfill_permit(scope.clone())
        .await
        .expect("the helper's permit is issued again");
    assert_eq!(resume, None);
    assert_eq!(
        h.coverage
            .backfill_loss_authority(&scope, h.coverage.scope_fence(&scope)),
        crate::cursor::coverage::LossAuthority::Clear,
        "the returning walk must resume, not delete the helper's new progress"
    );
    shutdown.cancel();
    assert!(!gate.await.expect("gate task"));
}

/// Two losses under one scope fence are two requests: a copy of the first is
/// refused once the second replaced it, so a delete decided on old evidence
/// cannot settle the newer loss.
///
/// Ablation: dropping `revision` from `LossStamp` answers the copy `Deleted`.
#[tokio::test]
async fn a_newer_loss_refuses_the_copy_it_replaced() {
    let scope = folder("inbox");
    let h = harness(Some(backfill_row(&scope, b"past-the-hole"))).await;
    h.coverage.note_undelivered(&scope, 1);
    let copy = h.coverage.outstanding_backfill_discards().remove(0);
    h.coverage.note_undelivered(&scope, 1);
    let reply = h
        .writer
        .discard_backfill_progress(copy)
        .await
        .expect("writer alive")
        .expect("discard answered");
    assert!(
        matches!(reply, crate::engine::writer::DiscardReply::Stale(_)),
        "the copy speaks for a loss a newer one replaced: {reply:?}"
    );
    assert!(h.coverage.backfill_loss_outstanding(&scope));
}

/// A request a fence raise outdated without deleting its rows still condemns
/// them: the walk under the new fence must replay, not resume from them. A
/// walk under the old fence is replaced and replans.
///
/// Ablation: answering `Clear` for a request that is not current lets the
/// walk resume from the rows the request condemned.
#[test]
fn a_stale_request_still_condemns_its_rows() {
    let coverage = PendingCoverage::new();
    let scope = folder("inbox");
    let old = coverage.scope_fence(&scope);
    coverage.note_undelivered(&scope, 1);
    let _ = coverage.invalidate_scope(&scope);
    assert!(!coverage.backfill_loss_outstanding(&scope));
    let current = coverage.scope_fence(&scope);
    assert!(matches!(
        coverage.backfill_loss_authority(&scope, current),
        crate::cursor::coverage::LossAuthority::Condemned(_)
    ));
    assert_eq!(
        coverage.backfill_loss_authority(&scope, old),
        crate::cursor::coverage::LossAuthority::Replaced
    );
}

/// A committed lineage begin retired the rows a pre-begin loss condemned, so
/// that request is settled with them: left standing stale it would make the
/// next walk delete the new lineage's progress. A loss recorded after the
/// begin is the new walk's own and stays.
///
/// Ablation: dropping the `settle_backfill_discard_by_lineage` body leaves the
/// first authority `Condemned`.
#[test]
fn a_committed_lineage_begin_settles_the_loss_it_retired() {
    let coverage = PendingCoverage::new();
    let scope = folder("inbox");
    coverage.note_undelivered(&scope, 1);
    let (_, minted) = coverage
        .open_lineage_begin(&scope, coverage.scope_fence(&scope))
        .expect("begin opens");
    coverage.settle_backfill_discard_by_lineage(&scope, minted);
    assert_eq!(
        coverage.backfill_loss_authority(&scope, minted),
        crate::cursor::coverage::LossAuthority::Clear
    );
    coverage.note_undelivered(&scope, 1);
    coverage.settle_backfill_discard_by_lineage(&scope, minted);
    assert!(coverage.backfill_loss_outstanding(&scope));
}

fn lanes(control: &SyncControl) -> Vec<Checkpoint> {
    let mut lanes: Vec<_> = control.durable_snapshot().checkpoints().to_vec();
    lanes.sort_by_key(|checkpoint| format!("{checkpoint:?}"));
    lanes
}

/// `pause` reports only rows the store still holds: each reset path drops
/// the lanes it deletes, and leaves the rest.
///
/// Ablation: removing the `forget_lanes_durable` call at the top of
/// `reset_scope` leaves the change lane in the snapshot after the restart.
#[tokio::test]
async fn reset_paths_drop_the_lanes_they_delete_from_the_snapshot() {
    let h = harness(None).await;
    let inbox = folder("inbox");
    let other = folder("other");
    let change = Checkpoint::Change(crate::test_common::cursor_for(&inbox, b"G1"));
    let page = Checkpoint::Backfill(backfill_row(&inbox, b"a"));
    let foreign = Checkpoint::Backfill(backfill_row(&other, b"p"));
    for checkpoint in [change, page.clone(), foreign.clone()] {
        h.control.record_checkpoint(checkpoint, None).await;
    }

    h.writer
        .reset_scope_for_restart(inbox.clone())
        .await
        .expect("restart");
    let mut kept = vec![page, foreign.clone()];
    kept.sort_by_key(|checkpoint| format!("{checkpoint:?}"));
    assert_eq!(
        lanes(&h.control),
        kept,
        "a restart deletes the change row and keeps the backfill rows"
    );

    h.coverage.note_undelivered(&inbox, 1);
    h.writer
        .reset_scope_for_disable(inbox)
        .await
        .expect("disable");
    assert_eq!(
        lanes(&h.control),
        vec![foreign.clone()],
        "a reset that owes the loss's purge stops naming the backfill rows"
    );

    h.writer
        .reset_account_for_schema_recovery()
        .await
        .expect("account reset");
    assert_eq!(lanes(&h.control), Vec::new());
}

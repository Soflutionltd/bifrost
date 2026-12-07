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
    tokio::spawn(crate::engine::ack_writer(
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
        _views: (view, p, b),
    }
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

//! A consumer backfill permit and a recorded backfill loss: the resume
//! position a permit hands out, and the persist it admits, are validated
//! against the scope's loss the way a walk's resume position is.

use std::sync::Arc;

use bifrost_types::{AccountId, BackfillCheckpoint, CursorScope};

use crate::Error;
use crate::control::SyncControl;
use crate::cursor::store::CheckpointStore;
use crate::cursor::{InMemoryCheckpointStore, PendingCoverage};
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
    fence: crate::AttachmentFence,
    store: Arc<InMemoryCheckpointStore>,
    coverage: Arc<PendingCoverage>,
    writer: WriterHandle,
    _views: (
        crate::cancel::BoundaryView,
        tokio::sync::watch::Receiver<bifrost_types::Priority>,
        tokio::sync::watch::Receiver<Option<bifrost_types::BandwidthCap>>,
    ),
}

async fn harness(seed: Option<BackfillCheckpoint>) -> Harness {
    let account = AccountId("permit-loss".into());
    let store = Arc::new(InMemoryCheckpointStore::new());
    let fence = store
        .claim_attachment(&account)
        .await
        .expect("claim ownership");
    if let Some(seed) = seed {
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
        super::FencedStore::new(dyn_store, fence),
        control,
        Arc::clone(&coverage),
        rx,
    ));
    Harness {
        account,
        fence,
        store,
        coverage,
        writer: WriterHandle::new(tx),
        _views: (view, p, b),
    }
}

/// A loss recorded before the permit is issued condemns the stored row past
/// the hole: issue is refused, retryable, rather than handing out a position
/// past the lost page. Once the engine's discard settles the loss, issue
/// answers from what remains.
///
/// Ablation: removing the outstanding-loss refusal from
/// `issue_backfill_permit` answers the seeded row.
#[tokio::test]
async fn a_permit_issued_after_a_loss_does_not_resume_past_it() {
    let scope = folder("inbox");
    let h = harness(Some(backfill_row(&scope, b"past-the-hole"))).await;
    h.coverage.note_undelivered(&scope, 1);

    let refused = h.writer.issue_backfill_permit(scope.clone()).await;
    assert!(matches!(refused, Err(Error::Superseded)), "{refused:?}");

    // The orchestrator's unbounded discard settles the loss.
    h.writer
        .discard_backfill_progress(
            h.coverage
                .backfill_discard_for_walk(&scope, h.coverage.scope_fence(&scope)),
        )
        .await
        .expect("writer answered")
        .expect("discard");
    let (permit, resume) = h
        .writer
        .issue_backfill_permit(scope.clone())
        .await
        .expect("permit issued");
    assert_eq!(resume, None, "the rows past the lost page are gone");

    // The attempt is current: its own progress is accepted.
    assert_eq!(
        h.writer
            .persist_backfill(permit, backfill_row(&scope, b"fresh"))
            .await
            .expect("persist after the discard"),
        crate::AckOutcome::Durable
    );
}

/// A loss recorded after the permit was issued condemns the rows it read
/// before anything has deleted them: a persist under that permit is refused
/// and writes nothing.
///
/// Ablation: removing the watermark comparison from `persist_backfill`
/// writes the attempt's row.
#[tokio::test]
async fn a_persist_after_a_later_loss_is_superseded() {
    let scope = folder("inbox");
    let row = backfill_row(&scope, b"page");
    let h = harness(Some(row.clone())).await;
    let (permit, resume) = h
        .writer
        .issue_backfill_permit(scope.clone())
        .await
        .expect("permit issued");
    assert_eq!(resume, Some(row.clone()));

    h.coverage.note_undelivered(&scope, 1);
    let refused = h
        .writer
        .persist_backfill(permit, backfill_row(&scope, b"past-the-hole"))
        .await;
    assert!(matches!(refused, Err(Error::Superseded)), "{refused:?}");
    assert_eq!(
        h.store
            .get_backfill(&h.account, &scope)
            .await
            .expect("read"),
        Some(row),
        "nothing was written"
    );
}

#[tokio::test]
async fn a_permit_cannot_advance_a_durably_retired_lane_before_writer_dispatch() {
    let scope = folder("inbox");
    let row = backfill_row(&scope, b"first-attempt");
    let h = harness(Some(row.clone())).await;
    let (old, resume) = h.writer.issue_backfill_permit(scope.clone()).await.unwrap();
    assert_eq!(resume, Some(row));

    // Retire at the store without dispatching a reset to the writer. The
    // writer's local permit counter and the attachment fence still match.
    h.store
        .invalidate_scope(
            &h.account,
            h.fence,
            crate::RetirementOp::new(h.fence, 1),
            std::slice::from_ref(&scope),
            &[crate::PurgeLane::Backfill],
        )
        .await
        .unwrap();
    let (fresh, resume) = h.writer.issue_backfill_permit(scope.clone()).await.unwrap();
    assert!(resume.is_none());

    let current = backfill_row(&scope, b"replacement-attempt");
    assert_eq!(
        h.writer
            .persist_backfill(fresh, current.clone())
            .await
            .unwrap(),
        crate::AckOutcome::Durable,
    );
    let stale_completion = backfill_row(&scope, b"complete:v2");
    assert!(matches!(
        h.writer.persist_backfill(old, stale_completion).await,
        Err(Error::Superseded),
    ));
    assert_eq!(
        h.store.get_backfill(&h.account, &scope).await.unwrap(),
        Some(current)
    );
}

#[tokio::test]
async fn completion_evidence_does_not_follow_a_retired_backfill_generation() {
    let scope = folder("inbox");
    let h = harness(None).await;
    let (permit, resume) = h.writer.issue_backfill_permit(scope.clone()).await.unwrap();
    assert!(resume.is_none());
    let completion = backfill_row(&scope, b"complete:v2");
    assert_eq!(
        h.writer
            .persist_backfill(permit, completion.clone())
            .await
            .unwrap(),
        crate::AckOutcome::Durable,
    );
    assert_eq!(
        h.writer.get_backfill(scope.clone()).await.unwrap(),
        Some(completion),
    );

    // Ingress can retire the lane while the writer still remembers completion.
    h.store
        .invalidate_scope(
            &h.account,
            h.fence,
            crate::RetirementOp::new(h.fence, 1),
            std::slice::from_ref(&scope),
            &[crate::PurgeLane::Backfill],
        )
        .await
        .unwrap();
    let (permit, resume) = h.writer.issue_backfill_permit(scope.clone()).await.unwrap();
    assert!(
        resume.is_none(),
        "the replacement lane must start a fresh walk"
    );
    assert_eq!(
        h.writer
            .persist_backfill(permit, backfill_row(&scope, b"replacement"))
            .await
            .unwrap(),
        crate::AckOutcome::Durable,
    );
}

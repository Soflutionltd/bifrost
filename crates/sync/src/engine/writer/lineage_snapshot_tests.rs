//! A lineage begin and the control's durable snapshot: the lanes whose rows
//! the begin deletes leave the snapshot `pause` reports.

use std::sync::Arc;

use bifrost_types::{BackfillCheckpoint, Checkpoint, CursorScope, IdentityGeneration};

use crate::control::SyncControl;
use crate::cursor::{InMemoryCheckpointStore, PendingCoverage};

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(bifrost_types::FolderId(name.into()))
}

fn backfill_row(scope: CursorScope, partition: &[u8]) -> Checkpoint {
    Checkpoint::Backfill(BackfillCheckpoint {
        scope,
        partition: bifrost_types::Partition(partition.to_vec()),
        progress_marker: None,
        progress: bifrost_types::BackfillProgress {
            items_done: 1,
            items_estimated: None,
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    })
}

struct Harness {
    coverage: Arc<PendingCoverage>,
    control: SyncControl,
    writer: super::WriterHandle,
    _views: (
        crate::cancel::BoundaryView,
        tokio::sync::watch::Receiver<bifrost_types::Priority>,
        tokio::sync::watch::Receiver<Option<bifrost_types::BandwidthCap>>,
    ),
}

fn harness() -> Harness {
    let account = bifrost_types::AccountId("lineage-snapshot".into());
    let store: Arc<crate::cursor::DynCheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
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
    tokio::spawn(super::ack_writer(
        account,
        store,
        control.clone(),
        Arc::clone(&coverage),
        rx,
    ));
    Harness {
        coverage,
        control,
        writer: super::WriterHandle::new(tx),
        _views: (view, p, b),
    }
}

fn lanes(control: &SyncControl) -> Vec<Checkpoint> {
    let mut lanes: Vec<_> = control.durable_snapshot().checkpoints().to_vec();
    lanes.sort_by_key(|checkpoint| format!("{checkpoint:?}"));
    lanes
}

fn sorted(mut lanes: Vec<Checkpoint>) -> Vec<Checkpoint> {
    lanes.sort_by_key(|checkpoint| format!("{checkpoint:?}"));
    lanes
}

/// A begin forgets the scope's backfill lanes, keeps its change lane unless
/// it deletes the change cursor, and never touches another scope.
#[tokio::test]
async fn a_lineage_begin_drops_the_lanes_it_deletes_from_the_snapshot() {
    let h = harness();
    let inbox = folder("inbox");
    let other = folder("other");
    let change = Checkpoint::Change(crate::test_common::cursor_for(&inbox, b"G1"));
    let foreign = backfill_row(other.clone(), b"p");
    for checkpoint in [
        change.clone(),
        backfill_row(inbox.clone(), b"a"),
        backfill_row(inbox.clone(), b"b"),
        foreign.clone(),
    ] {
        h.control.record_checkpoint(checkpoint).await;
    }
    assert_eq!(lanes(&h.control).len(), 4);

    let fence = h.coverage.scope_fence(&inbox);
    let (_, fence) = h
        .writer
        .begin_lineage(inbox.clone(), IdentityGeneration(vec![b'H']), false, fence)
        .await
        .expect("begin keeping the cursor");
    assert_eq!(
        lanes(&h.control),
        sorted(vec![change, foreign.clone()]),
        "the begin deleted the scope's backfill rows; the snapshot must not name them"
    );

    h.writer
        .begin_lineage(inbox, IdentityGeneration(vec![b'I']), true, fence)
        .await
        .expect("begin deleting the cursor");
    assert_eq!(lanes(&h.control), vec![foreign]);
}

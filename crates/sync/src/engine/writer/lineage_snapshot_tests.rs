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
    harness_with_store(account, store)
}

fn harness_with_store(
    account: bifrost_types::AccountId,
    store: Arc<crate::cursor::DynCheckpointStore>,
) -> Harness {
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

#[tokio::test]
async fn a_lineage_begin_settles_only_the_backfill_mark_of_its_scope() {
    let account = bifrost_types::AccountId("lineage-backfill-mark".into());
    let inbox = folder("inbox");
    let other = folder("other");
    let store: Arc<crate::cursor::DynCheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
    let seed = store.claim_attachment(&account).await.unwrap();
    let mut ledger = crate::cursor::DebtLedger::new();
    ledger.owe_purge(&inbox, crate::cursor::PurgeLane::Backfill);
    ledger.owe_purge(&other, crate::cursor::PurgeLane::Backfill);
    store
        .apply_transition(
            &account,
            seed,
            crate::cursor::CheckpointTransition {
                row_tag: None,
                checkpoint: backfill_row(inbox.clone(), b"old"),
                expected_generation: None,
                ledger,
            },
        )
        .await
        .unwrap();
    let selected = store.read_change_lane(&account, &inbox).await.unwrap();
    let h = harness_with_store(account.clone(), Arc::clone(&store));

    let (_, _, authority) = h
        .writer
        .begin_lineage(
            inbox.clone(),
            IdentityGeneration(vec![b'H']),
            false,
            h.coverage.scope_fence(&inbox),
            Some(super::LineageAuthority {
                generations: selected.generations(),
                change_row: Some(selected.row_identity()),
            }),
        )
        .await
        .expect("begin keeping the change lane");

    let ledger = store.get_ledger(&account).await.unwrap();
    assert!(!ledger.purge_owed(&inbox, crate::cursor::PurgeLane::Backfill));
    assert!(ledger.purge_owed(&other, crate::cursor::PurgeLane::Backfill));
    let resume = h.writer.read_backfill_lane(inbox).await.unwrap();
    assert!(resume.checkpoint.is_none());
    assert_eq!(resume.generation, authority.backfill);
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
        h.control.record_checkpoint(checkpoint, None).await;
    }
    assert_eq!(lanes(&h.control).len(), 4);

    let fence = h.coverage.scope_fence(&inbox);
    let (_, fence, _) = h
        .writer
        .begin_lineage(
            inbox.clone(),
            IdentityGeneration(vec![b'H']),
            false,
            fence,
            None,
        )
        .await
        .expect("begin keeping the cursor");
    assert_eq!(
        lanes(&h.control),
        sorted(vec![change, foreign.clone()]),
        "the begin deleted the scope's backfill rows; the snapshot must not name them"
    );

    h.writer
        .begin_lineage(inbox, IdentityGeneration(vec![b'I']), true, fence, None)
        .await
        .expect("begin deleting the cursor");
    assert_eq!(lanes(&h.control), vec![foreign]);
}

/// The writer's store door drops from the snapshot exactly the lanes each row
/// mutation deletes or replaces, whichever writer path makes it: a change
/// write its change lane (establishment, reattach inserts), a time-window row
/// the time rows it compacts but not a positional sibling, a completion marker
/// every row of its scope, and a lane retirement (purge settles, discards,
/// rollbacks) the lane it names. Another scope is never touched.
///
/// Ablation: removing the `forget_durable` call in
/// `FencedStore::apply_transition` leaves the compacted time row, the change
/// lane and the opaque row in the snapshot; removing the one in `retire_lane`
/// leaves the other scope's row.
#[tokio::test]
async fn the_store_door_drops_every_row_a_mutation_removes_from_the_snapshot() {
    use crate::backfill::marker::BackfillKey;
    let account = bifrost_types::AccountId("store-door-snapshot".into());
    let inbox = folder("inbox");
    let other = folder("other");
    let backend: Arc<crate::cursor::DynCheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
    let fence = backend.claim_attachment(&account).await.unwrap();
    let fenced = super::FencedStore::new(Arc::clone(&backend), fence);
    let coverage = Arc::new(PendingCoverage::new());
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _b) = tokio::sync::watch::channel(None);
    let control = SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    fenced.bind_snapshot(control.clone());
    let time = |from, to| {
        BackfillKey::Time {
            from: Some(from),
            to: Some(to),
        }
        .encode()
        .0
    };
    let change = Checkpoint::Change(crate::test_common::cursor_for(&inbox, b"G1"));
    let opaque = backfill_row(inbox.clone(), b"opaque");
    let old_window = backfill_row(inbox.clone(), &time(1, 2));
    let foreign = backfill_row(other.clone(), b"p");
    for checkpoint in [change.clone(), opaque.clone(), old_window, foreign.clone()] {
        control.announce_durable(checkpoint);
    }
    let write = |checkpoint| crate::cursor::CheckpointTransition {
        row_tag: None,
        checkpoint,
        expected_generation: None,
        ledger: crate::cursor::DebtLedger::new(),
    };

    fenced
        .apply_transition(&account, write(backfill_row(inbox.clone(), &time(3, 4))))
        .await
        .unwrap();
    assert_eq!(
        lanes(&control),
        sorted(vec![change.clone(), opaque.clone(), foreign.clone()]),
        "a time row compacts the older time row and nothing else"
    );

    fenced
        .apply_transition(
            &account,
            write(Checkpoint::Change(crate::test_common::cursor_for(
                &inbox, b"G2",
            ))),
        )
        .await
        .unwrap();
    assert_eq!(lanes(&control), sorted(vec![opaque, foreign.clone()]));

    fenced
        .apply_transition(
            &account,
            write(backfill_row(
                inbox.clone(),
                &BackfillKey::Complete.encode().0,
            )),
        )
        .await
        .unwrap();
    assert_eq!(lanes(&control), vec![foreign]);

    fenced
        .retire_current(&account, &other, crate::cursor::PurgeLane::Backfill)
        .await
        .unwrap();
    assert!(lanes(&control).is_empty());
}

/// A begin that keeps the change row never adopts a row a change-lane mark
/// condemns: it settles the mark (deleting the row) and answers `Superseded`,
/// so the establishment rereads an absent lane rather than carrying the
/// condemned cursor into the new lane generation.
#[tokio::test]
async fn a_keeping_begin_settles_a_condemning_change_mark_instead_of_adopting() {
    let account = bifrost_types::AccountId("lineage-condemned".into());
    let inbox = folder("inbox");
    let store: Arc<crate::cursor::DynCheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
    let seed = store.claim_attachment(&account).await.unwrap();
    let mut ledger = crate::cursor::DebtLedger::new();
    ledger.owe_purge(&inbox, crate::cursor::PurgeLane::Change);
    store
        .apply_transition(
            &account,
            seed,
            crate::cursor::CheckpointTransition {
                row_tag: None,
                checkpoint: Checkpoint::Change(crate::test_common::cursor_for(&inbox, b"G1")),
                expected_generation: None,
                ledger,
            },
        )
        .await
        .unwrap();
    let selected = store.read_change_lane(&account, &inbox).await.unwrap();
    let coverage = Arc::new(PendingCoverage::new());
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _b) = tokio::sync::watch::channel(None);
    let control = SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let (tx, rx) = tokio::sync::mpsc::channel(16);
    tokio::spawn(super::ack_writer(
        account.clone(),
        Arc::clone(&store),
        control,
        Arc::clone(&coverage),
        rx,
    ));
    let writer = super::WriterHandle::new(tx);

    let fence = coverage.scope_fence(&inbox);
    let failure = writer
        .begin_lineage(
            inbox.clone(),
            IdentityGeneration(vec![b'H']),
            false,
            fence,
            Some(super::LineageAuthority {
                generations: selected.generations(),
                change_row: Some(selected.row_identity()),
            }),
        )
        .await
        .expect_err("a condemned row must not be adopted");
    assert!(matches!(failure.error, crate::Error::Superseded));
    assert!(
        store
            .get_change_cursor(&account, &inbox)
            .await
            .unwrap()
            .is_none(),
        "the settle deleted the condemned row"
    );
    assert!(
        store
            .get_scope_lineage(&account, &inbox)
            .await
            .unwrap()
            .is_none(),
        "no lineage began over the condemned row"
    );
    let ledger = store.get_ledger(&account).await.unwrap();
    assert!(!ledger.purge_owed(&inbox, crate::cursor::PurgeLane::Change));
}

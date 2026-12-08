use super::context::{WorkerRole, WorkerTask};
use super::reattach::accepted_push_scopes;
use super::{
    Arc, ChangeCursor, DynCheckpointStore, WriterHandle, WriterRequest, ack_writer, mpsc, oneshot,
    take_ack_writer,
};
use crate::Stamp;
use crate::cursor::store::CheckpointStore;
use crate::mutation::campaign::{
    MutationBucket, classify_item_outcome, queue_unresolved_for_retry,
    should_forward_engine_recovery, unresolved_readback_ids,
};

fn idle_worker(role: WorkerRole) -> WorkerTask {
    let join = tokio::spawn(async {});
    WorkerTask {
        role,
        abort: join.abort_handle(),
        join,
    }
}

/// Detach's writer-last ordering must survive a reordering of the spawn
/// block. The predecessor took `drained[0]`, which is only the writer
/// because it is spawned first.
#[tokio::test]
async fn the_ack_writer_is_taken_by_role_from_any_position() {
    for writer_position in 0..3 {
        let mut workers: Vec<WorkerTask> = (0..3)
            .map(|index| {
                idle_worker(if index == writer_position {
                    WorkerRole::AckWriter
                } else {
                    WorkerRole::Multiplexer
                })
            })
            .collect();
        let taken = take_ack_writer(&mut workers).expect("the writer is present");
        assert_eq!(taken.role, WorkerRole::AckWriter);
        assert_eq!(workers.len(), 2, "only the writer is removed");
        assert!(
            workers.iter().all(|w| w.role == WorkerRole::Multiplexer),
            "the writer must not be left behind (position {writer_position})"
        );
    }
}

/// An empty or writer-free list must not silently promote a stream
/// worker into the writer's teardown phase.
#[tokio::test]
async fn taking_the_ack_writer_from_a_writerless_list_yields_none() {
    let mut empty: Vec<WorkerTask> = Vec::new();
    assert!(take_ack_writer(&mut empty).is_none());
    let mut streams = vec![idle_worker(WorkerRole::Multiplexer)];
    assert!(take_ack_writer(&mut streams).is_none());
    assert_eq!(streams.len(), 1, "a non-writer list is left intact");
}

use crate::error::Error;
use bifrost_types::{CursorScope, EngineDirective, FolderId, MembershipScope, ObjectType};

/// Harness for driving the account writer directly.
/// Keep the raw endpoint here: tests submit private protocol requests and
/// inspect ordering and refusals that producer-facing WriterHandle hides.
fn writer_harness_observed() -> (
    bifrost_types::AccountId,
    Arc<crate::cursor::InMemoryCheckpointStore>,
    Arc<crate::cursor::PendingCoverage>,
    mpsc::Sender<WriterRequest>,
    tokio::task::JoinHandle<()>,
    crate::control::SyncControl,
) {
    writer_harness_with_store(Arc::new(crate::cursor::InMemoryCheckpointStore::new()))
}

fn writer_harness_with_store(
    inner: Arc<crate::cursor::InMemoryCheckpointStore>,
) -> (
    bifrost_types::AccountId,
    Arc<crate::cursor::InMemoryCheckpointStore>,
    Arc<crate::cursor::PendingCoverage>,
    mpsc::Sender<WriterRequest>,
    tokio::task::JoinHandle<()>,
    crate::control::SyncControl,
) {
    let account = bifrost_types::AccountId("acct".into());
    let store: Arc<DynCheckpointStore> = Arc::clone(&inner) as Arc<DynCheckpointStore>;
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let (tx, rx) = mpsc::channel::<WriterRequest>(16);
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _b) = tokio::sync::watch::channel(None);
    // The same `PendingCoverage` backs the control's publication ledger, as
    // it does in `attach`: a harness with two separate ledgers would never
    // observe a boundary registration being retired.
    let control = crate::control::SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let observed = control.clone();
    let writer = tokio::spawn(ack_writer(
        account.clone(),
        store,
        control,
        Arc::clone(&coverage),
        rx,
    ));
    // The watch senders must outlive the writer task.
    std::mem::forget((_view, _p, _b));
    (account, inner, coverage, tx, writer, observed)
}

/// A backfill checkpoint on one partition of one scope.
fn lane_page(scope: &CursorScope, partition: &str, done: u64) -> bifrost_types::Checkpoint {
    bifrost_types::Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
        scope: scope.clone(),
        partition: bifrost_types::Partition(partition.as_bytes().to_vec()),
        progress_marker: None,
        progress: bifrost_types::BackfillProgress {
            items_done: done,
            items_estimated: None,
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
    })
}

/// Publish a completion MARKER the way `emit_backfill_complete` does: the walk's
/// undelivered watermark is stamped into the receipt as the publication is
/// minted, so it survives retirement and supersession.
fn publish_a_marker(
    coverage: &crate::cursor::PendingCoverage,
    checkpoint: &bifrost_types::Checkpoint,
    walk_watermark: crate::cursor::UndeliveredMark,
) -> crate::cursor::AckToken {
    let id = coverage.register_walk_marker(
        checkpoint.clone(),
        crate::cursor::CoverageClaim {
            // These fixtures mint markers on a fresh backfill lane.
            lane_generation: Some(crate::LaneGeneration::default()),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(0),
        },
        walk_watermark,
    );
    coverage.mark_delivered(&id, crate::delivery::ReceiverSequence::for_test(1));
    id
}

/// Publish a backfill page the way the runner does, and mark it delivered.
fn publish_a_page(
    control: &crate::control::SyncControl,
    coverage: &crate::cursor::PendingCoverage,
    checkpoint: &bifrost_types::Checkpoint,
) -> crate::cursor::AckToken {
    let id = control.publish_checkpoint_without_report(checkpoint.clone());
    coverage.mark_delivered(&id, crate::delivery::ReceiverSequence::for_test(1));
    id
}

fn publish_versioned_page(
    control: &crate::control::SyncControl,
    coverage: &crate::cursor::PendingCoverage,
    checkpoint: &bifrost_types::Checkpoint,
    generation: crate::LaneGeneration,
) -> crate::cursor::AckToken {
    let id = control.publish_checkpoint_with_test_generation(checkpoint.clone(), Some(generation));
    coverage.mark_delivered(&id, crate::delivery::ReceiverSequence::for_test(1));
    id
}

/// A durable scope reset retires that scope's publications; the WRITER is what
/// has to make that happen, on both of its invalidation passes, and freeing the
/// backfill bound is a consequence of the retirement rather than a second step.
///
/// Driven through a real `ack_writer` on purpose: a test that called
/// `invalidate_scope` itself would pass with the writer's wiring deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scope_reset_frees_the_backfill_bound_through_the_writer() {
    let (_account, _store, coverage, tx, writer, control) = writer_harness_observed();
    let reset_scope = CursorScope::Account;
    let sibling = CursorScope::Type(ObjectType::Email);

    // Two pages of ONE partition, so the survivor carries a SUBSUMED page. That
    // shape is the finding: an id list taken from the ledger names only the
    // survivor, and a release keyed on those ids leaves the subsumed page
    // charged for ever.
    publish_a_page(&control, &coverage, &lane_page(&reset_scope, "p:0:10", 1));
    publish_a_page(&control, &coverage, &lane_page(&reset_scope, "p:0:10", 2));
    publish_a_page(&control, &coverage, &lane_page(&sibling, "p:0:10", 1));
    assert_eq!(coverage.backfill_in_flight(), 3);

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ResetScope {
        scope: reset_scope.clone(),
        kind: super::writer::ScopeReset::Restart,
        done,
    })
    .await
    .expect("writer accepts the reset");
    wait.await.expect("writer answers").expect("reset succeeds");

    assert_eq!(
        coverage.backfill_in_flight(),
        1,
        "both of the reset scope's pages come back, the subsumed one included; the \
         sibling scope's does not"
    );

    drop(tx);
    let _ = writer.await;
}

/// Discarding a walk's backfill progress must also FENCE that walk, or a late
/// acknowledgement rebuilds exactly the resume position the discard removed.
///
/// The discard exists because the walk left a hole and its rows point past it.
/// A replacement consumer holding one of that walk's later pages can let the
/// delete finish and acknowledge afterwards in perfectly good faith - and an
/// unfenced writer would honour it, write the row back, and hand the next attach
/// a position beyond the pages nobody received. Driven through a real
/// `ack_writer` on purpose: a test that called `invalidate_scope` itself would
/// pass with the writer's wiring deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_discarded_backfill_attempt_cannot_be_rebuilt_by_a_late_ack() {
    let (account, store, coverage, tx, writer, control) = writer_harness_observed();
    let scope = CursorScope::Account;
    let checkpoint = lane_page(&scope, "page:10:20", 5);
    let generation = store
        .read_backfill_lane(&account, &scope)
        .await
        .expect("read authority")
        .generation;
    let publication = publish_versioned_page(&control, &coverage, &checkpoint, generation);

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::DiscardBackfillProgress {
        request: coverage.backfill_discard_for_walk(&scope, coverage.scope_fence(&scope)),
        done,
    })
    .await
    .expect("writer accepts the discard");
    wait.await
        .expect("writer answers")
        .expect("the discard succeeds");

    // The page was in the consumer's hand the whole time, and it answers now.
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(crate::engine::writer::AckRequest {
        scope: scope.clone(),
        checkpoint,
        publication,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer accepts the request");
    let answer = wait.await.expect("writer answers");
    assert!(
        answer.is_err(),
        "an acknowledgement of a discarded attempt's page must be refused, exactly as a \
         reset's is; got {answer:?}"
    );

    assert!(
        store
            .get_backfill(&account, &scope)
            .await
            .expect("store read")
            .is_none(),
        "and no resume position may be rebuilt: the row the discard removed is back, so \
         the next attach resumes past the very hole the discard existed to re-walk"
    );

    drop(tx);
    let _ = writer.await;
}

/// Settling an owed deletion retires the authority a staged ack carries.
/// A fresh walk can then read authority and acknowledge its replacement row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn settling_an_owed_deletion_purge_requires_a_fresh_walk() {
    use crate::cursor::CheckpointStore;
    let account = bifrost_types::AccountId("acct".into());
    let store = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let scope = email_scope();
    let bifrost_types::Checkpoint::Backfill(stale) = lane_page(&scope, "page:0:90", 90) else {
        unreachable!("backfill fixture");
    };
    let mut owed = crate::cursor::DebtLedger::default();
    owed.owe_deletion_purge(&scope);
    let fence = store
        .claim_attachment(&account)
        .await
        .expect("claim seed ownership");
    store
        .apply_transition(
            &account,
            fence,
            crate::cursor::store::CheckpointTransition {
                row_tag: None,
                expected_generation: None,
                checkpoint: bifrost_types::Checkpoint::Backfill(stale),
                ledger: owed,
            },
        )
        .await
        .expect("seed a deleted folder's row with its purge owed");
    let (account, store, coverage, tx, writer, control) = writer_harness_with_store(store);

    let retired = store
        .read_backfill_lane(&account, &scope)
        .await
        .expect("read before purge settlement")
        .generation;
    let old = lane_page(&scope, "page:0:91", 91);
    let publication = publish_versioned_page(&control, &coverage, &old, retired);
    assert!(matches!(
        ack(&tx, old, publication).await,
        Err(Error::AckStore(error)) if matches!(*error, Error::Superseded)
    ));

    let fresh = lane_page(&scope, "page:0:10", 10);
    let generation = WriterHandle::new(tx.clone())
        .read_backfill_lane(scope.clone())
        .await
        .expect("settle purge before issuing authority")
        .generation;
    let publication = publish_versioned_page(&control, &coverage, &fresh, generation);
    assert_eq!(
        ack(&tx, fresh.clone(), publication)
            .await
            .expect("the ack lands"),
        crate::AckOutcome::Durable
    );
    let bifrost_types::Checkpoint::Backfill(fresh) = fresh else {
        unreachable!("backfill fixture");
    };
    assert_eq!(
        store.get_backfill(&account, &scope).await.expect("read"),
        Some(fresh),
        "the deleted folder's row is gone and the acknowledged one is durable"
    );
    assert!(
        !store
            .get_ledger(&account)
            .await
            .expect("ledger")
            .purge_owed(&scope, crate::cursor::PurgeLane::Backfill),
        "the acknowledgement must not write the settled purge mark back"
    );

    drop(tx);
    let _ = writer.await;
}

/// The discard fences the BACKFILL lane and nothing else.
///
/// Fencing the whole scope refused a replacement consumer's acknowledgement of
/// live batches it had genuinely received - an `Unknown` no retry can satisfy,
/// with no reconciliation instruction, after which the live cursor advances past
/// changes nothing replayed. The discard is about this scope's backfill rows, so
/// both halves are asserted here: the live acknowledgement still lands durably,
/// and the discarded attempt's page is still refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_discard_fences_the_backfill_lane_and_leaves_live_acks_alone() {
    let (account, store, coverage, tx, writer, control) = writer_harness_observed();
    let scope = CursorScope::Folder(FolderId("shared".into()));
    let live = bifrost_types::ChangeCursor {
        scope: scope.clone(),
        server_state: bifrost_types::OpaqueChangeState {
            protocol: bifrost_types::ProtocolKind::Imap,
            envelope_version: bifrost_types::PayloadVersion::new(1),
            bytes: vec![7],
        },
        advanced_through: None,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
    };
    let live_checkpoint = bifrost_types::Checkpoint::Change(live);
    let change_generation = store
        .read_change_lane(&account, &scope)
        .await
        .expect("read authority")
        .generation;
    let live_publication = control
        .publish_checkpoint_with_test_generation(live_checkpoint.clone(), Some(change_generation));
    let page = lane_page(&scope, "page:10:20", 5);
    let generation = store
        .read_backfill_lane(&account, &scope)
        .await
        .expect("read authority")
        .generation;
    let page_publication = publish_versioned_page(&control, &coverage, &page, generation);

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::DiscardBackfillProgress {
        request: coverage.backfill_discard_for_walk(&scope, coverage.scope_fence(&scope)),
        done,
    })
    .await
    .expect("writer accepts the discard");
    wait.await
        .expect("writer answers")
        .expect("the discard succeeds");

    // The live batch was received before the discard and is acknowledged after
    // it. It has nothing to do with the backfill rows.
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(crate::engine::writer::AckRequest {
        scope: scope.clone(),
        checkpoint: live_checkpoint,
        publication: live_publication,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer accepts the request");
    let _ = wait
        .await
        .expect("writer answers")
        .expect("a live-lane acknowledgement must survive a backfill discard");
    assert!(
        store
            .get_change_cursor(&account, &scope)
            .await
            .expect("store read")
            .is_some(),
        "and it must be durable: refusing it advances the live cursor past changes \
         nothing replayed"
    );

    // The discarded attempt's page is still refused.
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(crate::engine::writer::AckRequest {
        scope: scope.clone(),
        checkpoint: page,
        publication: page_publication,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer accepts the request");
    assert!(
        wait.await.expect("writer answers").is_err(),
        "a page of the discarded attempt must still be refused, or it rebuilds the \
         resume position the discard removed"
    );

    drop(tx);
    let _ = writer.await;
}

/// A completion marker's acknowledgement survives a transient STORE FAILURE.
///
/// The engine tells the consumer to retry, and `AckFailure::Store` retires the
/// marker's registration on the way out - correctly, since the batch is no longer
/// in flight. The retry then resolves through the publication receipt, and a
/// watermark that had lived on the boundary entry was gone by then: read as "this
/// walk cannot be vouched for", refused, and answered by DELETING every backfill
/// row of the scope and fencing the attempt, while the consumer was told `Ok`.
/// The scope was already settled and the watermark had not moved, so nothing
/// re-walked it that attachment; the next attach re-walked the whole scope.
///
/// The reading rides the RECEIPT, so retirement cannot take it away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marker_ack_retried_after_a_store_failure_keeps_the_scopes_rows() {
    // Armed only once the page below is durable, so the failure lands on the
    // MARKER's write - the one the retry has to be able to repeat.
    let failures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let store: Arc<DynCheckpointStore> = Arc::new(FailingOnceStore {
        inner: crate::cursor::InMemoryCheckpointStore::new(),
        remaining: Arc::clone(&failures),
    });
    let (account, coverage, tx, writer) = writer_harness_over(Arc::clone(&store));
    let scope = email_scope();

    let generation = store
        .read_backfill_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    // A page of the walk, acknowledged and durable.
    let page = backfill_checkpoint(bifrost_types::Partition(b"page:0:10".to_vec()));
    let page_publication = register(
        &coverage,
        &page,
        crate::cursor::CoverageClaim {
            lane_generation: Some(generation),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(0),
        },
    );
    assert_eq!(
        ack(&tx, page, page_publication)
            .await
            .expect("the page persists"),
        crate::AckOutcome::Durable,
    );

    failures.store(1, std::sync::atomic::Ordering::SeqCst);

    // The marker, published under a watermark that never moves: this walk is
    // whole and its completion is legitimate.
    let marker = backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);
    let marker_publication =
        publish_a_marker(&coverage, &marker, coverage.undelivered_watermark(&scope));

    // The store fails once. The consumer is told so and retries.
    assert!(
        matches!(
            ack(&tx, marker.clone(), marker_publication.clone()).await,
            Err(Error::AckStore(_))
        ),
        "the transient store failure reaches the consumer"
    );
    assert_eq!(
        ack(&tx, marker, marker_publication)
            .await
            .expect("and the retry is honoured"),
        crate::AckOutcome::Durable,
    );

    let stored = store
        .get_backfill(&account, &scope)
        .await
        .expect("store read")
        .expect("the retry must have written the marker");
    assert!(
        crate::backfill::partitioner::is_completion_partition(&stored.partition),
        "the retried acknowledgement completes the scope rather than deleting its rows: \
         got {:?}",
        stored.partition
    );

    drop(tx);
    let _ = writer.await;
}

/// The same retry, with a page LOST in between: the reading has to survive the
/// retirement in order to still refuse.
///
/// This is what pins the receipt PLACEMENT on its own. The absence rule and the
/// receipt are two halves of the same repair, and either alone answers the plain
/// store-failure case - so a reading moved back onto the boundary entry, where
/// the store failure's retirement takes it away, passes that test. Here a page is
/// swept undelivered between the failure and the retry: the walk really is holed,
/// and only a reading that survived the retirement can say so. With the reading
/// on the entry the retry reads `Unvouchable` instead, withholds without
/// discarding, and leaves the walk's rows in place as a resume position past the
/// hole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marker_ack_retried_after_a_loss_still_discards_the_walks_rows() {
    let failures = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let store: Arc<DynCheckpointStore> = Arc::new(FailingOnceStore {
        inner: crate::cursor::InMemoryCheckpointStore::new(),
        remaining: Arc::clone(&failures),
    });
    let (account, coverage, tx, writer) = writer_harness_over(Arc::clone(&store));
    let scope = email_scope();

    let generation = store
        .read_backfill_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    // A page of the walk, acknowledged and durable: the resume position that must
    // not survive.
    let page = backfill_checkpoint(bifrost_types::Partition(b"page:0:10".to_vec()));
    let page_publication = register(
        &coverage,
        &page,
        crate::cursor::CoverageClaim {
            lane_generation: Some(generation),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(0),
        },
    );
    assert_eq!(
        ack(&tx, page, page_publication)
            .await
            .expect("the page persists"),
        crate::AckOutcome::Durable,
    );

    // A second page, delivered and unacknowledged - what the sweep will strand.
    let stranded = register(
        &coverage,
        &backfill_checkpoint(bifrost_types::Partition(b"page:10:20".to_vec())),
        crate::cursor::CoverageClaim {
            lane_generation: Some(generation),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(0),
        },
    );
    coverage.mark_delivered(&stranded, crate::delivery::ReceiverSequence::for_test(1));

    let marker = backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);
    let marker_publication =
        publish_a_marker(&coverage, &marker, coverage.undelivered_watermark(&scope));

    failures.store(1, std::sync::atomic::Ordering::SeqCst);
    assert!(
        ack(&tx, marker.clone(), marker_publication.clone())
            .await
            .is_err(),
        "the transient store failure reaches the consumer"
    );

    // The receiver departs before the consumer retries. Its page reached nobody
    // who can answer for it, so this walk is holed.
    assert_eq!(coverage.release_undelivered(None), 1);

    assert_eq!(
        ack(&tx, marker, marker_publication)
            .await
            .expect("the retry is honoured"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::WalkNotWhole),
    );

    assert!(
        store
            .get_backfill(&account, &scope)
            .await
            .expect("store read")
            .is_none(),
        "the retry must still see the loss and discard the walk's rows; a reading that \
         vanished with the retirement cannot, and leaves a resume position past the hole"
    );

    drop(tx);
    let _ = writer.await;
}

/// The same arm, one attachment later: an acknowledgement REPLAYED after a
/// detach and re-attach must not delete a legitimately durable marker.
///
/// The receipt travels with the id the consumer persisted, so the reading comes
/// back - taken against a per-scope counter that no longer exists, in a ledger
/// that starts every scope at zero. Comparing it there refuses a marker nothing
/// is wrong with. The id's high bits say which `PendingCoverage` minted it, so
/// the answer is "not a marker this attachment can judge", which refuses nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marker_ack_replayed_after_reattach_leaves_the_durable_marker() {
    let scope = email_scope();
    let marker = backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);

    // The PREVIOUS attachment mints the marker, under a watermark of its own.
    let previous = crate::cursor::PendingCoverage::new();
    previous.note_undelivered(&scope, 5);
    let replayed = publish_a_marker(&previous, &marker, previous.undelivered_watermark(&scope));

    // A fresh attachment: new ledger, every scope back at zero - and the marker
    // ALREADY DURABLE, which is the case this test is about. Starting from an
    // empty store would let the replay's own write satisfy the assertion, which
    // is the opposite of what is being pinned.
    let account = bifrost_types::AccountId("acct".into());
    let store = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let fence = store
        .claim_attachment(&account)
        .await
        .expect("claim seed ownership");
    store
        .put_backfill(
            &account,
            fence,
            match &marker {
                bifrost_types::Checkpoint::Backfill(backfill) => backfill.clone(),
                other => panic!("the marker is a backfill checkpoint: {other:?}"),
            },
        )
        .await
        .expect("seed the durable marker an earlier attachment earned");
    let (account, store, coverage, tx, writer, _control) = writer_harness_with_store(store);
    assert_eq!(
        coverage.undelivered_watermark(&scope),
        crate::cursor::UndeliveredMark::for_test(0)
    );
    assert_eq!(
        coverage.walk_watermark(&replayed),
        None,
        "a prior attachment's id is not one this ledger can interpret"
    );
    assert_eq!(
        ack(&tx, marker, replayed).await.expect("replay honoured"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::Unvouchable),
    );

    let stored = store
        .get_backfill(&account, &scope)
        .await
        .expect("store read")
        .expect("the replay must not delete the scope's rows");
    assert!(
        crate::backfill::partitioner::is_completion_partition(&stored.partition),
        "a marker replayed across a re-attach carries a reading this ledger cannot \
         interpret; discarding on it deletes a completion an earlier attachment \
         legitimately earned"
    );

    drop(tx);
    let _ = writer.await;
}

/// The other direction of the same rule: a replay must not CREATE a completion
/// either.
///
/// The interleaving is ordinary. A consumer holds an unacknowledged page, a
/// replacement receives the marker, and the detach beats the replacement's
/// acknowledgement to the writer. On reattach the orchestrator parks on
/// `wait_for_real_subscriber`, the replacement subscribes and flushes its pending
/// acknowledgements, and that replayed marker resolves through the receipt
/// fallback - landing a durable completion BEFORE the fresh walk has even read
/// `get_backfill`. The scope is then skipped and the stranded page is never
/// re-offered. A reading this ledger cannot interpret is not evidence in either
/// direction: withhold, and let the new attachment earn its own marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replayed_marker_does_not_create_a_completion_the_new_attachment_never_earned() {
    let scope = email_scope();
    let marker = backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);

    let previous = crate::cursor::PendingCoverage::new();
    let replayed = publish_a_marker(&previous, &marker, previous.undelivered_watermark(&scope));

    // A fresh attachment over an EMPTY store: nothing here has earned anything.
    let (account, store, _coverage, tx, writer) = writer_harness();
    assert_eq!(
        ack(&tx, marker, replayed).await.expect("replay honoured"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::Unvouchable),
    );

    let stored = store
        .get_backfill(&account, &scope)
        .await
        .expect("store read");
    assert!(
        !crate::backfill::plan::backfill_complete_recorded(stored.as_ref()),
        "a replayed marker must not record a completion this ledger cannot vouch for: \
         the fresh walk reads this row back and answers Skip, so the page the departed \
         consumer stranded is never re-offered. got {stored:?}"
    );

    drop(tx);
    let _ = writer.await;
}

/// A failed delete does NOT settle the request it could not satisfy.
///
/// The rows are exactly where they were, so a request consumed by a delete that
/// did not happen is a repair nobody will attempt again: the teardown drain finds
/// nothing to retry, and the next attach resumes from a position past the hole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_discard_leaves_the_request_for_the_next_attempt() {
    let store: Arc<DynCheckpointStore> = Arc::new(FailingDeleteStore {
        inner: Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
    });
    let (_account, coverage, tx, writer) = writer_harness_over(Arc::clone(&store));
    let scope = email_scope();

    // A loss recorded: the request is outstanding.
    coverage.note_undelivered(&scope, 1);

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::DiscardBackfillProgress {
        request: coverage.backfill_discard_for_walk(&scope, coverage.scope_fence(&scope)),
        done,
    })
    .await
    .expect("writer accepts the discard");
    assert!(
        wait.await.expect("writer answers").is_err(),
        "the store refuses the delete"
    );

    assert!(
        coverage.take_backfill_discard(&scope),
        "the request must still be outstanding after a delete that failed - the rows it \
         was asked to remove are still there, and consuming the request would leave \
         teardown with nothing to retry"
    );

    drop(tx);
    let _ = writer.await;
}

/// A replay whose completion marker commits settles the request its failed
/// pre-retry delete left standing.
///
/// The pre-retry delete failed, the retry walked from scratch anyway (its
/// baseline counts the loss), and its marker is acknowledged: the committed
/// completion compacts every row of the scope, the rows past the hole with
/// them. Leaving the request standing kept consumer permits answering
/// `Superseded` for the rest of the attachment and let detach delete the
/// completion the replay had just earned. A loss recorded after the settle is
/// a new request.
///
/// Ablation: dropping the settle from the acknowledgement's commit leaves the
/// request outstanding.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_replay_settles_the_request_its_failed_delete_left() {
    let store: Arc<DynCheckpointStore> = Arc::new(FailingDeleteStore {
        inner: Arc::new(crate::cursor::InMemoryCheckpointStore::new()),
    });
    let (_account, coverage, tx, writer) = writer_harness_over(Arc::clone(&store));
    let scope = email_scope();

    coverage.note_undelivered(&scope, 1);
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::DiscardBackfillProgress {
        request: coverage.backfill_discard_for_walk(&scope, coverage.scope_fence(&scope)),
        done,
    })
    .await
    .expect("writer accepts the discard");
    assert!(wait.await.expect("writer answers").is_err());
    assert!(coverage.backfill_loss_outstanding(&scope));

    // The replay, begun under the post-loss reading, publishes its marker.
    let marker = backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);
    let publication = publish_a_marker(&coverage, &marker, coverage.undelivered_watermark(&scope));
    assert_eq!(
        ack(&tx, marker, publication).await.expect("ack honoured"),
        crate::AckOutcome::Durable,
    );
    assert!(
        !coverage.backfill_loss_outstanding(&scope),
        "the committed replay compacted the rows the request condemned"
    );

    coverage.note_undelivered(&scope, 1);
    assert!(
        coverage.backfill_loss_outstanding(&scope),
        "a later loss is a request of its own"
    );

    drop(tx);
    let _ = writer.await;
}

/// A CEILINGED discard does not answer the outstanding request, so it must not
/// take it.
///
/// The ack path's discard is bounded by the refused marker's id - it retires that
/// attempt and no newer one - while its delete takes every row of the scope. A
/// delayed W1 marker acknowledgement arriving during W2 therefore leaves W2's own
/// loss unrepaired: W2's consumer goes on acknowledging pages that rebuild rows
/// past W2's hole, and a detach before W2's walk end would find nothing left to
/// drain. Only an unbounded discard - the orchestrator's, which runs when no
/// newer attempt exists - is the whole repair the request asks for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ceilinged_discard_leaves_the_request_outstanding() {
    let (_account, _store, coverage, tx, writer, _control) = writer_harness_observed();
    let scope = email_scope();

    // W1's marker, published under the reading of its own walk.
    let marker = backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);
    let marker_publication =
        publish_a_marker(&coverage, &marker, coverage.undelivered_watermark(&scope));

    // A consumer backfill attempt that read the rows before the discard. Issued
    // BEFORE W2's loss: a permit asked for after it is refused while the loss
    // is outstanding.
    let handle = WriterHandle::new(tx.clone());
    let (permit, _) = handle
        .issue_backfill_permit(scope.clone())
        .await
        .expect("permit");

    // W2 loses a page: the watermark moves and W2's request is outstanding.
    coverage.note_undelivered(&scope, 1);

    // The delayed W1 acknowledgement is refused and discards - ceilinged at W1's
    // marker.
    assert_eq!(
        ack(&tx, marker, marker_publication)
            .await
            .expect("ack honoured"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::WalkNotWhole),
    );

    assert!(
        coverage.take_backfill_discard(&scope),
        "W2's request must still be outstanding: the ceilinged discard retired W1's \
         attempt only, so nothing has answered W2's loss, and clearing it here leaves \
         teardown with nothing to drain"
    );

    // The ceilinged discard still DELETED the rows (no newer attempt had
    // published), so the attempt that read them is revoked. Its backfill fence
    // reading would not show it: both discard passes use the same ceiling. (W2's
    // loss after the permit refuses the persist on its own too, through the
    // permit's watermark.)
    let bifrost_types::Checkpoint::Backfill(stale_position) = lane_page(&scope, "page:0:10", 5)
    else {
        unreachable!("backfill fixture");
    };
    assert!(matches!(
        handle.persist_backfill(permit, stale_position).await,
        Err(Error::Superseded)
    ));
    drop(handle);

    drop(tx);
    let _ = writer.await;
}

/// And a delayed acknowledgement of an OLD walk's marker must not DELETE the
/// rows a later attempt earned.
///
/// The ceiling bounds the ledger retirement; `delete_backfill` takes every row of
/// the scope and knows nothing of publication ids. So the refusal that protects
/// the retry's publications was still deleting the retry's durable completion -
/// acknowledged by the consumer, legitimately earned, and the only thing standing
/// between the next attach and a full re-walk of the scope. The fence is the whole
/// of what a ceilinged discard may safely do once a newer attempt has published:
/// the request it cannot answer stays outstanding, and the newer attempt's own
/// repair is what removes rows if any need removing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_marker_ack_leaves_a_later_attempts_rows_alone() {
    let (account, store, coverage, tx, writer, control) = writer_harness_observed();
    let scope = email_scope();

    // W1's marker, published under the reading of its own walk.
    let stale = backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);
    let stale_publication =
        publish_a_marker(&coverage, &stale, coverage.undelivered_watermark(&scope));

    // W1 loses a page, so the delayed acknowledgement below will be refused.
    coverage.note_undelivered(&scope, 1);

    // W2 is under way: a page of its own, acknowledged and durable. That row is
    // W2's resume position, and it is the only thing standing between the next
    // attach and a re-walk of everything W2 has already offered.
    let retry_page = lane_page(&scope, "page:0:10", 5);
    let generation = store
        .read_backfill_lane(&account, &scope)
        .await
        .expect("read authority")
        .generation;
    let retry_publication = publish_versioned_page(&control, &coverage, &retry_page, generation);
    assert_eq!(
        ack(&tx, retry_page, retry_publication)
            .await
            .expect("the retry's page persists"),
        crate::AckOutcome::Durable,
    );
    assert!(
        store
            .get_backfill(&account, &scope)
            .await
            .expect("store read")
            .is_some(),
        "the staging is only meaningful with the later attempt's row durable"
    );

    // Only now does W1's marker acknowledgement arrive.
    assert_eq!(
        ack(&tx, stale, stale_publication)
            .await
            .expect("the consumer's acknowledgement is honoured"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::WalkNotWhole),
    );

    let stored = store
        .get_backfill(&account, &scope)
        .await
        .expect("store read");
    assert!(
        stored.is_some(),
        "the later attempt's rows are not the refused attempt's to delete: taking them \
         throws away everything W2 has offered so far and costs a walk from scratch"
    );

    drop(tx);
    let _ = writer.await;
}

/// A delayed acknowledgement of an OLD walk's marker must not retire the retry
/// that has already started.
///
/// The refusal is right and the discard it triggers is right; its reach is the
/// question. The marker is the last thing its walk published, so everything of
/// that attempt sits at or below its id - and a retry that is already publishing
/// sits above it. Retiring those too costs the retry its in-flight pages and
/// hands the consumer a stream of refusals it can do nothing about.
///
/// A LEDGER-level pin of the ceiling, and staged as one: the orchestrator cannot
/// actually produce this exact state, because its pre-retry discard retires the
/// old attempt before the retry publishes anything. What is being pinned is the
/// reach of `invalidate_scope_backfill`'s bound, which the writer's own path
/// reaches from a delayed acknowledgement. The refusal here goes through the
/// watermark COMPARISON - asserted below - and not through the "no reading at
/// all" arm, which refuses nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_marker_ack_leaves_the_retrys_pages_alone() {
    let (account, store, coverage, tx, writer, control) = writer_harness_observed();
    let scope = CursorScope::Account;

    let generation = store
        .read_backfill_lane(&account, &scope)
        .await
        .expect("read authority")
        .generation;
    // The old walk: a page, then its marker, published under a watermark that
    // then moves - a page of that walk reached nobody.
    publish_versioned_page(
        &control,
        &coverage,
        &lane_page(&scope, "page:0:10", 1),
        generation,
    );
    let marker = bifrost_types::Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
        scope: scope.clone(),
        partition: crate::backfill::partitioner::completion_partition(),
        progress_marker: None,
        progress: bifrost_types::BackfillProgress {
            items_done: 99,
            items_estimated: None,
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    });
    let marker_publication =
        publish_a_marker(&coverage, &marker, coverage.undelivered_watermark(&scope));
    coverage.note_undelivered(&scope, 1);

    // The RETRY is already under way: a page of its own, and its own marker
    // registered and tagged - both of which the stale acknowledgement must leave
    // exactly as it found them.
    let retry_page = lane_page(&scope, "page:20:30", 2);
    let retry_publication = publish_versioned_page(&control, &coverage, &retry_page, generation);
    let retry_marker = bifrost_types::Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
        scope: scope.clone(),
        partition: crate::backfill::partitioner::completion_partition(),
        progress_marker: None,
        progress: bifrost_types::BackfillProgress {
            items_done: 199,
            items_estimated: None,
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    });
    let retry_tag = coverage.undelivered_watermark(&scope);
    let _retry_marker_publication = publish_a_marker(&coverage, &retry_marker, retry_tag);
    let in_flight_before = coverage.backfill_in_flight();

    // STAGING, not an assertion about the retirement: the reading lives on an
    // immutable receipt field, so neither of these can be moved by anything under
    // test. What they establish is that the acknowledgement below takes the
    // watermark COMPARISON arm - the old marker still reports the reading it was
    // published under, and the scope's has moved - rather than the "no reading at
    // all" arm, which refuses nothing and would leave the charge assertion
    // measuring a discard that never ran.
    assert_eq!(
        coverage.walk_watermark(&marker_publication),
        Some(crate::cursor::UndeliveredMark::for_test(0))
    );
    assert_ne!(
        coverage.undelivered_watermark(&scope),
        crate::cursor::UndeliveredMark::for_test(0)
    );

    // Now the stale marker is acknowledged. It is refused, and its attempt is
    // discarded.
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(crate::engine::writer::AckRequest {
        scope: scope.clone(),
        checkpoint: marker,
        publication: marker_publication,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer accepts the request");
    let _ = wait
        .await
        .expect("writer answers")
        .expect("the consumer's acknowledgement is honoured");

    // The retry's own registrations are untouched. Acknowledgeability alone does
    // not prove that: `claim_checkpoint` falls back to the publication RECEIPT,
    // so a page whose claim was retired still answers - which is exactly why the
    // earlier version of this test passed against an unbounded retirement. The
    // CHARGE and the tagged watermark are what the retirement takes away.
    assert_eq!(
        coverage.backfill_in_flight(),
        in_flight_before - 2,
        "exactly the refused marker's own attempt loses its charge - its page and the \
         marker itself - and nothing of the retry's: taking the retry's pages too stops \
         the bound binding for as many pages as it held"
    );

    // The retry's page must still be acknowledgeable.
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(crate::engine::writer::AckRequest {
        scope,
        checkpoint: retry_page,
        publication: retry_publication,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer accepts the request");
    let _ = wait.await.expect("writer answers").expect(
        "a page the RETRY published is newer than the marker being refused and must \
                 stay acknowledgeable",
    );

    drop(tx);
    let _ = writer.await;
}

/// Open debt must not MASK the discard a lost walk needs.
///
/// The two refusals answer different questions and only one of them is about the
/// walk. Evaluating debt first withholds the marker - which looks like the right
/// outcome - while the walk's positional rows, which point past the page nobody
/// received, sit in the store untouched; a detach before the in-memory retry then
/// hands a fresh attach a resume position beyond the hole.
#[tokio::test]
async fn open_debt_does_not_mask_the_discard_a_lost_walk_needs() {
    let (account, store, coverage, tx, writer) = writer_harness();

    let generation = store
        .read_backfill_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    // A degraded page, acknowledged: that is BOTH the scope's open debt and the
    // durable row this walk leaves behind.
    let page = backfill_checkpoint(bifrost_types::Partition(b"page:0:10".to_vec()));
    let page_publication = register(
        &coverage,
        &page,
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(email_scope()),
                vec![unrepresentable("broken")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
        )
        .with_test_generation(generation),
    );
    assert_eq!(
        ack(&tx, page, page_publication)
            .await
            .expect("ack persisted"),
        crate::AckOutcome::Durable,
    );
    assert!(
        store
            .get_backfill(&account, &email_scope())
            .await
            .expect("store read")
            .is_some(),
        "the walk left a durable row, which is what the discard has to remove"
    );

    // The walk's completion marker, published under a watermark that then moves:
    // a page of this walk reached nobody.
    let marker = backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);
    let marker_publication = publish_a_marker(
        &coverage,
        &marker,
        coverage.undelivered_watermark(&email_scope()),
    );
    coverage.note_undelivered(&email_scope(), 1);

    // Both conditions now hold. The consumer's acknowledgement is honoured; the
    // marker is withheld either way, and the rows must go.
    assert_eq!(
        ack(&tx, marker, marker_publication)
            .await
            .expect("ack honoured"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::WalkNotWhole),
    );

    assert!(
        store
            .get_backfill(&account, &email_scope())
            .await
            .expect("store read")
            .is_none(),
        "a walk that lost a page must have its rows discarded whatever the scope's debt \
         state; debt is a property of the scope, and this is a property of the walk"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// The common shape: the control handle is only needed by the tests that
/// assert what a boundary waiter would be told.
fn writer_harness() -> (
    bifrost_types::AccountId,
    Arc<crate::cursor::InMemoryCheckpointStore>,
    Arc<crate::cursor::PendingCoverage>,
    mpsc::Sender<WriterRequest>,
    tokio::task::JoinHandle<()>,
) {
    let (account, store, coverage, tx, writer, _control) = writer_harness_observed();
    (account, store, coverage, tx, writer)
}

/// Same writer, but over a caller-supplied store so a test can observe or
/// stall an individual durable call.
fn writer_harness_over(
    store: Arc<DynCheckpointStore>,
) -> (
    bifrost_types::AccountId,
    Arc<crate::cursor::PendingCoverage>,
    mpsc::Sender<WriterRequest>,
    tokio::task::JoinHandle<()>,
) {
    let account = bifrost_types::AccountId("acct".into());
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let (tx, rx) = mpsc::channel::<WriterRequest>(16);
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _b) = tokio::sync::watch::channel(None);
    // The control's publication ledger IS the coverage handed to the writer, as
    // `attach` wires it. Two separate ledgers here would mean the writer's
    // `retire_publication` touches nothing a test can observe - and a test that
    // stages a retirement would silently stage nothing.
    let control = crate::control::SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let writer = tokio::spawn(ack_writer(
        account.clone(),
        store,
        control,
        Arc::clone(&coverage),
        rx,
    ));
    std::mem::forget((_view, _p, _b));
    (account, coverage, tx, writer)
}

/// A page published INSIDE the reset's own store awaits, staged rather than
/// argued.
///
/// The separate-permit design lost this twice over. It released the lane once up
/// front, which woke the parked producer; the still-running walk then published
/// inside the await window and took a permit that the reset's second pass
/// retired-and-fenced but never returned. Its successor released by the ids the
/// ledger reported retired, and hit a narrower version: a publication registered
/// after the retirement kept its permit anyway.
///
/// Both vanish when the registration IS the capacity, and this pins that it does:
/// the page is registered while the writer is parked, and the second invalidation
/// pass frees it because it removes it.
///
/// `GatedDeleteStore` parks the writer inside its deletes, which is the only
/// place this interleaving can be produced on demand.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_published_inside_a_resets_await_window_frees_the_bound() {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let gate_store = Arc::new(GatedDeleteStore::new(Arc::clone(&inner)));
    let store: Arc<DynCheckpointStore> = Arc::clone(&gate_store) as Arc<DynCheckpointStore>;
    let account = bifrost_types::AccountId("acct".into());
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let (tx, rx) = mpsc::channel::<WriterRequest>(16);
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _b) = tokio::sync::watch::channel(None);
    let control = crate::control::SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let observed = control.clone();
    let writer = tokio::spawn(ack_writer(
        account.clone(),
        store,
        control,
        Arc::clone(&coverage),
        rx,
    ));
    std::mem::forget((_view, _p, _b));

    let scope = email_scope();
    publish_a_page(&observed, &coverage, &lane_page(&scope, "page:0:10", 1));
    assert_eq!(coverage.backfill_in_flight(), 1);

    let handle = WriterHandle::new(tx.clone());
    let reset_scope = scope.clone();
    let reset = tokio::spawn(async move { handle.reset_scope_for_restart(reset_scope).await });

    // Park the writer inside the reset's deletes - after its first invalidation
    // pass, before its second.
    gate_store
        .entered
        .acquire()
        .await
        .expect("writer reached the delete")
        .forget();

    // The still-running walk publishes TWO more pages of one partition right
    // here, so the second is a survivor carrying a subsumed predecessor.
    publish_a_page(&observed, &coverage, &lane_page(&scope, "page:10:20", 1));
    publish_a_page(&observed, &coverage, &lane_page(&scope, "page:10:20", 2));
    assert_eq!(
        coverage.backfill_in_flight(),
        2,
        "the in-window pages are charged"
    );

    gate_store.release.add_permits(1);
    reset.await.expect("reset task").expect("reset");

    assert_eq!(
        coverage.backfill_in_flight(),
        0,
        "the reset retired them, and the retirement is what frees the bound; nothing \
         can ever acknowledge a fenced page, so leaving it charged is permanent"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// FINDING 8. A token from one lane presented with another lane's checkpoint is
/// REFUSED, and a refusal is not evidence of delivery: nothing may be retired,
/// and the live publication the token names must keep its capacity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rejected_acknowledgement_frees_no_capacity() {
    let (_account, _store, coverage, tx, writer, control) = writer_harness_observed();
    let x = lane_page(&CursorScope::Account, "page:0:10", 1);
    let y = lane_page(&CursorScope::Type(ObjectType::Email), "page:0:10", 1);
    publish_a_page(&control, &coverage, &x);
    let y_id = publish_a_page(&control, &coverage, &y);
    assert_eq!(coverage.backfill_in_flight(), 2);

    // Y's token, X's checkpoint. The lanes disagree, so the ledger refuses.
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(crate::engine::writer::AckRequest {
        scope: CursorScope::Account,
        checkpoint: x,
        publication: y_id,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer accepts the request");
    assert!(
        wait.await.expect("writer answers").is_err(),
        "a lane mismatch must be refused"
    );

    assert_eq!(
        coverage.backfill_in_flight(),
        2,
        "a refused acknowledgement is evidence about the caller, not about delivery; \
         retiring on it frees a live publication's capacity"
    );

    drop(tx);
    let _ = writer.await;
}

/// A store failure is the other half of that pair, and DOES retire: the consumer
/// took delivery and answered, so the batch is no longer in flight even though
/// nothing became durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_store_write_still_frees_the_bound() {
    let store: Arc<DynCheckpointStore> = Arc::new(FailingTransitionStore::default());
    let account = bifrost_types::AccountId("acct".into());
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let (tx, rx) = mpsc::channel::<WriterRequest>(16);
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _b) = tokio::sync::watch::channel(None);
    let control = crate::control::SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let observed = control.clone();
    let generation = store
        .read_backfill_lane(&account, &CursorScope::Account)
        .await
        .expect("read authority")
        .generation;
    let writer = tokio::spawn(ack_writer(
        account.clone(),
        store,
        control,
        Arc::clone(&coverage),
        rx,
    ));
    std::mem::forget((_view, _p, _b));

    // TWO pages of one partition, so the second SUBSUMES the first - and the
    // acknowledgement below names the SUPERSEDED one. Acknowledging the survivor
    // instead passes without the subsumed-id branch in `retire_publication`,
    // because removing the survivor's entry takes the whole charge with it; only
    // an acknowledgement of the subsumed page can tell the two apart.
    let first = lane_page(&CursorScope::Account, "p", 1);
    let first_id = publish_versioned_page(&observed, &coverage, &first, generation);
    publish_versioned_page(
        &observed,
        &coverage,
        &lane_page(&CursorScope::Account, "p", 2),
        generation,
    );
    assert_eq!(coverage.backfill_in_flight(), 2);

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(crate::engine::writer::AckRequest {
        scope: CursorScope::Account,
        checkpoint: first,
        publication: first_id,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer accepts the request");
    assert!(wait.await.expect("writer answers").is_err());

    assert_eq!(
        coverage.backfill_in_flight(),
        1,
        "the consumer took delivery of the SUPERSEDED page and answered for it, so its \
         charge must come off the survivor; the survivor's own page is still owed. \
         Holding the bound over a transient store failure parks cold start for the \
         life of the attachment"
    );

    drop(tx);
    let _ = writer.await;
}

/// A store whose `apply_transition` always fails, so a test can separate "the
/// acknowledgement was refused" from "the write did not land".
#[derive(Default)]
struct FailingTransitionStore {
    inner: crate::InMemoryCheckpointStore,
}

impl crate::cursor::store::CheckpointStore for FailingTransitionStore {
    crate::delegate_store_generations!(inner);
    fn claim_attachment<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<crate::cursor::AttachmentFence, Error>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { Ok(crate::cursor::AttachmentFence::new(1)) })
    }

    fn get_scope_lineage<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
        _scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Option<crate::cursor::ScopeLineage>, Error>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { Ok(None) })
    }

    fn begin_scope_lineage<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
        _fence: crate::cursor::AttachmentFence,
        _begin: crate::cursor::LineageBegin,
        _ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<crate::ScopeGenerations, Error>> + Send + 'a>,
    > {
        Box::pin(async { Err(Error::CheckpointStore("store is down".into())) })
    }

    fn clear_account_checkpoints<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
        _fence: crate::cursor::AttachmentFence,
        _ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn put_change_cursor<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
        _fence: crate::cursor::AttachmentFence,
        _cursor: bifrost_types::ChangeCursor,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async { Err(Error::CheckpointStore("store is down".into())) })
    }

    fn get_change_cursor<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
        _scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Option<bifrost_types::ChangeCursor>, Error>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { Ok(None) })
    }

    fn put_backfill<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
        _fence: crate::cursor::AttachmentFence,
        _checkpoint: bifrost_types::BackfillCheckpoint,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async { Err(Error::CheckpointStore("store is down".into())) })
    }

    fn read_backfill_lane<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
        _scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::LaneRead<bifrost_types::BackfillCheckpoint>, Error>,
                > + Send
                + 'a,
        >,
    > {
        Box::pin(async {
            Ok(crate::LaneRead {
                generation: crate::LaneGeneration::default(),
                checkpoint: None,
            })
        })
    }

    fn retire_lane<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
        _fence: crate::cursor::AttachmentFence,
        _scope: &'a CursorScope,
        _lane: crate::PurgeLane,
        _expect: crate::RetireExpect,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Error>> + Send + 'a>> {
        Box::pin(async { Ok(true) })
    }

    fn apply_transition<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
        _fence: crate::cursor::AttachmentFence,
        _transition: crate::cursor::store::CheckpointTransition,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async { Err(Error::CheckpointStore("store is down".into())) })
    }

    fn put_ledger<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
        _fence: crate::cursor::AttachmentFence,
        _ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn get_ledger<'a>(
        &'a self,
        _account: &'a bifrost_types::AccountId,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<crate::cursor::DebtLedger, Error>> + Send + 'a>,
    > {
        Box::pin(async { Ok(crate::cursor::DebtLedger::default()) })
    }
}

/// Wraps a store and parks inside `delete_change_cursor` until released, so
/// a test can act inside the writer's await window rather than around it.
/// An in-memory store whose `delete_backfill` always FAILS.
struct FailingDeleteStore {
    inner: Arc<crate::cursor::InMemoryCheckpointStore>,
}

impl CheckpointStore for FailingDeleteStore {
    crate::delegate_store_bookkeeping!(inner);

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        _fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        let _ = (account, ledger);
        Box::pin(async { Err(Error::CheckpointStore("delete refused".into())) })
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        transition: crate::cursor::store::CheckpointTransition,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.apply_transition(account, fence, transition)
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>,
    > {
        self.inner.get_change_cursor(account, scope)
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::LaneRead<bifrost_types::BackfillCheckpoint>, Error>,
                > + Send
                + 'a,
        >,
    > {
        self.inner.read_backfill_lane(account, scope)
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.put_ledger(account, fence, ledger)
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<crate::cursor::DebtLedger, Error>> + Send + 'a>,
    > {
        self.inner.get_ledger(account)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        scope: &'a CursorScope,
        lane: crate::PurgeLane,
        expect: crate::RetireExpect,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Error>> + Send + 'a>> {
        match lane {
            crate::PurgeLane::Change => self.inner.retire_lane(account, fence, scope, lane, expect),
            crate::PurgeLane::Backfill => {
                Box::pin(async { Err(Error::CheckpointStore("delete refused".into())) })
            }
        }
    }
}

/// An in-memory store whose first `remaining` checkpoint writes FAIL.
///
/// The transient store error the ack path is built around: the consumer is told,
/// and retries with the same publication id.
struct FailingOnceStore {
    inner: crate::cursor::InMemoryCheckpointStore,
    remaining: Arc<std::sync::atomic::AtomicUsize>,
}

impl CheckpointStore for FailingOnceStore {
    crate::delegate_store_bookkeeping!(inner);

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.clear_account_checkpoints(account, fence, ledger)
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        transition: crate::cursor::store::CheckpointTransition,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        if self
            .remaining
            .try_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |left| left.checked_sub(1),
            )
            .is_ok()
        {
            return Box::pin(async {
                Err(Error::CheckpointStore("transient store failure".into()))
            });
        }
        self.inner.apply_transition(account, fence, transition)
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>,
    > {
        self.inner.get_change_cursor(account, scope)
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::LaneRead<bifrost_types::BackfillCheckpoint>, Error>,
                > + Send
                + 'a,
        >,
    > {
        self.inner.read_backfill_lane(account, scope)
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.put_ledger(account, fence, ledger)
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<crate::cursor::DebtLedger, Error>> + Send + 'a>,
    > {
        self.inner.get_ledger(account)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        scope: &'a CursorScope,
        lane: crate::PurgeLane,
        expect: crate::RetireExpect,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Error>> + Send + 'a>> {
        self.inner.retire_lane(account, fence, scope, lane, expect)
    }
}

struct GatedDeleteStore {
    gate_backfill: std::sync::atomic::AtomicBool,
    gate_ledger: std::sync::atomic::AtomicBool,
    fail_delete: std::sync::atomic::AtomicBool,
    fail_ledger: std::sync::atomic::AtomicBool,
    /// The gated account clear is refused once released, deleting nothing.
    fail_clear: std::sync::atomic::AtomicBool,
    inner: Arc<crate::cursor::InMemoryCheckpointStore>,
    entered: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

impl GatedDeleteStore {
    fn new(inner: Arc<crate::cursor::InMemoryCheckpointStore>) -> Self {
        Self {
            gate_backfill: std::sync::atomic::AtomicBool::new(false),
            gate_ledger: std::sync::atomic::AtomicBool::new(false),
            fail_delete: std::sync::atomic::AtomicBool::new(false),
            fail_ledger: std::sync::atomic::AtomicBool::new(false),
            fail_clear: std::sync::atomic::AtomicBool::new(false),
            inner,
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

impl CheckpointStore for GatedDeleteStore {
    crate::delegate_store_bookkeeping!(inner);

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            self.entered.add_permits(1);
            self.release.acquire().await.expect("gate").forget();
            if self.fail_clear.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::CheckpointStore("clear refused".into()));
            }
            self.inner
                .clear_account_checkpoints(account, fence, ledger)
                .await
        })
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        transition: crate::cursor::store::CheckpointTransition,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        self.inner.apply_transition(account, fence, transition)
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>,
    > {
        self.inner.get_change_cursor(account, scope)
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        scope: &'a CursorScope,
    ) -> std::pin::Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<crate::LaneRead<bifrost_types::BackfillCheckpoint>, Error>,
                > + Send
                + 'a,
        >,
    > {
        self.inner.read_backfill_lane(account, scope)
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        ledger: crate::cursor::DebtLedger,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + 'a>> {
        if self.fail_ledger.load(std::sync::atomic::Ordering::SeqCst) {
            return Box::pin(async { Err(Error::CheckpointStore("ledger refused".into())) });
        }
        Box::pin(async move {
            if self.gate_ledger.load(std::sync::atomic::Ordering::SeqCst) {
                self.entered.add_permits(1);
                self.release.acquire().await.expect("ledger gate").forget();
            }
            self.inner.put_ledger(account, fence, ledger).await
        })
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<crate::cursor::DebtLedger, Error>> + Send + 'a>,
    > {
        self.inner.get_ledger(account)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a bifrost_types::AccountId,
        fence: crate::cursor::AttachmentFence,
        scope: &'a CursorScope,
        lane: crate::PurgeLane,
        expect: crate::RetireExpect,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<bool, Error>> + Send + 'a>> {
        match lane {
            crate::PurgeLane::Change => Box::pin(async move {
                if self.fail_delete.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(Error::CheckpointStore("cursor delete refused".into()));
                }
                self.entered.add_permits(1);
                let permit = self.release.acquire().await.expect("gate open");
                permit.forget();
                self.inner
                    .retire_lane(account, fence, scope, lane, expect)
                    .await
            }),
            crate::PurgeLane::Backfill => Box::pin(async move {
                if self.gate_backfill.load(std::sync::atomic::Ordering::SeqCst) {
                    self.entered.add_permits(1);
                    self.release.acquire().await.expect("delete gate").forget();
                }
                self.inner
                    .retire_lane(account, fence, scope, lane, expect)
                    .await
            }),
        }
    }
}

fn email_scope() -> CursorScope {
    CursorScope::Type(ObjectType::Email)
}

fn change_cursor(bytes: &[u8]) -> ChangeCursor {
    ChangeCursor {
        scope: email_scope(),
        server_state: bifrost_types::OpaqueChangeState {
            protocol: bifrost_types::ProtocolKind::Imap,
            envelope_version: bifrost_types::PayloadVersion::new(crate::cursor::ENGINE_VERSION),
            bytes: bytes.to_vec(),
        },
        advanced_through: None,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    }
}

fn degraded_claim(key: &str) -> crate::cursor::CoverageClaim {
    crate::cursor::CoverageClaim::new(
        bifrost_types::InventoryCoverageReport::degraded(
            bifrost_types::CoverageDomain::full(email_scope()),
            vec![unrepresentable(key)],
        ),
        crate::cursor::WalkGeneration::for_test(1),
    )
}

fn unrepresentable(key: &str) -> bifrost_types::InventoryObligation {
    let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
        bifrost_types::RequestCause::Malformed {
            detail: bifrost_types::DiagnosticText::support_only("unrepresentable"),
        },
    ))
    .try_build()
    .expect("valid account error classification");
    bifrost_types::InventoryObligation::Object {
        key: bifrost_types::ObligationKey(key.as_bytes().to_vec()),
        id: bifrost_types::ObjectId(key.into()),
        error,
        repair: Vec::new(),
    }
}

fn backfill_checkpoint(partition: bifrost_types::Partition) -> bifrost_types::Checkpoint {
    backfill_checkpoint_at(partition, 1)
}

/// `items_done` matters: `get_backfill` returns the row with the greatest
/// count, and production sets the completion marker one past the total
/// precisely so it wins that query. A test that gave the sentinel the same
/// count as a page row could see the page row come back and pass without
/// ever checking whether the sentinel was written.
fn backfill_checkpoint_at(
    partition: bifrost_types::Partition,
    items_done: u64,
) -> bifrost_types::Checkpoint {
    bifrost_types::Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
        scope: email_scope(),
        partition,
        progress_marker: None,
        progress: bifrost_types::BackfillProgress {
            items_done,
            items_estimated: None,
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    })
}

async fn ack(
    tx: &mpsc::Sender<WriterRequest>,
    checkpoint: bifrost_types::Checkpoint,
    publication: crate::cursor::AckToken,
) -> Result<crate::AckOutcome, Error> {
    use crate::engine::writer::AckRequest;
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::Ack(AckRequest {
        scope: email_scope(),
        checkpoint,
        publication,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer alive");
    wait.await.expect("writer answered")
}

/// Register a checkpoint publication the way a producer does, so the
/// acknowledgement resolves in the same lane the writer looks it up in.
fn register(
    coverage: &crate::cursor::PendingCoverage,
    checkpoint: &bifrost_types::Checkpoint,
    claim: crate::cursor::CoverageClaim,
) -> crate::cursor::AckToken {
    coverage.register(checkpoint.clone(), claim)
}

#[tokio::test]
async fn an_unversioned_position_ack_is_withheld_but_persists_debt() {
    let (account, store, coverage, tx, task, control) = writer_harness_observed();
    let scope = email_scope();
    let checkpoint = bifrost_types::Checkpoint::Change(change_cursor(b"unversioned"));
    let publication = register(&coverage, &checkpoint, degraded_claim("unversioned-gap"));

    assert_eq!(
        ack(&tx, checkpoint, publication).await.expect("ack"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::Unvouchable)
    );
    let ledger = store.get_ledger(&account).await.expect("ledger read");
    assert!(
        ledger
            .entry(&bifrost_types::ObligationKey(b"unversioned-gap".to_vec()))
            .is_some_and(crate::cursor::LedgerEntry::is_open)
    );
    assert!(
        store
            .get_change_cursor(&account, &scope)
            .await
            .expect("read")
            .is_none()
    );
    assert!(control.durable_snapshot().checkpoints().is_empty());
    assert_eq!(coverage.pending_checkpoints(), 0);

    drop(tx);
    task.await.expect("writer exits");
}

/// An acknowledged DEGRADED backfill page must leave its obligations in the
/// durable ledger.
///
/// This is the defect that started the whole redesign. `BackfillRunner`
/// read `batch.coverage` only to clear a local `complete` flag and never
/// registered it anywhere, while the writer built its durable record from a
/// scope-keyed map that defaulted to "complete" for any scope nothing had
/// reported on. So an acknowledged degraded page persisted a record
/// certifying full coverage over objects nothing had recorded - a durable
/// lie, and precisely the invariant the coverage machinery exists to
/// enforce.
#[tokio::test]
async fn an_acknowledged_degraded_page_persists_its_debt() {
    let (account, store, coverage, tx, writer) = writer_harness();

    let generation = store
        .read_backfill_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let checkpoint = backfill_checkpoint(bifrost_types::Partition(b"page-0".to_vec()));
    let publication = register(
        &coverage,
        &checkpoint,
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(email_scope()),
                vec![unrepresentable("broken")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
        )
        .with_test_generation(generation),
    );
    assert_eq!(
        ack(&tx, checkpoint, publication)
            .await
            .expect("ack persisted"),
        crate::AckOutcome::Durable,
    );

    let ledger = store.get_ledger(&account).await.expect("ledger read");
    assert_eq!(
        ledger.open_debt().count(),
        1,
        "the page's obligation must survive in the durable ledger"
    );
    assert!(
        !ledger.completion_permitted(&email_scope()),
        "a scope with open debt must not be eligible for a completion sentinel"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// An aborted reattach puts back every rebaseline demand it staged, newest
/// first: a staged establishment's demand followed by a selection reset of
/// the same scope unwinds to no demand at all, and a reset that replaced a
/// live demand restores that demand's own id. A committed attempt's demands
/// stand.
#[tokio::test]
async fn an_aborted_reattach_rolls_back_its_staged_demands() {
    let store: Arc<DynCheckpointStore> = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let (account, coverage, tx, writer) = writer_harness_over(Arc::clone(&store));
    let handle = WriterHandle::new(tx.clone());
    let fence = || coverage.scope_fence(&email_scope());
    let demand_of = |ledger: &crate::DebtLedger| {
        ledger
            .rebaseline_demands()
            .iter()
            .find(|demand| demand.target == crate::RebaselineTarget::Scope(email_scope()))
            .map(|demand| demand.id)
    };
    let abort = |attempt| {
        let tx = tx.clone();
        async move {
            let (done, wait) = oneshot::channel();
            tx.send(WriterRequest::ReattachAbort { attempt, done })
                .await
                .expect("writer alive");
            wait.await.expect("abort answered");
        }
    };

    let staging = crate::engine::ReattachAttempt::for_test(901);
    handle
        .ensure_rebaseline_demand(
            email_scope(),
            fence(),
            crate::RebaselineReason::MissingCheckpoint,
            Some(staging),
        )
        .await
        .expect("staged establishment demand");
    handle
        .prepare_selection_resets(staging, vec![(email_scope(), fence())])
        .await
        .expect("staged selection reset");
    abort(staging).await;
    let ledger = store.get_ledger(&account).await.expect("ledger");
    assert_eq!(demand_of(&ledger), None, "both staged writes are undone");

    handle
        .ensure_rebaseline_demand(
            email_scope(),
            fence(),
            crate::RebaselineReason::MissingCheckpoint,
            None,
        )
        .await
        .expect("live demand");
    let live = demand_of(&store.get_ledger(&account).await.expect("ledger")).expect("live");
    let replacing = crate::engine::ReattachAttempt::for_test(902);
    handle
        .prepare_selection_resets(replacing, vec![(email_scope(), fence())])
        .await
        .expect("staged selection reset");
    abort(replacing).await;
    let ledger = store.get_ledger(&account).await.expect("ledger");
    assert_eq!(
        demand_of(&ledger),
        Some(live),
        "the replaced demand returns"
    );

    // A dropped attempt's abort can be served after a later attempt staged
    // over its demand: the later attempt inherits the original prior, so
    // the last abort still restores the live demand.
    let (dropped, later) = (
        crate::engine::ReattachAttempt::for_test(904),
        crate::engine::ReattachAttempt::for_test(905),
    );
    for attempt in [dropped, later] {
        handle
            .prepare_selection_resets(attempt, vec![(email_scope(), fence())])
            .await
            .expect("staged selection reset");
    }
    abort(dropped).await;
    abort(later).await;
    let ledger = store.get_ledger(&account).await.expect("ledger");
    assert_eq!(
        demand_of(&ledger),
        Some(live),
        "the original demand returns"
    );

    let committed = crate::engine::ReattachAttempt::for_test(903);
    handle
        .prepare_selection_resets(committed, vec![(email_scope(), fence())])
        .await
        .expect("staged selection reset");
    tx.send(WriterRequest::ReattachCommit {
        attempt: committed,
        admitted: std::collections::HashSet::new(),
    })
    .await
    .expect("writer alive");
    abort(committed).await;
    let ledger = store.get_ledger(&account).await.expect("ledger");
    let kept = demand_of(&ledger).expect("a committed reset stands");
    assert_ne!(kept, live);

    drop(handle);
    drop(tx);
    writer.await.expect("writer exits");
}

/// Exercise a process boundary by handing the next writer a codec round trip
/// of the detached ledger, with no abort or commit from the first writer.
#[tokio::test]
async fn staged_rebaseline_recovery_restores_priors_from_the_durable_ledger() {
    let (account, store, coverage, tx, task) = writer_harness();
    let writer = WriterHandle::new(tx);
    let email = email_scope();
    let contacts = CursorScope::Type(ObjectType::Contact);
    let calendar = CursorScope::Type(ObjectType::CalendarEvent);
    let mut prior = crate::DebtLedger::new();
    prior.rebaseline_after_account_clear(crate::RebaselineReason::SchemaReset);
    let namespace = bifrost_types::NamespaceId {
        family: bifrost_types::NamespaceFamily("primary".into()),
        key: "me".into(),
    };
    prior.activate_topology_evidence(&bifrost_types::TopologyEvidence {
        namespaces: vec![bifrost_types::RebaselineNamespace {
            namespace,
            discovered: vec![email.clone(), contacts.clone()],
            disposition: bifrost_types::NamespaceDisposition::Complete,
        }],
        authoritative_families: Vec::new(),
        families_complete: false,
    });
    let contacts_demand = prior
        .rebaseline_demands()
        .iter()
        .find(|demand| demand.target == crate::RebaselineTarget::Scope(contacts.clone()))
        .unwrap()
        .id;
    assert!(prior.settle_scope_rebaseline(contacts_demand));
    store
        .put_ledger(
            &account,
            crate::cursor::AttachmentFence::new(0),
            prior.clone(),
        )
        .await
        .unwrap();

    let attempt = crate::engine::ReattachAttempt::for_test(990);
    writer
        .ensure_rebaseline_demand(
            calendar.clone(),
            coverage.scope_fence(&calendar),
            crate::RebaselineReason::MissingCheckpoint,
            Some(attempt),
        )
        .await
        .unwrap();
    writer
        .prepare_selection_resets(
            attempt,
            vec![
                (email.clone(), coverage.scope_fence(&email)),
                (contacts.clone(), coverage.scope_fence(&contacts)),
                (calendar.clone(), coverage.scope_fence(&calendar)),
            ],
        )
        .await
        .unwrap();
    drop(writer);
    task.await.unwrap();

    let detached = store.get_ledger(&account).await.unwrap();
    assert_ne!(detached.rebaseline_demands(), prior.rebaseline_demands());
    let restored = crate::cursor::decode_ledger(&crate::cursor::encode_ledger(&detached)).unwrap();
    let store = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    store
        .put_ledger(&account, crate::cursor::AttachmentFence::new(0), restored)
        .await
        .unwrap();
    let (_, _, _, tx, task, _) = writer_harness_with_store(Arc::clone(&store));
    let writer = WriterHandle::new(tx);
    writer.get_ledger().await.unwrap();
    let recovered = store.get_ledger(&account).await.unwrap();
    assert_eq!(recovered.rebaseline_demands(), prior.rebaseline_demands());
    assert_eq!(recovered.rebaseline_repaired(), prior.rebaseline_repaired());
    assert!(recovered.staged_rebaselines.is_empty());
    drop(writer);
    task.await.unwrap();
}

#[tokio::test]
async fn staged_rebaseline_old_selection_ack_does_not_confirm_the_reset() {
    let (account, store, coverage, tx, task) = writer_harness();
    let writer = WriterHandle::new(tx.clone());
    let scope = email_scope();
    let attempt = crate::engine::ReattachAttempt::for_test(991);
    writer
        .prepare_selection_resets(attempt, vec![(scope.clone(), coverage.scope_fence(&scope))])
        .await
        .unwrap();
    let generation = store
        .read_change_lane(&account, &scope)
        .await
        .unwrap()
        .generation;
    let checkpoint = bifrost_types::Checkpoint::Change(change_cursor(b"old selection"));
    let receipt = register(
        &coverage,
        &checkpoint,
        degraded_claim("old").with_test_generation(generation),
    );
    assert_eq!(
        ack(&tx, checkpoint, receipt).await.unwrap(),
        crate::AckOutcome::Durable
    );
    assert!(writer.reattach_abort(attempt).await);
    let ledger = store.get_ledger(&account).await.unwrap();
    assert!(
        ledger.rebaseline_demands().is_empty(),
        "the old row never confirmed the reset"
    );
    assert!(ledger.staged_rebaselines.is_empty());
    drop(writer);
    drop(tx);
    task.await.unwrap();
}

#[tokio::test]
async fn staged_rebaseline_replacement_change_rows_confirm_without_commit() {
    for use_ack in [false, true] {
        let (account, store, coverage, tx, task) = writer_harness();
        let writer = WriterHandle::new(tx.clone());
        let scope = email_scope();
        let attempt = crate::engine::ReattachAttempt::for_test(992);
        writer
            .prepare_selection_resets(attempt, vec![(scope.clone(), coverage.scope_fence(&scope))])
            .await
            .unwrap();
        let cut = coverage
            .fence_staged_rebaseline_cutover(attempt.durable_id(), &scope, false)
            .expect("durable staging registers the cutover scope");
        let generation = store
            .read_change_lane(&account, &scope)
            .await
            .unwrap()
            .generation;
        let cursor = change_cursor(b"replacement");
        if use_ack {
            let checkpoint = bifrost_types::Checkpoint::Change(cursor);
            let receipt = register(
                &coverage,
                &checkpoint,
                degraded_claim("replacement").with_test_generation(generation),
            );
            assert_eq!(
                ack(&tx, checkpoint, receipt).await.unwrap(),
                crate::AckOutcome::Durable
            );
        } else {
            let stamp = crate::engine::writer::EstablishedStamp {
                fence: cut,
                epoch: crate::cursor::LifecycleEpoch::initial(),
            };
            writer
                .persist_established_at(cursor, Some(stamp), generation)
                .await
                .unwrap();
        }
        let durable = store.get_ledger(&account).await.unwrap();
        assert_eq!(durable.rebaseline_demands().len(), 1);
        assert!(
            durable.staged_rebaselines.is_empty(),
            "replacement row confirms (ack: {use_ack})"
        );
        drop(writer);
        drop(tx);
        task.await.unwrap();
    }
}

/// A cut attempt whose confirming write never landed still owns the
/// installed view's demand: a later attempt staging the same scope must not
/// inherit its undo, or that attempt's abort restores the pre-cutover prior
/// and the replacement's demand is gone.
#[tokio::test]
async fn staged_rebaseline_a_later_abort_keeps_a_cut_attempts_demand() {
    let (account, store, coverage, tx, task) = writer_harness();
    let writer = WriterHandle::new(tx);
    let scope = email_scope();
    let first = crate::engine::ReattachAttempt::for_test(994);
    writer
        .prepare_selection_resets(first, vec![(scope.clone(), coverage.scope_fence(&scope))])
        .await
        .unwrap();
    // The cutover committed; its commit write is never served.
    coverage.mark_rebaseline_cut(first.durable_id());
    let cut = store
        .get_ledger(&account)
        .await
        .unwrap()
        .rebaseline_demands()[0]
        .clone();
    let second = crate::engine::ReattachAttempt::for_test(995);
    writer
        .prepare_selection_resets(second, vec![(scope.clone(), coverage.scope_fence(&scope))])
        .await
        .unwrap();
    assert!(writer.reattach_abort(second).await);
    let durable = store.get_ledger(&account).await.unwrap();
    assert_eq!(durable.rebaseline_demands().len(), 1);
    assert_eq!(
        durable.rebaseline_demands()[0].id,
        cut.id,
        "the cut demand stands"
    );
    assert!(durable.staged_rebaselines.is_empty());
    drop(writer);
    task.await.unwrap();
}

#[tokio::test]
async fn staged_rebaseline_commit_without_a_provisional_row_confirms_durably() {
    let (account, store, coverage, tx, task) = writer_harness();
    let writer = WriterHandle::new(tx);
    let scope = email_scope();
    let attempt = crate::engine::ReattachAttempt::for_test(993);
    writer
        .prepare_selection_resets(attempt, vec![(scope.clone(), coverage.scope_fence(&scope))])
        .await
        .unwrap();
    writer
        .reattach_commit(attempt, Default::default())
        .await
        .unwrap();
    drop(writer);
    task.await.unwrap();
    let durable = store.get_ledger(&account).await.unwrap();
    assert_eq!(durable.rebaseline_demands().len(), 1);
    assert!(
        durable.staged_rebaselines.is_empty(),
        "commit made its own ledger write"
    );
}

/// Routine cursor invalidation must NOT drop backfill state.
///
/// `delete_backfill` drops the completion marker, and that marker is the
/// only thing that stops the next attach from re-walking and re-hydrating
/// the scope's whole history. `RestartScope` fires on every ordinary cursor
/// invalidation, so deleting it there turns each one into a full historical
/// inventory pass for no schema reason.
#[tokio::test]
async fn a_restart_reset_preserves_completed_backfill() {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let store: Arc<DynCheckpointStore> = Arc::clone(&inner) as Arc<DynCheckpointStore>;
    let (account, coverage, tx, writer) = writer_harness_over(store);

    let bifrost_types::Checkpoint::Backfill(marker) =
        backfill_checkpoint_at(bifrost_types::Partition(b"done".to_vec()), 99)
    else {
        panic!("backfill checkpoint");
    };
    let fence = inner
        .claim_attachment(&account)
        .await
        .expect("claim seed ownership");
    inner
        .put_backfill(&account, fence, marker)
        .await
        .expect("backfill row seeded");
    inner
        .put_change_cursor(&account, fence, change_cursor(b"live"))
        .await
        .expect("cursor seeded");

    WriterHandle::new(tx.clone())
        .reset_scope_for_restart(email_scope())
        .await
        .expect("restart reset");

    assert!(
        inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("cursor read")
            .is_none(),
        "a restart must drop the change cursor so the next establish re-runs"
    );
    assert!(
        inner
            .get_backfill(&account, &email_scope())
            .await
            .expect("backfill read")
            .is_some(),
        "a restart must PRESERVE backfill completion; only deletion and schema recovery drop it"
    );

    let durable_demand = async {
        let ledger = inner.get_ledger(&account).await.expect("read ledger");
        let [demand] = ledger.rebaseline_demands() else {
            panic!("expected a durable scope demand");
        };
        assert_eq!(demand.target, crate::RebaselineTarget::Scope(email_scope()));
        assert_eq!(demand.reason, crate::RebaselineReason::RestartScope);
        demand.id
    };
    let first = durable_demand.await;
    let handle = WriterHandle::new(tx.clone());
    handle
        .ensure_rebaseline_demand(
            email_scope(),
            coverage.scope_fence(&email_scope()),
            crate::RebaselineReason::MissingCheckpoint,
            None,
        )
        .await
        .expect("reuse reset demand during establishment");
    let current = handle.get_ledger().await.expect("read reused demand");
    assert_eq!(current.rebaseline_demands()[0].id, first);
    handle
        .reset_scope_for_restart(email_scope())
        .await
        .expect("second restart");
    let durable = inner
        .get_ledger(&account)
        .await
        .expect("read after restart");
    assert_ne!(durable.rebaseline_demands()[0].id, first);
    drop(handle);

    drop(tx);
    writer.await.expect("writer exits");
}

/// The other half of the same contract: schema recovery really does delete
/// backfill, because the re-walk is what re-mints ids under the new
/// encoding and the completion marker would make the next attach skip it.
///
/// Account-wide: the contact scope is never registered by anything in the
/// harness, and its marker must go too. The ledger, seeded BEFORE the harness
/// loads it, must survive alongside the new demand - old target ids, unresolved proof,
/// operator decisions and attempt history alike: a reset proves no coverage.
///
/// Ablations: clear only the email scope's backfill in the writer arm (the
/// contact rows survive); pass `DebtLedger::default()` to the clear (the
/// ledger bytes differ).
#[tokio::test]
async fn an_account_schema_reset_deletes_every_scope_and_its_completion_markers() {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let account = bifrost_types::AccountId("acct".into());
    let mut ledger = crate::cursor::DebtLedger::default();
    for key in ["old-retrying", "old-waived", "old-blocked"] {
        let claim = degraded_claim(key);
        ledger.ingest_debt_only(
            &claim.reports[0],
            crate::cursor::WalkGeneration::for_test(1),
            1,
        );
    }
    ledger.record_attempt(&bifrost_types::ObligationKey(b"old-retrying".to_vec()), 3);
    ledger.waive(
        &bifrost_types::ObligationKey(b"old-waived".to_vec()),
        "operator".into(),
        2,
    );
    ledger.block(&bifrost_types::ObligationKey(b"old-blocked".to_vec()));
    let mut expected = ledger.clone();
    let fence = inner
        .claim_attachment(&account)
        .await
        .expect("claim seed ownership");
    inner
        .put_ledger(&account, fence, ledger)
        .await
        .expect("seed ledger");
    let scopes = [
        email_scope(),
        CursorScope::Type(bifrost_types::ObjectType::Contact),
    ];
    for scope in &scopes {
        let mut cursor = change_cursor(b"old");
        cursor.scope = scope.clone();
        inner
            .put_change_cursor(&account, fence, cursor)
            .await
            .expect("seed cursor");
        let bifrost_types::Checkpoint::Backfill(mut marker) =
            backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99)
        else {
            panic!("marker")
        };
        marker.scope = scope.clone();
        inner
            .put_backfill(&account, fence, marker)
            .await
            .expect("seed marker");
    }
    let (_, _, tx, writer) = writer_harness_over(Arc::clone(&inner) as Arc<DynCheckpointStore>);
    WriterHandle::new(tx.clone())
        .reset_account_for_schema_recovery()
        .await
        .expect("reset");
    for scope in &scopes {
        assert!(
            inner
                .get_change_cursor(&account, scope)
                .await
                .expect("read")
                .is_none()
        );
        assert!(
            inner
                .get_backfill(&account, scope)
                .await
                .expect("read")
                .is_none()
        );
    }
    let durable = inner.get_ledger(&account).await.expect("ledger");
    let [demand] = durable.rebaseline_demands() else {
        panic!("expected one account demand");
    };
    assert_eq!(demand.target, crate::RebaselineTarget::Account);
    assert_eq!(demand.reason, crate::RebaselineReason::SchemaReset);
    expected.put_rebaseline_demand(demand.clone());
    assert_eq!(
        crate::encode_ledger(&durable),
        crate::encode_ledger(&expected)
    );
    drop(tx);
    writer.await.expect("writer");
}

/// A scope that is still running while its reset is in flight registers a
/// further degraded publication. That publication's coverage debt must
/// survive the reset.
///
/// The publication is registered INSIDE the writer's `delete_change_cursor`
/// await, which is the whole point: a reset that snapshots debt first and
/// retires publications after its store calls sees an empty snapshot for
/// this one, retires it anyway, and drops its obligations on the floor.
#[tokio::test]
async fn debt_published_during_a_scope_reset_survives_it() {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let gate = Arc::new(GatedDeleteStore::new(Arc::clone(&inner)));
    let store: Arc<DynCheckpointStore> = Arc::clone(&gate) as Arc<DynCheckpointStore>;
    let (account, coverage, tx, writer) = writer_harness_over(store);

    // Registered before the reset: the easy half.
    let before = bifrost_types::Checkpoint::Change(change_cursor(b"before"));
    let _early = coverage.register(before, degraded_claim("before-reset"));

    let handle = WriterHandle::new(tx.clone());
    let reset = tokio::spawn(async move { handle.reset_scope_for_restart(email_scope()).await });

    // Wait until the writer is genuinely parked mid-reset.
    gate.entered
        .acquire()
        .await
        .expect("writer reached the delete")
        .forget();
    let during = bifrost_types::Checkpoint::Change(change_cursor(b"during"));
    let late = coverage.register(during.clone(), degraded_claim("during-reset"));
    gate.release.add_permits(1);

    reset.await.expect("reset task").expect("reset");

    let ledger = inner.get_ledger(&account).await.expect("ledger read");
    assert_eq!(
        ledger.open_debt().count(),
        2,
        "debt registered during the reset's awaits must reach the durable ledger"
    );

    // And the same publication must not be able to re-create the cursor
    // row the reset just deleted.
    assert!(
        matches!(
            coverage.claim_checkpoint(late, &during),
            crate::cursor::ClaimLookup::Unknown
        ),
        "a publication issued against rows the reset deleted must be fenced"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// Two partitions of one scope are in flight together. Acknowledging the
/// first must persist the FIRST one's report.
///
/// A scope-keyed pending map fails this outright: the second partition's
/// report overwrites the first's, and the first acknowledgement then
/// persists coverage belonging to a partition it knows nothing about.
#[tokio::test]
async fn each_partition_acknowledges_its_own_coverage() {
    let (account, store, coverage, tx, writer) = writer_harness();

    let generation = store
        .read_backfill_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let page_a = backfill_checkpoint(bifrost_types::Partition(b"page-a".to_vec()));
    let page_b = backfill_checkpoint(bifrost_types::Partition(b"page-b".to_vec()));
    let first = register(
        &coverage,
        &page_a,
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(email_scope()),
                vec![unrepresentable("from-partition-a")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
        )
        .with_test_generation(generation),
    );
    // Partition B publishes AFTER A, and reports a clean walk.
    let _second = register(
        &coverage,
        &page_b,
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::complete(bifrost_types::CoverageDomain::full(
                email_scope(),
            )),
            crate::cursor::WalkGeneration::for_test(1),
        )
        .with_test_generation(generation),
    );

    assert_eq!(
        ack(&tx, page_a, first).await.expect("ack persisted"),
        crate::AckOutcome::Durable,
    );

    let ledger = store.get_ledger(&account).await.expect("ledger read");
    assert_eq!(
        ledger.open_debt().count(),
        1,
        "partition A's debt must not be replaced by partition B's clean report"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// The completion sentinel is evaluated against the ledger AT WRITE TIME.
///
/// The runner decides `complete` while walking, but debt from a sibling
/// partition can be acknowledged after that decision and before the
/// sentinel reaches the writer. A writer that trusted the precomputed flag
/// would persist a marker that makes the next attach skip a scope with open
/// obligations, converting a declared gap into a permanent one.
#[tokio::test]
async fn the_completion_sentinel_is_withheld_over_open_debt() {
    let (account, store, coverage, tx, writer) = writer_harness();

    let generation = store
        .read_backfill_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let page = backfill_checkpoint(bifrost_types::Partition(b"page-0".to_vec()));
    let debt = register(
        &coverage,
        &page,
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(email_scope()),
                vec![unrepresentable("broken")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
        )
        .with_test_generation(generation),
    );
    assert_eq!(
        ack(&tx, page, debt).await.expect("ack persisted"),
        crate::AckOutcome::Durable,
    );

    let completion =
        backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);
    let sentinel = publish_a_marker(
        &coverage,
        &completion,
        coverage.undelivered_watermark(&email_scope()),
    );
    assert_eq!(
        ack(&tx, completion, sentinel).await.expect("ack honoured"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::OpenDebt),
    );

    assert!(
        store
            .get_backfill(&account, &email_scope())
            .await
            .expect("store read")
            .is_none_or(
                |checkpoint| !crate::backfill::partitioner::is_completion_partition(
                    &checkpoint.partition
                )
            ),
        "no completion marker may be durable while the scope owes obligations"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// Both recovery backoffs (`re_establish_scope_with_backoff` and
/// `restart_account`) wait through this, and a detach must cut the wait
/// short rather than have it wait out: the un-selected sleep it replaced
/// guaranteed that a detach during recovery reached `detach_timeout` and
/// aborted the worker instead of draining it.
#[tokio::test(start_paused = true)]
async fn a_recovery_backoff_is_cut_short_by_shutdown() {
    use std::time::Duration;
    use tokio_util::sync::CancellationToken;

    let shutdown = CancellationToken::new();
    shutdown.cancel();
    let started = tokio::time::Instant::now();
    let completed =
        super::recovery::pacing::sleep_unless_shutdown(Duration::from_secs(300), &shutdown).await;
    assert!(
        !completed,
        "a cancelled backoff must report that it was cut"
    );
    assert!(
        started.elapsed() < Duration::from_secs(300),
        "the backoff must not be waited out during teardown"
    );

    let live = CancellationToken::new();
    assert!(
        super::recovery::pacing::sleep_unless_shutdown(Duration::from_millis(1), &live).await,
        "an uncancelled backoff still runs to completion"
    );
}

/// A withheld sentinel must not be announced as a durable boundary.
///
/// The store never accepted the marker, so reporting it through
/// `pause` / `checkpoint_now` would tell the consumer a backfill-complete
/// boundary is durable while the next attach re-walks the scope. The
/// module's own rule is that nothing durable is invented, so the withheld
/// path retires the publication (releasing boundary waiters) exactly as a
/// failed store write does, instead of recording it.
#[tokio::test]
async fn a_withheld_completion_sentinel_is_not_announced_durable() {
    let (account, store, coverage, tx, writer, control) = writer_harness_observed();

    let generation = store
        .read_backfill_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let page = backfill_checkpoint(bifrost_types::Partition(b"page-0".to_vec()));
    let debt = register(
        &coverage,
        &page,
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(email_scope()),
                vec![unrepresentable("broken")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
        )
        .with_test_generation(generation),
    );
    assert_eq!(
        ack(&tx, page.clone(), debt).await.expect("ack lands"),
        crate::AckOutcome::Durable,
    );

    let completion =
        backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);
    let sentinel = register(
        &coverage,
        &completion,
        crate::cursor::CoverageClaim {
            lane_generation: Some(generation),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(1),
        },
    );
    assert_eq!(
        ack(&tx, completion.clone(), sentinel)
            .await
            .expect("the acknowledgement itself still succeeds"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::Unvouchable),
    );

    let announced = control.durable_snapshot();
    assert!(
        !announced.checkpoints().contains(&completion),
        "a sentinel the store never accepted must not appear in the durable snapshot"
    );
    assert_eq!(
        coverage.pending_checkpoints(),
        0,
        "the withheld publication must still be retired so boundary waiters are released"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// A waiver accepts declared loss and releases the withheld sentinel without
/// claiming proof. A covering proof or an explicit `SyncEngine::release_barrier`
/// can also unblock the scope.
#[tokio::test]
async fn a_waiver_releases_the_sentinel_without_claiming_proof() {
    let (account, store, coverage, tx, writer) = writer_harness();

    let generation = store
        .read_backfill_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let page = backfill_checkpoint(bifrost_types::Partition(b"page-0".to_vec()));
    let debt = register(
        &coverage,
        &page,
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(email_scope()),
                vec![unrepresentable("broken")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
        )
        .with_test_generation(generation),
    );
    assert_eq!(
        ack(&tx, page, debt).await.expect("ack persisted"),
        crate::AckOutcome::Durable,
    );

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::OperatorDecision {
        key: bifrost_types::ObligationKey(b"broken".to_vec()),
        decision: crate::engine::writer::OperatorDecision::Waive {
            by: "operator".into(),
            at_unix_seconds: 1_700_000_000,
        },
        done,
    })
    .await
    .expect("writer alive");
    assert!(
        wait.await.expect("writer answered").expect("waive"),
        "the obligation must be found and waived"
    );

    let ledger = store.get_ledger(&account).await.expect("ledger read");
    assert!(
        ledger.completion_permitted(&email_scope()),
        "a waived obligation must stop blocking completion"
    );
    let entry = ledger
        .entry(&bifrost_types::ObligationKey(b"broken".to_vec()))
        .expect("the entry survives for audit");
    assert!(
        entry.is_open(),
        "a waiver is accepted loss, never proof - the record must keep saying nothing was \
             ever covered here"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// An acknowledgement naming a publication the writer never issued must be
/// REFUSED, not silently treated as a clean walk. Defaulting an unknown
/// claim to complete coverage is the original lying-record bug in another
/// costume.
#[tokio::test]
async fn an_unknown_publication_is_refused_rather_than_assumed_complete() {
    let (_account, _store, _coverage, tx, writer) = writer_harness();

    let result = ack(
        &tx,
        backfill_checkpoint(bifrost_types::Partition(b"page-0".to_vec())),
        crate::cursor::PendingCoverage::new()
            .publish_without_report(crate::cursor::WalkGeneration::for_test(0)),
    )
    .await;
    assert!(
        matches!(
            result,
            Err(Error::AckRejected(crate::AckRejection::UnknownPublication))
        ),
        "an unrecognized publication must not be persisted as complete coverage"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

async fn seed_debt(
    tx: &mpsc::Sender<WriterRequest>,
    coverage: &crate::cursor::PendingCoverage,
    key: &str,
) {
    let generation = WriterHandle::new(tx.clone())
        .read_backfill_lane(email_scope())
        .await
        .expect("read authority")
        .generation;
    let page = backfill_checkpoint(bifrost_types::Partition(b"page-0".to_vec()));
    let publication = register(
        coverage,
        &page,
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(email_scope()),
                vec![unrepresentable(key)],
            ),
            crate::cursor::WalkGeneration::for_test(1),
        )
        .with_test_generation(generation),
    );
    assert_eq!(
        ack(tx, page, publication).await.expect("ack persisted"),
        crate::AckOutcome::Durable,
    );
}

/// The binding a repair pass planned now against `key` would carry: read from
/// the writer's own ledger, the only one whose revisions it honours.
async fn binding_of(
    tx: &mpsc::Sender<WriterRequest>,
    key: &bifrost_types::ObligationKey,
) -> crate::cursor::RepairBinding {
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::GetLedger { done })
        .await
        .expect("writer alive");
    wait.await
        .expect("writer answered")
        .expect("ledger read")
        .entry(key)
        .expect("entry")
        .observations()[0]
        .repair_binding()
}

async fn apply_repair(
    tx: &mpsc::Sender<WriterRequest>,
    resolutions: Vec<crate::repair::RepairResolution>,
    publication: Option<crate::repair::RepairPublication>,
) {
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ApplyRepair {
        resolutions,
        publication,
        done,
    })
    .await
    .expect("writer alive");
    wait.await
        .expect("writer answered")
        .expect("repair applied");
}

/// A recovered object discharges only once the consumer has acknowledged
/// the publication carrying its id.
///
/// Discharging on the account's success alone recreates the original silent
/// loss in a new place: the engine would forget the obligation while the
/// consumer never learned the object exists.
#[tokio::test]
async fn a_recovery_discharges_only_after_the_consumer_acknowledges() {
    let (account, store, coverage, tx, writer, control) = writer_harness_observed();
    seed_debt(&tx, &coverage, "broken").await;
    let key = bifrost_types::ObligationKey(b"broken".to_vec());

    // Published, but nothing acknowledged it.
    apply_repair(
        &tx,
        vec![crate::repair::RepairResolution::Recovered {
            key: key.clone(),
            attempt: bifrost_types::RepairAttemptId(1),
            binding: binding_of(&tx, &key).await,
        }],
        None,
    )
    .await;
    assert!(
        store
            .get_ledger(&account)
            .await
            .expect("ledger")
            .entry(&key)
            .expect("entry")
            .is_open(),
        "an unacknowledged recovery must leave the obligation owed"
    );

    // Now published to a numbered receiver, which the writer does in the
    // same turn that parks the proof.
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(16));
    let _sentinel = delivery.observe();
    let mut consumer = delivery.subscribe(control.clone());
    apply_repair(
        &tx,
        vec![crate::repair::RepairResolution::Recovered {
            key: key.clone(),
            attempt: bifrost_types::RepairAttemptId(2),
            binding: binding_of(&tx, &key).await,
        }],
        Some(crate::repair::RepairPublication {
            reservation: delivery.try_reserve().unwrap(),
            fence: None,
            boundary: None,
            scope: email_scope(),
            ids: vec![bifrost_types::ObjectId("broken".into())],
        }),
    )
    .await;
    let publication = consumer
        .try_recv()
        .expect("the recovered id was published")
        .ack_token()
        .expect("acknowledgeable")
        .clone();

    assert!(
        store
            .get_ledger(&account)
            .await
            .expect("ledger")
            .entry(&key)
            .expect("entry")
            .is_open(),
        "publishing alone must not discharge the recovery"
    );
    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::AcknowledgePublication {
        publication: publication.clone(),
        done,
    })
    .await
    .expect("writer alive");
    wait.await
        .expect("writer answered")
        .expect("publication acknowledged");

    let ledger = store.get_ledger(&account).await.expect("ledger");
    let entry = ledger.entry(&key).expect("entry");
    assert!(!entry.is_open(), "an acknowledged recovery discharges");
    assert!(matches!(
        entry.proof,
        crate::cursor::ProofStatus::Discharged {
            evidence: crate::cursor::DischargeEvidence::RepairedAndPublished { .. }
        }
    ));
    assert!(ledger.completion_permitted(&email_scope()));

    drop(tx);
    writer.await.expect("writer exits");
}

/// The writer's `AcknowledgePublication` request is the REPAIR lane. Handed a checkpoint publication's
/// id it must refuse, and - this is the part that bites - must leave that
/// publication's claim intact.
///
/// Consuming it would make the later, real `ack` resolve as
/// already persisted and return before writing anything, while the engine
/// went on to announce the checkpoint as a durable boundary. A cursor
/// position reported durable that no store ever accepted is the lying
/// record the whole publication ledger exists to prevent.
#[tokio::test]
async fn a_repair_acknowledgement_cannot_consume_a_checkpoint_publication() {
    let (account, store, coverage, tx, writer) = writer_harness();

    let generation = store
        .read_backfill_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let checkpoint = backfill_checkpoint(bifrost_types::Partition(b"page-0".to_vec()));
    let publication = register(
        &coverage,
        &checkpoint,
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(email_scope()),
                vec![unrepresentable("broken")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
        )
        .with_test_generation(generation),
    );

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::AcknowledgePublication {
        publication: publication.clone(),
        done,
    })
    .await
    .expect("writer alive");
    assert!(
        wait.await.expect("writer answered").is_err(),
        "a repair acknowledgement must not resolve a checkpoint publication"
    );

    assert_eq!(
        ack(&tx, checkpoint.clone(), publication)
            .await
            .expect("the real acknowledgement still persists"),
        crate::AckOutcome::Durable,
    );

    assert_eq!(
        store
            .get_backfill(&account, &email_scope())
            .await
            .expect("store read"),
        match checkpoint {
            bifrost_types::Checkpoint::Backfill(marker) => Some(marker),
            _ => unreachable!("built as a backfill checkpoint"),
        },
        "the checkpoint must actually reach the store"
    );
    assert_eq!(
        store
            .get_ledger(&account)
            .await
            .expect("ledger read")
            .open_debt()
            .count(),
        1,
        "and its coverage claim must still have been ingested"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// A definitively-irrelevant object discharges with NOTHING published.
/// Absence from an old inventory snapshot is not a deletion to apply
/// against current consumer state.
#[tokio::test]
async fn definitive_irrelevance_discharges_without_publishing() {
    let (account, store, coverage, tx, writer) = writer_harness();
    seed_debt(&tx, &coverage, "gone").await;
    let key = bifrost_types::ObligationKey(b"gone".to_vec());

    apply_repair(
        &tx,
        vec![crate::repair::RepairResolution::Irrelevant {
            key: key.clone(),
            detail: "absent under cursor bridge".into(),
            binding: binding_of(&tx, &key).await,
        }],
        None,
    )
    .await;

    let ledger = store.get_ledger(&account).await.expect("ledger");
    assert!(!ledger.entry(&key).expect("entry").is_open());
    assert!(ledger.completion_permitted(&email_scope()));

    drop(tx);
    writer.await.expect("writer exits");
}

/// A region proof that accounts for recovered entries holds only once those
/// entries reached a consumer. Applied without the acknowledged publication it
/// stays owed and costs an attempt; the same proof with nothing to deliver
/// discharges at once.
///
/// Ablation: dropping the `needs_delivery` check in the writer discharges the
/// first entry.
#[tokio::test]
async fn an_undelivered_region_recovery_does_not_discharge() {
    let (account, store, coverage, tx, writer) = writer_harness();
    for (name, needs_delivery, discharged) in [("recovered", true, false), ("empty", false, true)] {
        seed_debt(&tx, &coverage, name).await;
        let key = bifrost_types::ObligationKey(name.as_bytes().to_vec());
        apply_repair(
            &tx,
            vec![crate::repair::RepairResolution::Replaced {
                key: key.clone(),
                proof: Box::new(bifrost_types::RegionRepairProof::ExactReplay),
                binding: binding_of(&tx, &key).await,
                needs_delivery,
            }],
            None,
        )
        .await;
        let ledger = store.get_ledger(&account).await.expect("ledger");
        assert_eq!(
            !ledger.entry(&key).expect("entry").is_open(),
            discharged,
            "{name}"
        );
    }

    drop(tx);
    writer.await.expect("writer exits");
}

/// Deferrals spend the lineage budget and land on `OperatorBlocked` - never
/// on a discharge, and never on a waiver. A counter running out is evidence
/// that retrying is not working, not a decision about acceptable loss.
#[tokio::test]
async fn repeated_deferrals_block_rather_than_abandon() {
    let (account, store, coverage, tx, writer) = writer_harness();
    seed_debt(&tx, &coverage, "stuck").await;
    let key = bifrost_types::ObligationKey(b"stuck".to_vec());

    for _ in 0..crate::repair::DEFAULT_REPAIR_BUDGET {
        apply_repair(
            &tx,
            vec![crate::repair::RepairResolution::Deferred {
                key: key.clone(),
                binding: binding_of(&tx, &key).await,
            }],
            None,
        )
        .await;
    }

    let ledger = store.get_ledger(&account).await.expect("ledger");
    let entry = ledger.entry(&key).expect("entry");
    assert_eq!(entry.policy, crate::cursor::EntryPolicy::OperatorBlocked);
    assert!(entry.is_open(), "a spent budget proves nothing");
    assert!(
        !ledger.completion_permitted(&email_scope()),
        "blocked debt must still hold the completion sentinel"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// A provider that answers every pass by re-splitting the obligation into a
/// fresh key over the same extent is capped by the LINEAGE budget, and the cap
/// binds on the open child, not only on the discharged root.
///
/// Two ways this used to or could fail: expiry once blocked only the
/// discharged root while the open child stayed `Retrying` and repairable; and
/// charging the stall through `record_attempt(key)` after the swap would find
/// the parent discharged and charge nothing. The writer resolves the lineage
/// before the swap for exactly that reason.
#[tokio::test]
async fn repeated_stalled_splits_exhaust_the_lineage() {
    let (account, store, coverage, tx, writer) = writer_harness();
    seed_debt(&tx, &coverage, "stuck").await;

    let mut current = bifrost_types::ObligationKey(b"stuck".to_vec());
    for slice in 0..crate::repair::DEFAULT_REPAIR_BUDGET {
        let child = format!("slice-{slice}");
        apply_repair(
            &tx,
            vec![crate::repair::RepairResolution::Replaced {
                key: current.clone(),
                proof: Box::new(bifrost_types::RegionRepairProof::Partitioned {
                    proved: Vec::new(),
                    residual: vec![bifrost_types::InventoryObligation::Region {
                        key: bifrost_types::ObligationKey(child.clone().into_bytes()),
                        failure_label: "truncated".into(),
                        error: unrepresentable("unused").error().clone(),
                        recovery: bifrost_types::RegionRecovery::DurableReplay {
                            token: child.clone().into_bytes(),
                        },
                    }],
                    authority: "test".into(),
                }),
                binding: binding_of(&tx, &current).await,
                needs_delivery: false,
            }],
            None,
        )
        .await;
        current = bifrost_types::ObligationKey(child.into_bytes());
    }

    let ledger = store.get_ledger(&account).await.expect("ledger");
    let entry = ledger.entry(&current).expect("latest slice");
    assert!(entry.is_open(), "a spent budget proves nothing");
    assert_eq!(entry.policy, crate::cursor::EntryPolicy::OperatorBlocked);
    assert_eq!(
        ledger.repairable().count(),
        0,
        "no slice of a spent lineage may be planned again"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// An aborted reattach deletes only rows NO acknowledgement has claimed.
///
/// Reattach used to write and delete cursors directly against the
/// `CheckpointStore` while the ack writer was concurrently persisting
/// acknowledged checkpoints for the same scopes. That is a live race, not a
/// hypothetical: `run_establish` hands `changes_tx` to `InventoryFusion`, so
/// a replacement's inventory pass broadcasts checkpoint-bearing batches
/// BEFORE the cutover, a consumer can acknowledge one, and an abort then
/// deleted the row that acknowledgement had just committed.
///
/// Serializing every durable mutation through the one writer is necessary
/// but NOT sufficient - a plain FIFO queue would order the acknowledged
/// write ahead of the unconditional delete and faithfully destroy it. The
/// provisional set is what turns the abort into a conditional delete, which
/// is why both halves are asserted here: the acknowledged scope survives
/// AND the unacknowledged one is still rolled back. A guard that simply
/// stopped deleting would pass the first assertion and leak every
/// replacement cursor an aborted reattach ever wrote.
#[tokio::test]
async fn an_aborted_reattach_spares_a_cursor_an_ack_has_claimed() {
    use crate::cursor::InMemoryCheckpointStore;
    use crate::engine::writer::AckRequest;
    use bifrost_types::{ChangeCursor, Checkpoint, OpaqueChangeState, ProtocolKind};

    fn cursor(name: &str) -> ChangeCursor {
        ChangeCursor {
            scope: CursorScope::Folder(FolderId(name.into())),
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Imap,
                envelope_version: bifrost_types::PayloadVersion::new(1),
                bytes: vec![1],
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        }
    }

    let account = bifrost_types::AccountId("acct".into());
    let store: Arc<DynCheckpointStore> = Arc::new(InMemoryCheckpointStore::default());
    let (tx, rx) = mpsc::channel::<WriterRequest>(16);
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    let control = crate::control::SyncControl::new(account.clone(), boundary, priority, bandwidth);
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let writer = tokio::spawn(ack_writer(
        account.clone(),
        Arc::clone(&store),
        control,
        Arc::clone(&coverage),
        rx,
    ));

    // Both scopes are inserted by the same in-flight reattach.
    for name in ["acked", "orphan"] {
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::ReattachInsert {
            generation: crate::LaneGeneration::default(),
            attempt: crate::engine::ReattachAttempt::for_test(1),
            epoch: crate::cursor::LifecycleEpoch::for_test(0),
            cursor: cursor(name),
            lineage: None,
            birth_tag: None,
            done,
        })
        .await
        .expect("writer alive");
        wait.await.expect("writer answered").expect("insert");
    }

    // A consumer acknowledges one of them - exactly what a replacement
    // inventory pass makes possible before the cutover.
    let (done, wait) = oneshot::channel();
    let generation = store
        .read_change_lane(&account, &cursor("acked").scope)
        .await
        .expect("read authority")
        .generation;
    let publication = register(
        &coverage,
        &Checkpoint::Change(cursor("acked")),
        crate::cursor::CoverageClaim {
            lane_generation: Some(generation),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(0),
        },
    );
    tx.send(WriterRequest::Ack(AckRequest {
        scope: cursor("acked").scope,
        checkpoint: Checkpoint::Change(cursor("acked")),
        publication,
        admitted_whole: false,
        complete: Some(done),
    }))
    .await
    .expect("writer alive");
    let _ = wait.await.expect("writer answered").expect("ack persisted");

    let (done, wait) = oneshot::channel();
    tx.send(WriterRequest::ReattachAbort {
        attempt: crate::engine::ReattachAttempt::for_test(1),
        done,
    })
    .await
    .expect("writer alive");
    wait.await.expect("abort ran");

    assert!(
        store
            .get_change_cursor(&account, &cursor("acked").scope)
            .await
            .expect("store read")
            .is_some(),
        "an aborted reattach must not delete a cursor a consumer acknowledged"
    );
    assert!(
        store
            .get_change_cursor(&account, &cursor("orphan").scope)
            .await
            .expect("store read")
            .is_none(),
        "a replacement cursor nothing acknowledged must still be rolled back"
    );

    drop(tx);
    writer.await.expect("writer exits");
}

/// A running ack writer over an in-memory store, for the attempt-ownership
/// tests below.
struct ProvisionalWriter {
    account: bifrost_types::AccountId,
    store: Arc<DynCheckpointStore>,
    tx: mpsc::Sender<WriterRequest>,
    task: tokio::task::JoinHandle<()>,
    /// Every scope inserted, which a commit admits: these tests model a
    /// cutover that installed every row its attempt owns.
    inserted: std::sync::Mutex<std::collections::HashSet<CursorScope>>,
}

impl ProvisionalWriter {
    fn spawn() -> Self {
        let account = bifrost_types::AccountId("acct".into());
        let store: Arc<DynCheckpointStore> =
            Arc::new(crate::cursor::InMemoryCheckpointStore::default());
        let (tx, rx) = mpsc::channel::<WriterRequest>(16);
        let (boundary, _view) = crate::cancel::Boundary::new();
        let (priority, _priority_view) =
            tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
        let control =
            crate::control::SyncControl::new(account.clone(), boundary, priority, bandwidth);
        let task = tokio::spawn(ack_writer(
            account.clone(),
            Arc::clone(&store),
            control,
            Arc::new(crate::cursor::PendingCoverage::new()),
            rx,
        ));
        Self {
            account,
            store,
            tx,
            task,
            inserted: std::sync::Mutex::default(),
        }
    }

    fn scope(name: &str) -> CursorScope {
        CursorScope::Folder(FolderId(name.into()))
    }

    async fn insert(&self, attempt: crate::engine::ReattachAttempt, name: &str) {
        use bifrost_types::{ChangeCursor, OpaqueChangeState, ProtocolKind};
        self.inserted
            .lock()
            .expect("poisoned")
            .insert(Self::scope(name));
        let (done, wait) = oneshot::channel();
        self.tx
            .send(WriterRequest::ReattachInsert {
                generation: crate::LaneGeneration::default(),
                attempt,
                epoch: crate::cursor::LifecycleEpoch::for_test(0),
                cursor: ChangeCursor {
                    scope: Self::scope(name),
                    server_state: OpaqueChangeState {
                        protocol: ProtocolKind::Imap,
                        envelope_version: bifrost_types::PayloadVersion::new(1),
                        bytes: vec![1],
                    },
                    advanced_through: None,
                    envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
                },
                lineage: None,
                birth_tag: None,
                done,
            })
            .await
            .expect("writer alive");
        wait.await.expect("writer answered").expect("insert");
    }

    async fn abort(&self, attempt: crate::engine::ReattachAttempt) {
        let (done, wait) = oneshot::channel();
        self.tx
            .send(WriterRequest::ReattachAbort { attempt, done })
            .await
            .expect("writer alive");
        wait.await.expect("abort ran");
    }

    async fn commit(&self, attempt: crate::engine::ReattachAttempt) {
        let admitted = self.inserted.lock().expect("poisoned").clone();
        self.tx
            .send(WriterRequest::ReattachCommit { attempt, admitted })
            .await
            .expect("writer alive");
    }

    async fn read(&self, name: &str, claim_for: Option<crate::engine::ReattachAttempt>) -> bool {
        let (done, wait) = oneshot::channel();
        self.tx
            .send(WriterRequest::GetChangeCursor {
                scope: Self::scope(name),
                claim_for: claim_for.map(|attempt| crate::engine::writer::ReattachClaim {
                    attempt,
                    epoch: crate::cursor::LifecycleEpoch::for_test(0),
                }),
                done,
            })
            .await
            .expect("writer alive");
        wait.await
            .expect("writer answered")
            .expect("read")
            .is_some()
    }

    async fn has(&self, name: &str) -> bool {
        self.store
            .get_change_cursor(&self.account, &Self::scope(name))
            .await
            .expect("store read")
            .is_some()
    }

    async fn finish(self) {
        drop(self.tx);
        self.task.await.expect("writer exits");
    }
}

/// A dropped reattach's abort can reach the writer AFTER the next reattach has
/// inserted: the guard's synchronous enqueue falls back to a spawned send when
/// the queue is full, and that send is unordered against the next attempt. The
/// stale abort must delete only what its own attempt inserted, and the newer
/// attempt's commit must still promote its row.
#[tokio::test]
async fn a_stale_abort_spares_a_later_attempts_rows() {
    let writer = ProvisionalWriter::spawn();

    writer
        .insert(crate::engine::ReattachAttempt::for_test(1), "a-row")
        .await;
    writer
        .insert(crate::engine::ReattachAttempt::for_test(2), "b-row")
        .await;
    writer
        .abort(crate::engine::ReattachAttempt::for_test(1))
        .await;

    assert!(!writer.has("a-row").await, "the aborted attempt's row goes");
    assert!(
        writer.has("b-row").await,
        "a delayed abort from attempt 1 must not delete attempt 2's row"
    );

    writer
        .commit(crate::engine::ReattachAttempt::for_test(2))
        .await;
    // A later abort naming the committed attempt finds nothing provisional.
    writer
        .abort(crate::engine::ReattachAttempt::for_test(2))
        .await;
    assert!(
        writer.has("b-row").await,
        "attempt 2's commit must have promoted its row"
    );

    writer.finish().await;
}

/// When a later attempt re-inserts a scope an earlier attempt already marked,
/// it takes ownership: the earlier attempt's abort spares the row, and only the
/// owner's abort deletes it.
#[tokio::test]
async fn a_reinserting_attempt_takes_ownership_of_the_scope() {
    let writer = ProvisionalWriter::spawn();

    writer
        .insert(crate::engine::ReattachAttempt::for_test(1), "shared")
        .await;
    writer
        .insert(crate::engine::ReattachAttempt::for_test(2), "shared")
        .await;
    writer
        .abort(crate::engine::ReattachAttempt::for_test(1))
        .await;
    assert!(
        writer.has("shared").await,
        "attempt 1 no longer owns the row attempt 2 re-inserted"
    );

    // The earlier attempt's commit is equally inert.
    writer
        .commit(crate::engine::ReattachAttempt::for_test(1))
        .await;
    writer
        .abort(crate::engine::ReattachAttempt::for_test(2))
        .await;
    assert!(
        !writer.has("shared").await,
        "the owning attempt's abort still rolls the row back"
    );

    writer.finish().await;
}

/// Attempt A inserts S and is dropped with its abort still in flight. Attempt B
/// resumes S from the store and commits. S now belongs to the installed
/// topology, so A's late abort must not delete it: B's resume read claimed it.
#[tokio::test]
async fn a_resuming_attempt_claims_a_provisional_row_from_a_stale_abort() {
    let writer = ProvisionalWriter::spawn();

    writer
        .insert(crate::engine::ReattachAttempt::for_test(1), "s")
        .await;
    assert!(
        writer
            .read("s", Some(crate::engine::ReattachAttempt::for_test(2)))
            .await,
        "the row resumes as stored"
    );
    // Resumed as stored is the `Ready` path, whose establishment confirms the
    // claimed row is the one its cutover installs; without that, the commit
    // would condemn the row rather than pardon it.
    let (done, wait) = oneshot::channel();
    writer
        .tx
        .send(WriterRequest::ReattachConfirm {
            attempt: crate::engine::ReattachAttempt::for_test(2),
            scope: ProvisionalWriter::scope("s"),
            done,
        })
        .await
        .expect("writer alive");
    wait.await.expect("confirm applied");
    writer
        .commit(crate::engine::ReattachAttempt::for_test(2))
        .await;
    writer
        .abort(crate::engine::ReattachAttempt::for_test(1))
        .await;

    assert!(
        writer.has("s").await,
        "a stale abort must not delete a row a later attempt resumed and committed"
    );

    writer.finish().await;
}

/// A read outside a reattach claims nothing, and a claiming read of a row that
/// is not provisional changes nothing.
#[tokio::test]
async fn only_a_reattach_resume_of_a_provisional_row_claims_it() {
    let writer = ProvisionalWriter::spawn();

    // A plain read (attach, scope restart) must not steal A's row.
    writer
        .insert(crate::engine::ReattachAttempt::for_test(1), "s")
        .await;
    // An ordinary read of a still-provisional row answers absent (the live
    // scope establishes fresh) rather than resuming an unconfirmed row.
    assert!(!writer.read("s", None).await);
    writer
        .abort(crate::engine::ReattachAttempt::for_test(1))
        .await;
    assert!(
        !writer.has("s").await,
        "a non-reattach read must leave the row with the attempt that inserted it"
    );

    // A committed row is not provisional: a claiming read leaves it alone, so
    // the claimant's abort cannot delete it.
    writer
        .insert(crate::engine::ReattachAttempt::for_test(3), "committed")
        .await;
    writer
        .commit(crate::engine::ReattachAttempt::for_test(3))
        .await;
    assert!(
        writer
            .read(
                "committed",
                Some(crate::engine::ReattachAttempt::for_test(4))
            )
            .await
    );
    writer
        .abort(crate::engine::ReattachAttempt::for_test(4))
        .await;
    assert!(
        writer.has("committed").await,
        "resuming a committed row must not make it rollback-able"
    );

    writer.finish().await;
}

#[test]
fn rejected_push_scopes_are_not_treated_as_covered() {
    let accepted = CursorScope::Folder(FolderId("accepted".into()));
    let rejected = CursorScope::Folder(FolderId("rejected".into()));
    let expected = vec![
        bifrost_types::SubmissionIndex(0),
        bifrost_types::SubmissionIndex(1),
    ];
    let mut builder = bifrost_types::BatchOutcomeBuilder::new();
    builder.push_succeeded(expected[0], accepted.clone());
    let operation = bifrost_types::AccountOperation::PushSubscribe;
    let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
        bifrost_types::RequestCause::Unsupported { operation },
    ))
    .operation(operation)
    .scope(bifrost_types::ErrorScope::Cursor(rejected))
    .try_build()
    .expect("valid unsupported push error");
    builder.push_failed(expected[1], error);
    let result = bifrost_types::PushSubscription::new(
        Some(bifrost_types::SubscriptionHandle("handle".into())),
        builder
            .finalize(&expected)
            .expect("complete scope accounting"),
    )
    .expect("the handle covers the succeeded scope");

    assert_eq!(accepted_push_scopes(&result), vec![accepted]);
}

#[test]
fn reconnect_jitter_zero_base_earns_no_carried_delay() {
    use std::time::Duration;
    let backoff = crate::backoff::ReconnectBackoff::new(bifrost_types::BackoffPolicy::new(
        Duration::from_secs(1),
        Duration::from_secs(300),
        true,
    ));
    assert_eq!(backoff.carried_delay(), Duration::ZERO);
}

#[test]
fn reconnect_jitter_stays_within_policy_envelope() {
    use std::time::Duration;
    for seed in [0, 1, 250, 251, u64::MAX] {
        let mut backoff = crate::backoff::ReconnectBackoff::new(bifrost_types::BackoffPolicy::new(
            Duration::from_secs(1),
            Duration::from_secs(300),
            true,
        ));
        let delay = backoff.record_failure(seed);
        assert!((Duration::from_secs(1)..=Duration::from_millis(1250)).contains(&delay));
    }
}

#[test]
fn retryable_stream_termination_requeues_every_unresolved_target() {
    let applied = bifrost_types::ObjectId("applied".into());
    let explicit_retry = bifrost_types::ObjectId("explicit-retry".into());
    let unseen = bifrost_types::ObjectId("unseen".into());
    let remaining = vec![applied.clone(), explicit_retry.clone(), unseen.clone()];
    let outcomes = std::collections::HashMap::from([
        (applied, MutationBucket::Applied),
        (explicit_retry.clone(), MutationBucket::PendingRetry),
        (unseen.clone(), MutationBucket::InFlight),
    ]);
    let mut retry_ids = vec![explicit_retry.clone()];

    queue_unresolved_for_retry(&remaining, &outcomes, &mut retry_ids);

    assert_eq!(retry_ids, vec![explicit_retry, unseen]);
}

/// The retry sweep must not raid the other two lanes. An id the
/// protocol reported `Uncertain` (or a reconcile that wants its
/// target checked) belongs to the read-back guard - resubmitting it
/// is exactly the blind replay that lane exists to prevent - and an
/// engine-blocked id is waiting on a directive.
#[test]
fn retry_sweep_leaves_readback_and_engine_blocked_ids_alone() {
    let uncertain = bifrost_types::ObjectId("uncertain".into());
    let blocked = bifrost_types::ObjectId("blocked".into());
    let unseen = bifrost_types::ObjectId("unseen".into());
    let remaining = vec![uncertain.clone(), blocked.clone(), unseen.clone()];
    let outcomes = std::collections::HashMap::from([
        (
            uncertain,
            MutationBucket::PendingReadback(
                crate::mutation::campaign::ReadbackOrigin::Reassertable,
            ),
        ),
        (blocked, MutationBucket::BlockedByEngine),
        (unseen.clone(), MutationBucket::InFlight),
    ]);
    let mut retry_ids = Vec::new();

    queue_unresolved_for_retry(&remaining, &outcomes, &mut retry_ids);

    assert_eq!(retry_ids, vec![unseen]);
}

/// A `Downgraded` success keeps its own bucket and is neither read back nor
/// resubmitted.
///
/// Filing the weaker effect as `Applied` produced a permanent reconcile loop
/// for Gmail's trash-instead-of-destroy fallback: the engine believed the
/// messages were gone, the next inventory pass saw them, and it destroyed
/// them again forever. The reported effect is retained in campaign counters.
/// It must equally not land in `retry_ids` - replaying a downgrade earns the
/// same downgrade, burning the campaign's attempts to no purpose.
#[test]
fn a_downgraded_mutation_keeps_its_bucket_and_is_not_retried_or_read_back() {
    use bifrost_types::{BatchSuccess, ItemOutcome, MutationSuccess};

    let id = bifrost_types::ObjectId("message".into());
    let item: ItemOutcome<MutationSuccess> = ItemOutcome::Succeeded(BatchSuccess::new(
        bifrost_types::ObjectId("message".into()),
        MutationSuccess::Downgraded {
            actual: bifrost_types::MutationEffect::MovedToContainer(bifrost_types::ContainerId(
                "trash".into(),
            )),
        },
    ));
    let mut outcomes = std::collections::HashMap::new();
    let mut retry = Vec::new();
    let mut dedupe = 0;
    let throttles = crate::throttle::ThrottleBucket::new();
    let account = bifrost_types::AccountId("acc".into());

    let forwarded = classify_item_outcome(
        item,
        &mut outcomes,
        &mut retry,
        &mut dedupe,
        &throttles,
        &account,
        &mut None,
    );

    assert!(forwarded.is_none(), "a downgrade is not an engine recovery");
    assert_eq!(
        outcomes.get(&id),
        Some(&MutationBucket::Downgraded),
        "a downgrade has its own successful-effect bucket"
    );
    assert!(
        retry.is_empty(),
        "a downgrade is not transient; resubmitting it earns the same downgrade"
    );
    assert!(
        unresolved_readback_ids(&outcomes).is_empty(),
        "the read-back guard only handles unresolved outcomes"
    );
}

#[test]
fn per_item_engine_failure_returns_the_directive_for_forwarding() {
    use bifrost_types::{AccountOperation, BatchFailure, ItemOutcome, MutationSuccess};
    let scope = CursorScope::Folder(FolderId("INBOX".into()));
    let error =
        crate::engine_errors::restart_scope_error(scope.clone(), AccountOperation::UpdateFlags);
    let item: ItemOutcome<MutationSuccess> = ItemOutcome::Failed(BatchFailure::new(
        bifrost_types::ObjectId("message".into()),
        error,
    ));
    let mut outcomes = std::collections::HashMap::new();
    let mut retry = Vec::new();
    let mut dedupe = 0;

    let throttles = crate::throttle::ThrottleBucket::new();
    let account = bifrost_types::AccountId("acc".into());
    let (directive, forwarded) = classify_item_outcome(
        item,
        &mut outcomes,
        &mut retry,
        &mut dedupe,
        &throttles,
        &account,
        &mut None,
    )
    .expect("engine recovery must be forwarded");

    assert_eq!(directive.target_scope(), Some(scope));
    assert!(forwarded.recovery().requires_engine_action());
    assert_eq!(
        outcomes.get(&bifrost_types::ObjectId("message".into())),
        Some(&MutationBucket::BlockedByEngine)
    );
}

#[test]
fn per_item_engine_recovery_forwards_once_per_distinct_directive() {
    let inbox = CursorScope::Folder(FolderId("INBOX".into()));
    let archive = CursorScope::Folder(FolderId("Archive".into()));
    let mut forwarded = std::collections::HashMap::new();

    assert!(should_forward_engine_recovery(
        &mut forwarded,
        &EngineDirective::RestartScope(inbox.clone()),
        Stamp::Unattributed,
    ));
    assert!(
        !should_forward_engine_recovery(
            &mut forwarded,
            &EngineDirective::RestartScope(inbox.clone()),
            Stamp::Unattributed,
        ),
        "every failed object naming one directive shares one reopen request"
    );
    assert!(should_forward_engine_recovery(
        &mut forwarded,
        &EngineDirective::RestartScope(archive),
        Stamp::Unattributed,
    ));
}

/// A mixed batch is the case keying on the target scope alone got wrong:
/// three distinct account-wide directives all resolve to `None`, and three
/// distinct directives on one folder all resolve to that folder. Under the
/// old key the first of each group suppressed the rest, so an
/// `OperatorOverrideRequired` or a scope disable could be silently
/// swallowed by an unrelated earlier failure in the same campaign.
#[test]
fn mixed_batch_directives_are_not_suppressed_by_a_shared_target() {
    let inbox = CursorScope::Folder(FolderId("INBOX".into()));
    let mut forwarded = std::collections::HashMap::new();

    for directive in [
        EngineDirective::RestartAccount,
        EngineDirective::SchemaIncompatible,
        EngineDirective::OperatorOverrideRequired {
            reason: "mailbox quota frozen".into(),
        },
        EngineDirective::RestartScope(inbox.clone()),
        EngineDirective::DowngradeCapabilityForScope(inbox.clone()),
        EngineDirective::DisableScope(inbox.clone()),
    ] {
        assert!(
            should_forward_engine_recovery(&mut forwarded, &directive, Stamp::Unattributed),
            "{directive:?} must reach the reopen listener on its own"
        );
        assert!(
            directive.target_scope().is_none() || directive.target_scope() == Some(inbox.clone()),
            "test fixture must exercise the two colliding target groups"
        );
    }
    assert_eq!(forwarded.len(), 6);
}

/// Both pending lanes reach the guard, and nothing else does.
#[test]
fn readback_queue_is_every_still_pending_id() {
    let outcomes = std::collections::HashMap::from([
        (
            bifrost_types::ObjectId("applied".into()),
            MutationBucket::Applied,
        ),
        (
            bifrost_types::ObjectId("skipped".into()),
            MutationBucket::Skipped,
        ),
        (
            bifrost_types::ObjectId("failed".into()),
            MutationBucket::FailedTerminal,
        ),
        (
            bifrost_types::ObjectId("blocked".into()),
            MutationBucket::BlockedByEngine,
        ),
        (
            bifrost_types::ObjectId("retry".into()),
            MutationBucket::PendingRetry,
        ),
        (
            bifrost_types::ObjectId("readback".into()),
            MutationBucket::PendingReadback(
                crate::mutation::campaign::ReadbackOrigin::Reassertable,
            ),
        ),
    ]);

    let mut ids: Vec<String> = unresolved_readback_ids(&outcomes)
        .into_iter()
        .map(|id| id.0)
        .collect();
    ids.sort();

    assert_eq!(ids, vec!["readback".to_string(), "retry".to_string()]);
}

/// Attach must contain a scope-local establishment failure instead of
/// failing the whole account. One revoked shared mailbox or unreadable
/// public folder previously took the primary mailbox down with it,
/// because the establish loop propagated every error with `?`.
#[test]
fn scope_revoked_establishment_failure_is_contained_to_its_scope() {
    use super::scope_local_establish_failure;
    use bifrost_types::{
        AccessCause, AccountErrorBuilder, AccountOperation, ErrorScope, PrimaryCause, Protocol,
        StateCause,
    };

    let revoked = AccountErrorBuilder::new(PrimaryCause::State(StateCause::ScopeRevoked {
        scope: CursorScope::Folder(FolderId("Shared/alice/INBOX".into())),
    }))
    .protocol(Protocol::Imap)
    .operation(AccountOperation::EstablishCursor)
    .scope(ErrorScope::Cursor(CursorScope::Folder(FolderId(
        "Shared/alice/INBOX".into(),
    ))))
    .try_build()
    .expect("valid account error classification");
    assert!(scope_local_establish_failure(&revoked));

    // An account-wide fact still fails the attach: containment is
    // deliberately narrow, keyed on the protocol crate's own
    // `DisableScope` classification and nothing else.
    let denied = AccountErrorBuilder::new(PrimaryCause::Access(AccessCause::PermissionDenied {
        resource: None,
    }))
    .protocol(Protocol::Imap)
    .operation(AccountOperation::EstablishCursor)
    .try_build()
    .expect("valid account error classification");
    assert!(!scope_local_establish_failure(&denied));
}

#[test]
fn folder_type_scope_covers_matching_mailbox_membership() {
    let scope = CursorScope::FolderType {
        folder: FolderId("inbox".into()),
        ty: ObjectType::Email,
    };
    let membership = MembershipScope::Mailbox(bifrost_types::MailboxId("inbox".into()));
    assert!(scope.covers(&membership));
}

#[test]
fn folder_type_scope_rejects_other_mailbox_membership() {
    let scope = CursorScope::FolderType {
        folder: FolderId("inbox".into()),
        ty: ObjectType::Email,
    };
    let membership = MembershipScope::Mailbox(bifrost_types::MailboxId("archive".into()));
    assert!(!scope.covers(&membership));
}

/// Registry deletion removes the shared folder's cursor and owner membership
/// edge while preserving the sibling's cursor and folder membership edge.
#[test]
fn registry_delete_removes_cursor_and_membership_for_one_scope() {
    use crate::cursor::CursorRegistry;
    use bifrost_types::{ChangeCursor, OpaqueChangeState, PrincipalId, ProtocolKind};

    let cursors = CursorRegistry::new();
    let shared = CursorScope::Folder(FolderId("Shared/alice/INBOX".into()));
    let sibling = CursorScope::Folder(FolderId("INBOX".into()));

    let mk = |scope: &CursorScope| ChangeCursor {
        scope: scope.clone(),
        server_state: OpaqueChangeState {
            protocol: ProtocolKind::Imap,
            envelope_version: bifrost_types::PayloadVersion::new(1),
            bytes: Vec::new(),
        },
        advanced_through: None,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
    };
    cursors.put(mk(&shared));
    cursors.put(mk(&sibling));
    cursors.link_membership(
        MembershipScope::Owner(PrincipalId("alice".into())),
        shared.clone(),
    );
    cursors.link_membership(
        MembershipScope::Folder(FolderId("INBOX".into())),
        sibling.clone(),
    );

    cursors.delete(&shared);

    assert!(cursors.snapshot(&shared).is_none());
    assert!(
        cursors
            .scopes_for_membership(&MembershipScope::Owner(PrincipalId("alice".into())))
            .is_empty()
    );
    // Sibling scope untouched.
    assert!(cursors.snapshot(&sibling).is_some());
    assert_eq!(
        cursors.scopes_for_membership(&MembershipScope::Folder(FolderId("INBOX".into()))),
        vec![sibling]
    );
}

/// A degraded publication registered on a scope while the writer is parked
/// inside the account clear: pass 2 must retire it and persist its debt
/// (ablation: delete pass 2), and a failure of that pass-2 ledger write must
/// fail the reset (ablation: answer `cleared` instead of `cleared.and(second)`).
async fn account_reset_during_clear(fail_second: bool) {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let gate = Arc::new(GatedDeleteStore::new(Arc::clone(&inner)));
    let (account, coverage, tx, writer) =
        writer_harness_over(Arc::clone(&gate) as Arc<DynCheckpointStore>);
    let handle = WriterHandle::new(tx.clone());
    let reset = tokio::spawn(async move { handle.reset_account_for_schema_recovery().await });
    gate.entered.acquire().await.expect("entered").forget();
    let mut cursor = change_cursor(b"during");
    cursor.scope = CursorScope::Type(bifrost_types::ObjectType::Contact);
    coverage.register(
        bifrost_types::Checkpoint::Change(cursor),
        degraded_claim("during-account-reset"),
    );
    gate.fail_ledger
        .store(fail_second, std::sync::atomic::Ordering::SeqCst);
    gate.release.add_permits(1);
    let result = reset.await.expect("task");
    assert_eq!(result.is_err(), fail_second);
    if !fail_second {
        assert_eq!(
            inner
                .get_ledger(&account)
                .await
                .expect("ledger")
                .open_debt()
                .count(),
            1
        );
    }
    drop(tx);
    writer.await.expect("writer");
}
#[tokio::test]
async fn debt_published_during_an_account_reset_survives_it() {
    account_reset_during_clear(false).await;
}
#[tokio::test]
async fn a_failed_second_pass_ledger_write_fails_the_account_reset() {
    account_reset_during_clear(true).await;
}

/// An account clear turns every outstanding backfill discard request into a
/// purge mark: one recorded before the clear (pass 1) and one recorded while
/// the clear's await is open (pass 2). A committed clear forgets the marks
/// with the rows; a failed one deleted nothing, so the rows past each lost
/// page are still there and both marks must be durable, or the next
/// attachment resumes past the holes.
///
/// Ablation: dropping either pass's `owe_purge` loop leaves that scope's mark
/// unowed after a failed clear, and a fresh writer hands back its row.
async fn account_clear_carries_backfill_loss(fail_clear: bool) {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let gate = Arc::new(GatedDeleteStore::new(Arc::clone(&inner)));
    gate.fail_clear
        .store(fail_clear, std::sync::atomic::Ordering::SeqCst);
    let account = bifrost_types::AccountId("acct".into());
    let before = CursorScope::Folder(FolderId("lost-before-the-clear".into()));
    let during = CursorScope::Folder(FolderId("lost-during-the-clear".into()));
    let fence = inner
        .claim_attachment(&account)
        .await
        .expect("seed ownership");
    for scope in [&before, &during] {
        let bifrost_types::Checkpoint::Backfill(row) = lane_page(scope, "past-the-hole", 3) else {
            unreachable!("backfill fixture");
        };
        inner
            .put_backfill(&account, fence, row)
            .await
            .expect("row seeded");
    }
    let (account, coverage, tx, writer) =
        writer_harness_over(Arc::clone(&gate) as Arc<DynCheckpointStore>);
    coverage.note_undelivered(&before, 1);

    let handle = WriterHandle::new(tx.clone());
    let reset = tokio::spawn(async move { handle.reset_account_for_schema_recovery().await });
    gate.entered.acquire().await.expect("entered").forget();
    coverage.note_undelivered(&during, 1);
    gate.release.add_permits(1);
    assert_eq!(
        reset.await.expect("task").is_err(),
        fail_clear,
        "the reset reports the clear's own answer"
    );

    let durable = inner.get_ledger(&account).await.expect("ledger");
    for scope in [&before, &during] {
        assert_eq!(
            durable.purge_owed(scope, crate::cursor::PurgeLane::Backfill),
            fail_clear,
            "{scope:?}: a failed clear keeps the mark durable, a committed one forgets it"
        );
        assert_eq!(
            inner
                .get_backfill(&account, scope)
                .await
                .expect("read")
                .is_some(),
            fail_clear,
            "{scope:?}: only a committed clear deleted the row"
        );
    }
    drop(tx);
    writer.await.expect("writer");

    if fail_clear {
        // The next attachment's writer settles the marks before it reads.
        let (fresh, _coverage, fresh_tx, fresh_writer) =
            writer_harness_over(Arc::clone(&inner) as Arc<DynCheckpointStore>);
        assert_eq!(fresh, account);
        let handle = WriterHandle::new(fresh_tx.clone());
        for scope in [&before, &during] {
            let (_, resume) = handle
                .issue_backfill_permit(scope.clone())
                .await
                .expect("permit issued");
            assert_eq!(
                resume, None,
                "{scope:?}: a walk after a failed clear must not resume past the lost page"
            );
        }
        drop(handle);
        drop(fresh_tx);
        fresh_writer.await.expect("writer");
    }
}
#[tokio::test]
async fn a_committed_account_clear_forgets_the_backfill_loss_with_its_rows() {
    account_clear_carries_backfill_loss(false).await;
}
#[tokio::test]
async fn a_failed_account_clear_keeps_every_backfill_loss_as_a_durable_purge() {
    account_clear_carries_backfill_loss(true).await;
}

/// Pass 1's debt rides the clear's own atomic ledger write, so a failed clear
/// must write the ledger separately or that debt lives only in writer memory.
/// Ablation: write the ledger only when pass 2 carried debt.
#[tokio::test]
async fn a_failed_account_clear_still_persists_its_first_pass_debt() {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let store = Arc::new(FailingDeleteStore {
        inner: Arc::clone(&inner),
    });
    let (account, coverage, tx, writer) = writer_harness_over(store);
    coverage.register(
        bifrost_types::Checkpoint::Change(change_cursor(b"old")),
        degraded_claim("owed"),
    );
    assert!(
        WriterHandle::new(tx.clone())
            .reset_account_for_schema_recovery()
            .await
            .is_err()
    );
    assert_eq!(
        inner
            .get_ledger(&account)
            .await
            .expect("ledger")
            .open_debt()
            .count(),
        1
    );
    drop(tx);
    writer.await.expect("writer");
}

/// A failed clear left the provisional row in place, so a delayed
/// `ReattachAbort` must still own it and delete it. Ablation: clear
/// `provisional` before the store call.
#[tokio::test]
async fn a_failed_account_clear_keeps_reattach_ownership() {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let store = Arc::new(FailingDeleteStore {
        inner: Arc::clone(&inner),
    });
    let (account, _, tx, writer) = writer_harness_over(store);
    let handle = WriterHandle::new(tx.clone());
    handle
        .reattach_insert(
            crate::engine::ReattachAttempt::for_test(7),
            change_cursor(b"provisional"),
            None,
        )
        .await
        .expect("insert");
    assert!(handle.reset_account_for_schema_recovery().await.is_err());
    handle
        .reattach_abort(crate::engine::ReattachAttempt::for_test(7))
        .await;
    assert!(
        inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_none()
    );
    drop(handle);
    drop(tx);
    writer.await.expect("writer");
}

// Both failures precede a durable cursor delete. The later abort must still
// own that row, including when a resuming attempt claims it after the reset.
async fn failed_scope_reset_ownership_case(fail_ledger: bool, transfer: bool) {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let store = Arc::new(GatedDeleteStore::new(Arc::clone(&inner)));
    let (account, _, tx, writer) =
        writer_harness_over(Arc::clone(&store) as Arc<DynCheckpointStore>);
    let handle = WriterHandle::new(tx.clone());
    handle
        .reattach_insert(
            crate::engine::ReattachAttempt::for_test(7),
            change_cursor(b"provisional"),
            None,
        )
        .await
        .expect("insert");
    store
        .fail_ledger
        .store(fail_ledger, std::sync::atomic::Ordering::SeqCst);
    store
        .fail_delete
        .store(!fail_ledger, std::sync::atomic::Ordering::SeqCst);
    // A resuming claim needs a row that is valid to resume: a failed disable
    // leaves one, a failed restart condemns its row (the claiming read would
    // purge it first), so the transfer case resets by disable.
    let reset = if transfer {
        handle.reset_scope_for_disable(email_scope()).await
    } else {
        handle.reset_scope_for_restart(email_scope()).await
    };
    assert!(reset.is_err());
    assert!(
        inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_some()
    );
    if transfer {
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::GetChangeCursor {
            scope: email_scope(),
            claim_for: Some(crate::engine::writer::ReattachClaim::for_test(8)),
            done,
        })
        .await
        .expect("writer alive");
        assert!(wait.await.expect("answered").expect("read").is_some());
    }
    store
        .fail_ledger
        .store(false, std::sync::atomic::Ordering::SeqCst);
    store
        .fail_delete
        .store(false, std::sync::atomic::Ordering::SeqCst);
    store.release.add_permits(2);
    handle
        .reattach_abort(crate::engine::ReattachAttempt::for_test(7))
        .await;
    if transfer {
        assert!(
            inner
                .get_change_cursor(&account, &email_scope())
                .await
                .expect("read")
                .is_some(),
            "the stale abort must respect the resuming attempt's claim"
        );
        handle
            .reattach_abort(crate::engine::ReattachAttempt::for_test(8))
            .await;
    }
    assert!(
        inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_none(),
        "the surviving row must remain owned until its abort deletes it"
    );
    drop(handle);
    drop(tx);
    writer.await.expect("writer");
}

#[tokio::test]
async fn a_failed_scope_reset_ledger_write_preserves_reattach_ownership() {
    failed_scope_reset_ownership_case(true, false).await;
}

#[tokio::test]
async fn a_failed_scope_reset_cursor_delete_preserves_reattach_ownership() {
    failed_scope_reset_ownership_case(false, false).await;
}

#[tokio::test]
async fn a_failed_scope_reset_allows_a_resuming_attempt_to_claim_ownership() {
    failed_scope_reset_ownership_case(false, true).await;
}

#[tokio::test]
async fn a_failed_scope_reset_backfill_delete_preserves_reattach_ownership() {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let store = Arc::new(FailingDeleteStore {
        inner: Arc::clone(&inner),
    });
    let (account, _, tx, writer) = writer_harness_over(store);
    let handle = WriterHandle::new(tx.clone());
    handle
        .reattach_insert(
            crate::engine::ReattachAttempt::for_test(7),
            change_cursor(b"provisional"),
            None,
        )
        .await
        .expect("insert");
    assert!(
        handle
            .reset_scope_for_deletion(email_scope())
            .await
            .is_err()
    );
    // The deleted folder's change cursor goes even though the store refused
    // the backfill delete (that purge stays owed through the ledger mark).
    // The reset still failed, so the provisional mark is retained and the
    // abort below stays harmless.
    assert!(
        inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_none()
    );
    handle
        .reattach_abort(crate::engine::ReattachAttempt::for_test(7))
        .await;
    assert!(
        inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_none()
    );
    drop(handle);
    drop(tx);
    writer.await.expect("writer");
}

// A successful reset must also release the mark: keeping it would let the old
// attempt delete the cursor that the scope establishes after its reset.
#[tokio::test]
async fn a_successful_scope_reset_releases_ownership_before_reestablishment() {
    let (account, store, _, tx, writer) = writer_harness();
    let handle = WriterHandle::new(tx.clone());
    handle
        .reattach_insert(
            crate::engine::ReattachAttempt::for_test(7),
            change_cursor(b"provisional"),
            None,
        )
        .await
        .expect("insert");
    handle
        .reset_scope_for_restart(email_scope())
        .await
        .expect("reset");
    handle
        .persist_established(change_cursor(b"reestablished"))
        .await
        .expect("persisted");
    handle
        .reattach_abort(crate::engine::ReattachAttempt::for_test(7))
        .await;
    assert_eq!(
        store
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .expect("reestablished cursor survives")
            .server_state
            .bytes,
        b"reestablished"
    );
    drop(handle);
    drop(tx);
    writer.await.expect("writer");
}

/// The detach-race cleanup in `subscribe_push` deletes a subscription it could
/// not register, and that delete is a `push_unsubscribe` like any other: it
/// must bump the push topology, and only once the provider call has finished.
/// The slot is gone from the engine by then, so the version is read off the
/// slot's own sender, held from before the detach.
///
/// Ablation: dropping the cleanup task's `TopologyBump` leaves the version one
/// short after the delete completes; bumping before the provider call instead
/// of across it moves the version while the delete is still parked.
#[tokio::test(start_paused = true)]
async fn the_detach_race_cleanup_bumps_the_push_topology_after_its_delete() {
    use crate::test_common::{PushLog, StubAccount, StubFactory};
    use bifrost_types::{AccountId, CursorScope, FolderId, PushCapability};

    async fn settle(mut done: impl FnMut() -> bool) {
        for _ in 0..10_000 {
            if done() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition never held");
    }

    let scopes = vec![CursorScope::Folder(FolderId("inbox".into()))];
    let log = Arc::new(PushLog::default());
    let mut caps = crate::test_common::caps();
    caps.push = PushCapability::Webhook;
    let account = Arc::new(StubAccount {
        caps,
        push_label: "first".to_owned(),
        push_log: Arc::clone(&log),
        push_lane_specs: StubAccount::registration_lanes(),
        ..StubAccount::new(scopes.clone())
    });
    let subscribe_gate = Arc::new(tokio::sync::Notify::new());
    *account.push_subscribe_park.lock().expect("park lock") =
        Some((0, Arc::clone(&subscribe_gate)));
    let unsubscribe_gate = Arc::new(tokio::sync::Notify::new());
    *account.push_unsubscribe_park.lock().expect("park lock") = Some(Arc::clone(&unsubscribe_gate));

    let id = AccountId("detach-race-topology".into());
    let engine = Arc::new(
        super::SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
            .build()
            .expect("engine"),
    );
    engine
        .attach(
            id.clone(),
            Arc::new(StubFactory::queue(vec![Arc::clone(&account)])),
        )
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("attached slot").value());
    let topology = slot.push_topology_tx.subscribe();

    let subscribing = {
        let engine = Arc::clone(&engine);
        let id = id.clone();
        let scopes = scopes.clone();
        tokio::spawn(async move { engine.subscribe_push(&id, &scopes).await })
    };
    settle(|| !log.subscribed().is_empty()).await;
    engine.detach(&id).await.expect("detach");
    let before = *topology.borrow();

    subscribe_gate.notify_one();
    settle(|| !log.unsubscribed().is_empty()).await;
    assert_eq!(
        *topology.borrow(),
        before.plus_for_test(1),
        "only the subscribe has bumped; the cleanup delete is still in flight"
    );

    unsubscribe_gate.notify_one();
    let outcome = subscribing.await.expect("subscribe task");
    assert!(
        matches!(outcome, Err(crate::Error::AccountNotAttached(_))),
        "{outcome:?}"
    );
    assert_eq!(log.unsubscribed().len(), 1);
    // The cleanup runs on the ask's own task, which the caller does not wait
    // for: it stopped waiting at its close budget, before detach completed.
    settle(|| *topology.borrow() == before.plus_for_test(2)).await;
    assert_eq!(
        *topology.borrow(),
        before.plus_for_test(2),
        "the cleanup delete bumps the topology once it completes"
    );
}

/// The orphan teardown timer bumps the push topology only for a delete the
/// provider confirmed. A refused retry changed nothing, and bumping on it
/// re-woke every push lane parked on a terminal refusal once per interval
/// while the orphan stood.
///
/// Ablation: restoring the bump around every attempt moves the version on the
/// refused retry.
#[tokio::test(start_paused = true)]
async fn the_orphan_timer_bumps_the_push_topology_only_after_a_confirmed_delete() {
    use crate::test_common::{PushLog, StubAccount, StubFactory};
    use bifrost_types::{AccountId, CursorScope, FolderId, PushCapability};
    use std::sync::atomic::AtomicUsize;

    async fn settle(mut done: impl FnMut() -> bool) {
        for _ in 0..10_000 {
            if done() {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("condition never held");
    }

    const INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);
    let scopes = vec![CursorScope::Folder(FolderId("inbox".into()))];
    let log = Arc::new(PushLog::default());
    let mut caps = crate::test_common::caps();
    caps.push = PushCapability::Webhook;
    let account = Arc::new(StubAccount {
        caps,
        push_label: "acct".to_owned(),
        push_log: Arc::clone(&log),
        push_lane_specs: StubAccount::registration_lanes(),
        // The consumer's teardown and the first timer retry are refused.
        push_unsubscribe_failures: AtomicUsize::new(2),
        ..StubAccount::new(scopes.clone())
    });
    let id = AccountId("orphan-timer-topology".into());
    let engine = super::SyncEngine::builder(Arc::new(crate::InMemoryCheckpointStore::new()))
        .config(crate::EngineConfig {
            push: crate::PushConfig {
                orphan_teardown_retry_interval: Some(INTERVAL),
            },
            ..crate::EngineConfig::default()
        })
        .build()
        .expect("engine");
    engine
        .attach(id.clone(), Arc::new(StubFactory::queue(vec![account])))
        .await
        .expect("attach");
    let slot = Arc::clone(engine.accounts.get(&id).expect("attached slot").value());
    let topology = slot.push_topology_tx.subscribe();
    engine
        .subscribe_push(&id, &scopes)
        .await
        .expect("consumer subscribes");
    engine
        .unsubscribe_push(&id)
        .await
        .expect_err("the provider refuses the consumer's teardown");
    let before = *topology.borrow();

    tokio::time::sleep(INTERVAL + std::time::Duration::from_secs(1)).await;
    settle(|| log.unsubscribed().len() == 2).await;
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        *topology.borrow(),
        before,
        "a refused timer delete must not wake parked push lanes"
    );

    tokio::time::sleep(INTERVAL).await;
    settle(|| log.unsubscribed().len() == 3).await;
    settle(|| *topology.borrow() == before.plus_for_test(1)).await;

    engine.detach(&id).await.expect("detach");
}

/// A refused acknowledgement must neither write its checkpoint nor release a
/// sibling scope's provisional cursor from rollback.
#[tokio::test]
async fn mismatched_ack_scopes_preserve_provisional_ownership_and_checkpoint_rows() {
    use bifrost_types::Checkpoint;

    for backfill in [false, true] {
        let (account, store, coverage, tx, writer, control) = writer_harness_observed();
        let provisional_cursor = change_cursor(b"provisional");
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::ReattachInsert {
            generation: crate::LaneGeneration::default(),
            attempt: crate::engine::ReattachAttempt::for_test(1),
            epoch: crate::cursor::LifecycleEpoch::for_test(0),
            cursor: provisional_cursor.clone(),
            lineage: None,
            birth_tag: None,
            done,
        })
        .await
        .expect("writer alive");
        wait.await.expect("writer answered").expect("insert");

        let checkpoint = if backfill {
            lane_page(&CursorScope::Account, "page:10:20", 5)
        } else {
            let mut cursor = change_cursor(b"wrong lane");
            cursor.scope = CursorScope::Account;
            Checkpoint::Change(cursor)
        };
        let publication = publish_a_page(&control, &coverage, &checkpoint);
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::Ack(crate::engine::writer::AckRequest {
            scope: provisional_cursor.scope.clone(),
            checkpoint: checkpoint.clone(),
            publication,
            admitted_whole: false,
            complete: Some(done),
        }))
        .await
        .expect("writer alive");
        assert!(
            matches!(
                wait.await.expect("writer answered"),
                Err(Error::AckRejected(crate::AckRejection::ScopeMismatch))
            ),
            "the scope mismatch must be refused"
        );
        match checkpoint {
            Checkpoint::Change(cursor) => {
                assert!(
                    store
                        .get_change_cursor(&account, &cursor.scope)
                        .await
                        .expect("read")
                        .is_none()
                );
            }
            Checkpoint::Backfill(checkpoint) => {
                assert!(
                    store
                        .get_backfill(&account, &checkpoint.scope)
                        .await
                        .expect("read")
                        .is_none()
                );
            }
            _ => unreachable!("test constructs only change and backfill checkpoints"),
        }

        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::ReattachAbort {
            attempt: crate::engine::ReattachAttempt::for_test(1),
            done,
        })
        .await
        .expect("writer alive");
        wait.await.expect("abort ran");
        assert!(
            store
                .get_change_cursor(&account, &provisional_cursor.scope)
                .await
                .expect("read")
                .is_none(),
            "a rejected ack must leave the provisional cursor owned by the abort"
        );
        drop(tx);
        writer.await.expect("writer stopped");
    }
}

#[test]
fn acknowledgement_scope_validation_rejects_a_mismatch() {
    let checkpoint = bifrost_types::Checkpoint::Change(change_cursor(b"checkpoint"));
    let result = super::writer::validate_ack_scope(&CursorScope::Account, &checkpoint);
    assert!(matches!(
        result,
        Err(Error::AckRejected(crate::AckRejection::ScopeMismatch))
    ));
}

// A refused rollback must leave the row condemned: either its own retried
// abort deletes it, or a later attempt's claim purges it and starts fresh.
// A later claim never takes the condemned row over and resumes it.
async fn failed_rollback_ownership_case(transfer: bool) {
    let inner = Arc::new(crate::cursor::InMemoryCheckpointStore::new());
    let store = Arc::new(GatedDeleteStore::new(Arc::clone(&inner)));
    let (account, _, tx, writer) =
        writer_harness_over(Arc::clone(&store) as Arc<DynCheckpointStore>);
    let handle = WriterHandle::new(tx.clone());
    handle
        .reattach_insert(
            crate::engine::ReattachAttempt::for_test(7),
            change_cursor(b"provisional"),
            None,
        )
        .await
        .expect("insert");
    store
        .fail_delete
        .store(true, std::sync::atomic::Ordering::SeqCst);
    handle
        .reattach_abort(crate::engine::ReattachAttempt::for_test(7))
        .await;
    assert!(
        inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_some()
    );
    if transfer {
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::GetChangeCursor {
            scope: email_scope(),
            claim_for: Some(crate::engine::writer::ReattachClaim::for_test(8)),
            done,
        })
        .await
        .expect("writer alive");
        // The failed abort condemned the row: a later attempt's claim never
        // takes it over. While the store keeps refusing the delete, the
        // claim's purge fails the read rather than resuming the row.
        assert!(wait.await.expect("answered").is_err());
        assert!(
            inner
                .get_change_cursor(&account, &email_scope())
                .await
                .expect("read")
                .is_some()
        );
    }
    store
        .fail_delete
        .store(false, std::sync::atomic::Ordering::SeqCst);
    store.release.add_permits(2);
    if transfer {
        // Once deletes land, the claim purges the condemned row first and
        // the later attempt starts fresh.
        let (done, wait) = oneshot::channel();
        tx.send(WriterRequest::GetChangeCursor {
            scope: email_scope(),
            claim_for: Some(crate::engine::writer::ReattachClaim::for_test(8)),
            done,
        })
        .await
        .expect("writer alive");
        assert!(wait.await.expect("answered").expect("read").is_none());
    } else {
        handle
            .reattach_abort(crate::engine::ReattachAttempt::for_test(7))
            .await;
    }
    assert!(
        inner
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_none()
    );
    drop(handle);
    drop(tx);
    writer.await.expect("writer");
}

#[tokio::test]
async fn a_failed_rollback_can_be_retried() {
    failed_rollback_ownership_case(false).await;
}

#[tokio::test]
async fn a_failed_rollback_is_purged_not_taken_over_by_a_later_claim() {
    failed_rollback_ownership_case(true).await;
}

// An idempotent acknowledgement takes the already-persisted branch, which
// wrote nothing and promotes nothing: even a byte-equal row stays abort-owned,
// so the attempt's abort (or a cutover verdict) still deletes it. Production
// cannot reach a provisional row under such a replay (see `Writer::ack`); the
// test seeds the corresponding receipt watermark directly.
#[tokio::test]
async fn an_already_persisted_change_ack_promotes_no_provisional_row() {
    let (account, store, coverage, tx, writer) = writer_harness();
    let generation = store
        .read_change_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let checkpoint = bifrost_types::Checkpoint::Change(change_cursor(b"acked"));
    let publication = register(
        &coverage,
        &checkpoint,
        crate::cursor::CoverageClaim {
            lane_generation: Some(generation),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(0),
        },
    );
    // Model an already-persisted receipt with its row missing. The engine
    // cannot reach that state normally, since resets also retire the receipt.
    coverage.abandon([publication.clone()]);
    coverage.settle_checkpoint(publication.clone(), &checkpoint);
    let handle = WriterHandle::new(tx.clone());
    handle
        .reattach_insert(
            crate::engine::ReattachAttempt::for_test(7),
            change_cursor(b"acked"),
            None,
        )
        .await
        .expect("insert");
    assert_eq!(
        ack(&tx, checkpoint, publication)
            .await
            .expect("duplicate ack"),
        crate::AckOutcome::Durable,
    );
    handle
        .reattach_abort(crate::engine::ReattachAttempt::for_test(7))
        .await;
    assert!(
        store
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .is_none(),
        "the replay promoted the attempt's row past its abort"
    );
    drop(handle);
    drop(tx);
    writer.await.expect("writer");
}

/// A replay answered `AlreadyPersisted` writes nothing about the replacement
/// cursor. The abort must still delete that cursor, or the next attach
/// resumes from a position no acknowledgement ever confirmed.
#[tokio::test]
async fn a_replayed_ack_does_not_promote_a_replacement_row() {
    let (account, store, coverage, tx, writer) = writer_harness();
    let generation = store
        .read_change_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let checkpoint = bifrost_types::Checkpoint::Change(change_cursor(b"acked"));
    let publication = register(
        &coverage,
        &checkpoint,
        crate::cursor::CoverageClaim {
            lane_generation: Some(generation),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(0),
        },
    );
    // Model an already-persisted receipt with its row missing. The engine
    // cannot reach that state normally, since resets also retire the receipt.
    coverage.abandon([publication.clone()]);
    coverage.settle_checkpoint(publication.clone(), &checkpoint);
    let handle = WriterHandle::new(tx.clone());
    handle
        .reattach_insert(
            crate::engine::ReattachAttempt::for_test(7),
            change_cursor(b"replacement"),
            None,
        )
        .await
        .expect("insert");
    assert_eq!(
        ack(&tx, checkpoint, publication)
            .await
            .expect("duplicate ack"),
        crate::AckOutcome::Durable,
    );
    handle
        .reattach_abort(crate::engine::ReattachAttempt::for_test(7))
        .await;
    assert_eq!(
        store
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read"),
        None,
        "the aborted replacement's cursor survived on a replay's word"
    );
    drop(handle);
    drop(tx);
    writer.await.expect("writer");
}

/// A prior attachment's change receipt, replayed after this attachment made a
/// later position durable, must not write its older position back. Over a
/// snapshot-diff provider the rewind hides a deletion: the consumer committed
/// the later snapshot, the server then deleted an object only that snapshot
/// holds, and a diff against the older one never reports it. The receipt's debt
/// still reaches the ledger: it can be the only record of a repair obligation.
#[tokio::test]
async fn a_prior_attachments_change_receipt_does_not_rewind_the_durable_cursor() {
    let older = bifrost_types::Checkpoint::Change(change_cursor(b"p1"));
    let previous = crate::cursor::PendingCoverage::new();
    // Stamped far above anything the fresh attachment's allocator starts at.
    let replayed = previous.register(
        older.clone(),
        crate::cursor::CoverageClaim::new(
            bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(email_scope()),
                vec![unrepresentable("unfetched")],
            ),
            crate::cursor::WalkGeneration::for_test(100),
        ),
    );

    let (account, store, coverage, tx, writer) = writer_harness();
    let generation = store
        .read_change_lane(&account, &email_scope())
        .await
        .expect("read authority")
        .generation;
    let newer = bifrost_types::Checkpoint::Change(change_cursor(b"p2"));
    let own = register(
        &coverage,
        &newer,
        crate::cursor::CoverageClaim {
            lane_generation: Some(generation),
            reports: Default::default(),
            generation: crate::cursor::WalkGeneration::for_test(0),
        },
    );
    assert_eq!(
        ack(&tx, newer, own).await.expect("own ack"),
        crate::AckOutcome::Durable,
    );
    assert_eq!(
        ack(&tx, older, replayed).await.expect("replay honoured"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::Unvouchable),
    );
    assert_eq!(
        store
            .get_change_cursor(&account, &email_scope())
            .await
            .expect("read")
            .expect("the later cursor stays")
            .server_state
            .bytes,
        b"p2",
        "a prior attachment's receipt rewound the durable cursor"
    );
    assert_eq!(
        store
            .get_ledger(&account)
            .await
            .expect("ledger read")
            .open_debt()
            .count(),
        1,
        "withholding the position must not forgive the receipt's debt"
    );
    assert!(
        coverage.next_generation() > crate::cursor::WalkGeneration::for_test(100),
        "a walk numbered below the imported debt could never discharge it"
    );
    drop(tx);
    writer.await.expect("writer");
}

#[tokio::test]
async fn imported_change_debt_reopens_a_settled_backfill() {
    let (account, store, coverage, tx, writer, control) = writer_harness_observed();
    let scope = email_scope();
    let completion =
        backfill_checkpoint_at(crate::backfill::partitioner::completion_partition(), 99);
    let sentinel = publish_a_marker(
        &coverage,
        &completion,
        coverage.undelivered_watermark(&scope),
    );
    assert_eq!(
        ack(&tx, completion.clone(), sentinel)
            .await
            .expect("marker ack"),
        crate::AckOutcome::Durable,
    );
    let cursors = crate::cursor::CursorRegistry::new();
    cursors.put(change_cursor(b"current"));
    let live = cursors.all_scope_incarnations();
    let key = live[0].clone();
    let mut scan = crate::backfill::scan::BackfillScan::default();
    scan.begin_walk(&key, &coverage);
    scan.settled(key);
    let now = tokio::time::Instant::now();
    let no_fusion = std::collections::HashSet::new();
    assert!(
        scan.select(live.clone(), &no_fusion, now, &coverage)
            .is_empty()
    );

    let previous = crate::cursor::PendingCoverage::new();
    let checkpoint = bifrost_types::Checkpoint::Change(change_cursor(b"previous"));
    let receipt = register(&previous, &checkpoint, degraded_claim("missing"));
    assert_eq!(
        ack(&tx, checkpoint, receipt).await.expect("foreign ack"),
        crate::AckOutcome::Withheld(crate::CompletionRefusal::Unvouchable),
    );
    assert_eq!(scan.select(live.clone(), &no_fusion, now, &coverage), live);
    assert!(
        !control
            .durable_snapshot()
            .checkpoints()
            .contains(&completion)
    );
    let fusion_owned = std::collections::HashSet::from([scope.clone()]);
    let mut first_scan = crate::backfill::scan::BackfillScan::default();
    assert_eq!(
        first_scan.select(live.clone(), &fusion_owned, now, &coverage),
        live,
    );
    first_scan.begin_walk(&live[0], &coverage);
    assert!(first_scan.restarts_from_scratch(&live[0]));

    let ledger = store.get_ledger(&account).await.expect("ledger read");
    assert!(!ledger.completion_permitted(&scope));
    assert!(ledger.purge_owed(&scope, crate::PurgeLane::Backfill));
    let handle = WriterHandle::new(tx.clone());
    assert!(
        handle
            .read_backfill_lane(scope)
            .await
            .expect("resume read")
            .checkpoint
            .is_none()
    );

    drop(handle);
    drop(tx);
    writer.await.expect("writer exits");
}

#[tokio::test]
async fn departed_writer_is_shutdown_for_reads_and_writes() {
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    drop(rx);
    let writer = super::writer::WriterHandle::new(tx);
    assert!(matches!(
        writer.get_change_cursor(CursorScope::Account, None).await,
        Err(Error::ShuttingDown)
    ));
    assert!(matches!(
        writer.reset_scope_for_restart(CursorScope::Account).await,
        Err(Error::ShuttingDown)
    ));
    assert!(matches!(
        writer
            .reattach_commit(
                crate::engine::ReattachAttempt::for_test(0),
                std::collections::HashSet::new(),
            )
            .await,
        Err(Error::ShuttingDown)
    ));
}

#[tokio::test]
async fn writer_reply_loss_is_shutdown_but_store_refusal_stays_intact() {
    for lose_reply in [true, false] {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        let task = tokio::spawn(async move {
            let Some(WriterRequest::GetChangeCursor { done, .. }) = rx.recv().await else {
                panic!("expected cursor read");
            };
            if !lose_reply {
                let _ = done.send(Err(Error::Other("store refused".into())));
            }
        });
        let result = WriterHandle::new(tx)
            .get_change_cursor(CursorScope::Account, None)
            .await;
        if lose_reply {
            assert!(matches!(result, Err(Error::ShuttingDown)));
        } else {
            assert!(matches!(result, Err(Error::Other(message)) if message == "store refused"));
        }
        task.await.expect("writer task");
    }
}

// Model detach being descheduled after its drain and before queue admission.
// Queue order is explicit, so this needs neither scheduling luck nor a timer.
#[tokio::test]
async fn drained_discards_cannot_delete_post_reset_backfill() {
    for account_reset in [false, true] {
        for drain_before_reset in [false, true] {
            let (account, store, coverage, tx, task, _control) = writer_harness_observed();
            let writer = WriterHandle::new(tx.clone());
            let scope = CursorScope::Account;
            coverage.note_undelivered(&scope, 1);
            let mut requests = if drain_before_reset {
                coverage.take_backfill_discards()
            } else {
                Vec::new()
            };
            if account_reset {
                writer
                    .reset_account_for_schema_recovery()
                    .await
                    .expect("account reset");
            } else {
                writer
                    .reset_scope_for_restart(scope.clone())
                    .await
                    .expect("scope reset");
            }
            if !drain_before_reset {
                requests = coverage.take_backfill_discards();
            }
            let bifrost_types::Checkpoint::Backfill(checkpoint) =
                lane_page(&scope, "replacement", 7)
            else {
                unreachable!("backfill fixture");
            };
            let (permit, _) = writer
                .issue_backfill_permit(scope.clone())
                .await
                .expect("permit");
            let _ = writer
                .persist_backfill(permit, checkpoint.clone())
                .await
                .expect("replacement progress");
            for request in requests {
                writer
                    .enqueue_discard(request)
                    .await
                    .expect("enqueue")
                    .await
                    .expect("reply")
                    .expect("stale discard is harmless");
            }
            assert_eq!(
                store.get_backfill(&account, &scope).await.expect("read"),
                Some(checkpoint)
            );

            // An unrelated reset must not suppress a current loss on this scope.
            coverage.note_undelivered(&scope, 1);
            let request = coverage
                .outstanding_backfill_discards()
                .pop()
                .expect("current loss");
            writer
                .reset_scope_for_restart(email_scope())
                .await
                .expect("sibling reset");
            writer
                .enqueue_discard(request)
                .await
                .expect("enqueue current")
                .await
                .expect("reply")
                .expect("current discard applies");
            assert!(
                store
                    .get_backfill(&account, &scope)
                    .await
                    .expect("read")
                    .is_none()
            );
            drop(writer);
            drop(tx);
            task.await.expect("writer exits");
        }
    }
}

#[tokio::test]
async fn drained_discard_from_an_old_attachment_cannot_delete_new_attachment_progress() {
    let (account, store, coverage, tx, task, control) = writer_harness_observed();
    let scope = CursorScope::Account;
    coverage.note_undelivered(&scope, 1);
    let request = coverage.take_backfill_discards().pop().expect("old loss");
    drop(tx);
    task.await
        .expect("old writer exits before lifecycle reservation releases");
    drop(control);

    // Reuse the account and durable store, with a fresh attachment's ledger.
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _b) = tokio::sync::watch::channel(None);
    let control = crate::control::SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let (tx, rx) = mpsc::channel(8);
    let task = tokio::spawn(ack_writer(
        account.clone(),
        Arc::clone(&store) as Arc<DynCheckpointStore>,
        control,
        coverage,
        rx,
    ));
    let writer = WriterHandle::new(tx);
    let bifrost_types::Checkpoint::Backfill(checkpoint) = lane_page(&scope, "new attachment", 9)
    else {
        unreachable!("backfill fixture");
    };
    let (permit, _) = writer
        .issue_backfill_permit(scope.clone())
        .await
        .expect("permit");
    let _ = writer
        .persist_backfill(permit, checkpoint.clone())
        .await
        .expect("new progress");
    writer
        .enqueue_discard(request)
        .await
        .expect("enqueue old request")
        .await
        .expect("reply")
        .expect("foreign discard ignored");
    assert_eq!(
        store.get_backfill(&account, &scope).await.expect("read"),
        Some(checkpoint)
    );
    drop(writer);
    task.await.expect("new writer exits");
}

// Exercise the orchestrator's actual send helper with queue admission blocked.
// Reset and replacement writes are explicitly ordered before forwarding the
// captured request to the real writer, without sockets, sleeps or scheduler luck.
#[tokio::test]
async fn orchestrator_discard_keeps_its_walk_fence_across_queue_admission() {
    for account_reset in [false, true] {
        for decide_after_reset in [false, true] {
            let (account, store, coverage, tx, task, control) = writer_harness_observed();
            let writer = WriterHandle::new(tx.clone());
            let scope = email_scope();
            let walk_fence = coverage.scope_fence(&scope);
            coverage.note_undelivered(&scope, 1);
            let before = coverage.backfill_discard_for_walk(&scope, walk_fence);
            if decide_after_reset {
                if account_reset {
                    writer
                        .reset_account_for_schema_recovery()
                        .await
                        .expect("account reset");
                } else {
                    writer
                        .reset_scope_for_restart(scope.clone())
                        .await
                        .expect("scope reset");
                }
            }
            // A parked walk can notice loss only after reset. Stamping must use
            // its saved fence, never the coverage owner's current fence.
            let request = if decide_after_reset {
                coverage.backfill_discard_for_walk(&scope, walk_fence)
            } else {
                before
            };
            let (queued_tx, mut queued_rx) = mpsc::channel(1);
            let (done, _reply) = oneshot::channel();
            queued_tx
                .send(WriterRequest::GetLedger { done })
                .await
                .expect("fill queue");
            let queued_writer = WriterHandle::new(queued_tx);
            let mut discard = Box::pin(super::backfill::discard_backfill_progress(
                &queued_writer,
                &account,
                request,
            ));
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(discard.as_mut(), cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            if !decide_after_reset {
                if account_reset {
                    writer
                        .reset_account_for_schema_recovery()
                        .await
                        .expect("account reset");
                } else {
                    writer
                        .reset_scope_for_restart(scope.clone())
                        .await
                        .expect("scope reset");
                }
            }

            let generation = writer
                .read_backfill_lane(scope.clone())
                .await
                .expect("read replacement authority")
                .generation;
            let checkpoint = lane_page(&scope, "replacement", 11);
            let publication = publish_versioned_page(&control, &coverage, &checkpoint, generation);
            let _ = ack(&tx, checkpoint.clone(), publication)
                .await
                .expect("replacement ack");
            let pending_checkpoint = lane_page(&scope, "replacement-next", 12);
            let pending_publication =
                publish_versioned_page(&control, &coverage, &pending_checkpoint, generation);
            coverage.note_undelivered(&scope, 1);
            queued_rx.recv().await.expect("remove queue filler");
            // Poll once to admit the request; it then waits for the writer reply.
            std::future::poll_fn(|cx| {
                assert!(std::future::Future::poll(discard.as_mut(), cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            tx.send(queued_rx.recv().await.expect("orchestrator request"))
                .await
                .expect("forward to writer");
            assert_eq!(
                discard.await,
                super::backfill::DiscardOutcome::Stale,
                "a stale request deletes nothing and says so, so the walk it was made for \
                 does not start as if it had"
            );
            let bifrost_types::Checkpoint::Backfill(expected) = checkpoint else {
                unreachable!("backfill fixture");
            };
            assert_eq!(
                store.get_backfill(&account, &scope).await.expect("read"),
                Some(expected)
            );
            assert!(
                coverage.take_backfill_discard(&scope),
                "stale reply must retain the new loss"
            );
            // The stale request must not invalidate the replacement publication.
            assert_eq!(
                ack(&tx, pending_checkpoint, pending_publication)
                    .await
                    .expect("replacement remains acknowledgeable"),
                crate::AckOutcome::Durable
            );
            drop(queued_writer);
            drop(writer);
            drop(tx);
            task.await.expect("writer exits");
        }
    }
}

#[tokio::test]
async fn current_orchestrator_discard_survives_a_sibling_reset_and_settles_its_loss() {
    let (account, store, coverage, tx, task, control) = writer_harness_observed();
    let writer = WriterHandle::new(tx.clone());
    let scope = email_scope();
    let checkpoint = lane_page(&scope, "current", 4);
    let generation = store
        .read_backfill_lane(&account, &scope)
        .await
        .expect("read authority")
        .generation;
    let publication = publish_versioned_page(&control, &coverage, &checkpoint, generation);
    let _ = ack(&tx, checkpoint, publication).await.expect("page ack");
    coverage.note_undelivered(&scope, 1);
    let request = coverage.backfill_discard_for_walk(&scope, coverage.scope_fence(&scope));
    writer
        .reset_scope_for_restart(CursorScope::Account)
        .await
        .expect("sibling reset");
    assert!(matches!(
        super::backfill::discard_backfill_progress(&writer, &account, request).await,
        super::backfill::DiscardOutcome::Deleted(_)
    ));
    assert!(
        store
            .get_backfill(&account, &scope)
            .await
            .expect("read")
            .is_none()
    );
    assert!(
        !coverage.take_backfill_discard(&scope),
        "successful current deletion settles loss"
    );
    drop(writer);
    drop(tx);
    task.await.expect("writer exits");
}

#[tokio::test]
async fn discard_retains_loss_recorded_during_final_ledger_write() {
    let account = bifrost_types::AccountId("discard-window".into());
    let scope = email_scope();
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let gate = Arc::new(GatedDeleteStore::new(Arc::new(
        crate::cursor::InMemoryCheckpointStore::new(),
    )));
    gate.gate_backfill
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let store: Arc<DynCheckpointStore> = Arc::clone(&gate) as Arc<DynCheckpointStore>;
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _b) = tokio::sync::watch::channel(None);
    let control = crate::control::SyncControl::new_with_publications(
        account.clone(),
        boundary,
        priority,
        bandwidth,
        Arc::clone(&coverage),
    );
    let (tx, rx) = mpsc::channel(16);
    let writer = tokio::spawn(ack_writer(
        account.clone(),
        store,
        control,
        Arc::clone(&coverage),
        rx,
    ));
    coverage.note_undelivered(&scope, 1);
    let handle = WriterHandle::new(tx);
    let request = coverage.backfill_discard_for_walk(&scope, coverage.scope_fence(&scope));
    let discard = async {
        handle
            .enqueue_discard(request)
            .await
            .unwrap()
            .await
            .unwrap()
    };
    let loss = async {
        gate.entered.acquire().await.unwrap().forget();
        // Give pass two real debt, forcing its final ledger write to yield.
        register(
            &coverage,
            &lane_page(&scope, "page:10:20", 1),
            degraded_claim("during-delete"),
        );
        gate.gate_ledger
            .store(true, std::sync::atomic::Ordering::SeqCst);
        gate.release.add_permits(1);
        gate.entered.acquire().await.unwrap().forget();
        let token = register(
            &coverage,
            &lane_page(&scope, "page:20:30", 1),
            degraded_claim("during-ledger"),
        );
        coverage.note_undelivered_publication(&token);
        gate.release.add_permits(1);
    };
    let (result, ()) = tokio::join!(discard, loss);
    result.unwrap();
    assert!(
        coverage.take_backfill_discard(&scope),
        "the new loss still needs replay"
    );
    drop(handle);
    writer.await.unwrap();
}

/// Displacement is terminal even when an old caller keeps the writer handle.
#[tokio::test]
async fn a_fenced_writer_shuts_down_after_refusal() {
    let (account, store, _coverage, tx, task) = writer_harness();
    let writer = WriterHandle::new(tx);
    writer
        .persist_established(change_cursor(b"before"))
        .await
        .expect("old writer owns store");
    let successor = store
        .claim_attachment(&account)
        .await
        .expect("successor claim");

    assert!(matches!(
        writer.persist_established(change_cursor(b"stale")).await,
        Err(Error::AttachmentFenced(id)) if id == account
    ));
    assert!(matches!(
        writer.get_backfill(email_scope()).await,
        Err(Error::ShuttingDown)
    ));
    task.await
        .expect("displaced writer exits with a live handle");
    store
        .put_change_cursor(&account, successor, change_cursor(b"successor"))
        .await
        .expect("the old writer never reclaims");
}

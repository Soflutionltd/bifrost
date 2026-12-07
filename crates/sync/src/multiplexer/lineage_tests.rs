//! Scope lineage through the real writer: what a renumbered folder's
//! establishment announces, what it retires durably, and which old writes it
//! refuses afterwards. See `crate::cursor::lineage`.

use super::*;
use crate::cursor::lineage::LineageGate;
use crate::cursor::{
    CheckpointStore, InMemoryCheckpointStore, LineageBegin, LineageId, ScopeLineage,
};
use bifrost_types::{
    BackfillCheckpoint, ChangeCursor, IdentityGeneration, InventoryEvent, MembershipScope,
};

const G: u8 = b'G';
const H: u8 = b'H';

fn scope() -> CursorScope {
    CursorScope::Folder(bifrost_types::FolderId("inbox".into()))
}

fn generation(tag: u8) -> IdentityGeneration {
    IdentityGeneration(vec![tag])
}

/// A cursor whose first byte names its generation, as `classify` reads it.
fn cursor(state: &[u8]) -> ChangeCursor {
    crate::test_common::cursor_for(&scope(), state)
}

fn classify(cursor: &ChangeCursor) -> Option<IdentityGeneration> {
    cursor
        .server_state
        .bytes
        .first()
        .map(|tag| IdentityGeneration(vec![*tag]))
}

fn completion_row() -> BackfillCheckpoint {
    BackfillCheckpoint {
        scope: scope(),
        partition: crate::backfill::marker::BackfillKey::Complete.encode(),
        progress_marker: None,
        progress: bifrost_types::BackfillProgress {
            items_done: 3,
            items_estimated: None,
        },
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    }
}

/// A walk of an empty folder whose selection is `tag`, ending at `done`.
fn empty_walk(tag: u8, done: &[u8]) -> bifrost_types::AccountStream<InventoryEvent> {
    let mut completion = bifrost_types::InventoryCompletion::complete(
        bifrost_types::CoverageDomain::full(scope()),
        Some(Checkpoint::Change(cursor(done))),
        bifrost_types::PartitionEnd::Exhausted,
    );
    completion.identity = Some(generation(tag));
    Box::pin(futures::stream::iter(vec![InventoryEvent::Done(
        completion,
    )]))
}

struct Harness {
    account: bifrost_types::AccountId,
    fence: crate::AttachmentFence,
    store: Arc<InMemoryCheckpointStore>,
    coverage: Arc<crate::cursor::PendingCoverage>,
    control: SyncControl,
    delivery: Arc<ChangeDelivery>,
    writer: crate::engine::writer::WriterHandle,
    receiver: crate::delivery::ChangesReceiver,
    _views: (
        crate::cancel::BoundaryView,
        tokio::sync::watch::Receiver<bifrost_types::Priority>,
        tokio::sync::watch::Receiver<Option<bifrost_types::BandwidthCap>>,
    ),
}

impl Harness {
    /// A store holding the G-era rows a consumer could have built on: lineage
    /// L1 at G, a G cursor and a completed backfill.
    async fn seeded() -> (Self, ScopeLineage) {
        Self::seeded_with_capacity(64).await
    }

    async fn seeded_with_capacity(capacity: usize) -> (Self, ScopeLineage) {
        let account = bifrost_types::AccountId("lineage".into());
        let store = Arc::new(InMemoryCheckpointStore::new());
        let l1 = ScopeLineage {
            id: LineageId::mint(),
            generation: generation(G),
        };
        let fence = store
            .claim_attachment(&account)
            .await
            .expect("claim seed ownership");
        store
            .begin_scope_lineage(
                &account,
                fence,
                LineageBegin {
                    expected_change_row: None,
                    expected_generations: None,
                    scope: scope(),
                    lineage: l1.clone(),
                    delete_change_cursor: false,
                },
                crate::cursor::DebtLedger::default(),
            )
            .await
            .expect("seed lineage");
        store
            .put_change_cursor(&account, fence, cursor(b"G1"))
            .await
            .expect("seed cursor");
        store
            .put_backfill(&account, fence, completion_row())
            .await
            .expect("seed completion");
        (Self::over(account, store, capacity).await, l1)
    }

    async fn over(
        account: bifrost_types::AccountId,
        store: Arc<InMemoryCheckpointStore>,
        capacity: usize,
    ) -> Self {
        let coverage = Arc::new(crate::cursor::PendingCoverage::new());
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
        let dyn_store: Arc<crate::cursor::DynCheckpointStore> =
            Arc::<InMemoryCheckpointStore>::clone(&store);
        let fence = store
            .claim_attachment(&account)
            .await
            .expect("claim writer");
        tokio::spawn(crate::engine::writer::ack_writer(
            account.clone(),
            crate::engine::writer::FencedStore::new(dyn_store, fence),
            control.clone(),
            Arc::clone(&coverage),
            rx,
        ));
        let (broadcast, _) = tokio::sync::broadcast::channel(64);
        let delivery = Arc::new(ChangeDelivery::with_numbered_capacity(broadcast, capacity));
        let receiver = delivery.subscribe(Some(control.clone()), Arc::clone(&coverage));
        Self {
            account,
            fence,
            store,
            coverage,
            control,
            delivery,
            writer: crate::engine::writer::WriterHandle::new(tx),
            receiver,
            _views: (view, p, b),
        }
    }

    async fn fusion(&self) -> InventoryFusion {
        let lane = self
            .store
            .read_change_lane(&self.account, &scope())
            .await
            .unwrap();
        InventoryFusion {
            expected_fence: self.coverage.scope_fence(&scope()),
            cursors: Arc::new(CursorRegistry::new()),
            publisher: crate::delivery::PagePublisher::new(
                Arc::clone(&self.delivery),
                self.control.clone(),
                self.writer.clone(),
                tokio_util::sync::CancellationToken::new(),
            ),
            generation: self.coverage.next_generation(),
            lane_generations: lane.generations(),
            adopted: std::sync::Mutex::new(None),
        }
    }

    /// A live G publication of the current lineage, as a consumer would hold
    /// its token: registered against the mirrored lineage.
    async fn live_receipt(&self, state: &[u8]) -> crate::cursor::AckToken {
        self.writer
            .load_lineage(scope())
            .await
            .expect("lineage read");
        self.control
            .publish_live_checkpoint(
                Checkpoint::Change(cursor(state)),
                self.coverage.scope_fence(&scope()),
                &crate::cursor::coverage::LineageClaim::Announcing(Some(generation(G))),
                None,
                None,
            )
            .expect("current lineage admits the live publication")
    }

    fn drain(&mut self) -> Vec<MultiplexerEvent> {
        let mut events = Vec::new();
        while let Ok(event) = self.receiver.try_recv() {
            events.push(event);
        }
        events
    }

    async fn lineage(&self) -> Option<ScopeLineage> {
        self.store
            .get_scope_lineage(&self.account, &scope())
            .await
            .expect("lineage read")
    }
}

fn announced(event: &MultiplexerEvent) -> Option<IdentityGeneration> {
    let SyncEvent::Batch(batch) = event.event.as_ref() else {
        return None;
    };
    match batch.items.first() {
        Some(bifrost_types::Change::MembershipGeneration(announcement)) => {
            assert_eq!(
                announcement.membership,
                MembershipScope::Folder(bifrost_types::FolderId("inbox".into()))
            );
            Some(announcement.generation.clone())
        }
        _ => None,
    }
}

/// G holding A, then an authoritative walk finds the folder EMPTY at H. The
/// walk publishes nothing but its completion, so the announcement must ride a
/// page of its own: the consumer learns H, and through it that A is gone. The
/// begin is durable before that page: the G cursor and G-era completion are
/// deleted with the lineage write, and the H checkpoint then lands normally.
/// A G receipt the consumer held from before - replayed across a restart
/// through the token wire - is refused and restores nothing.
#[tokio::test]
async fn an_empty_renumbered_folder_announces_its_generation_and_retires_the_old_lineage() {
    let (mut h, l1) = Harness::seeded_with_capacity(1).await;
    let held = h.live_receipt(b"G2").await;
    let keys = crate::cursor::AckKeyring::single(crate::cursor::AckKey::new(1, [7; 32]));
    let persisted = crate::cursor::encode_ack_token(&held, &keys);

    let outcome = h
        .fusion()
        .await
        .run_stream(scope(), empty_walk(H, b"H1"))
        .await
        .expect("walk");
    assert!(matches!(outcome, FusionOutcome::Established), "{outcome:?}");

    let events = h.drain();
    assert_eq!(
        announced(&events[0]),
        Some(generation(H)),
        "the empty walk announces H before its checkpoint: {events:?}"
    );
    let done = events
        .iter()
        .find(|event| matches!(event.event.as_ref(), SyncEvent::Done(Some(_))))
        .expect("terminal checkpoint published")
        .clone();

    let lineage = h.lineage().await.expect("a lineage");
    assert_eq!(lineage.generation, generation(H));
    assert_ne!(lineage.id, l1.id);
    assert!(
        h.store
            .get_change_cursor(&h.account, &scope())
            .await
            .unwrap()
            .is_none(),
        "the G cursor went with the begin"
    );
    assert!(
        h.store
            .get_backfill(&h.account, &scope())
            .await
            .unwrap()
            .is_none(),
        "a completion proved at G does not cover H"
    );

    // The consumer replays the G receipt it stored before the restart.
    let replayed = crate::cursor::decode_ack_token(&persisted, &keys).expect("token");
    assert!(matches!(
        h.writer.ack(replayed).await,
        Err(Error::AckRejected(crate::AckRejection::RetiredLineage))
    ));
    assert!(
        h.store
            .get_change_cursor(&h.account, &scope())
            .await
            .unwrap()
            .is_none(),
        "a retired lineage's position must not come back"
    );

    // The H checkpoint is an ordinary acknowledgement.
    assert_eq!(
        h.writer
            .ack(done.ack_token().expect("token").clone())
            .await
            .expect("H checkpoint lands"),
        crate::AckOutcome::Durable
    );
    assert_eq!(
        h.store
            .get_change_cursor(&h.account, &scope())
            .await
            .unwrap(),
        Some(cursor(b"H1"))
    );
}

#[tokio::test]
async fn ckpt_fusion_deleting_begin_compares_both_classified_lanes() {
    for lane in crate::PurgeLane::ALL {
        let (mut h, original) = Harness::seeded().await;
        let fusion = h.fusion().await;
        assert!(
            h.store
                .retire_lane(
                    &h.account,
                    h.fence,
                    &scope(),
                    lane,
                    crate::RetireExpect::Current
                )
                .await
                .expect("retire one lane without moving the coverage fence")
        );
        let outcome = fusion
            .run_stream(scope(), empty_walk(H, b"H1"))
            .await
            .expect("walk");
        // The store's refusal of the classified generations, under the fence
        // the begin minted, is a stale read: the walk still owns the scope and
        // its owner reads the lane again, rather than losing the walk.
        assert!(
            matches!(outcome, FusionOutcome::Deferred),
            "{lane:?}: {outcome:?}"
        );
        assert_eq!(
            fusion.adopted_fence(),
            Some(h.coverage.scope_fence(&scope())),
            "{lane:?}: the owner keeps the fence its begin minted"
        );
        assert_eq!(h.lineage().await, Some(original));
        assert!(h.drain().iter().all(|event| event.ack_token().is_none()));
    }
}

#[tokio::test]
async fn ckpt_fusion_pages_and_done_use_the_adopted_change_lane() {
    let (mut h, _) = Harness::seeded().await;
    let fusion = h.fusion().await;
    let mut page = bifrost_types::InventoryBatch::try_new(
        Vec::new(),
        bifrost_types::PageBoundary::Page,
        std::time::Duration::ZERO,
        0,
        Some(Checkpoint::Change(cursor(b"H1"))),
        bifrost_types::InventoryCoverageReport::complete(bifrost_types::CoverageDomain::full(
            scope(),
        )),
    )
    .expect("page");
    page.identity = Some(generation(H));
    let stream =
        futures::stream::once(async { InventoryEvent::Batch(page) }).chain(empty_walk(H, b"H2"));
    let outcome = fusion
        .run_stream(scope(), Box::pin(stream))
        .await
        .expect("walk");
    assert!(matches!(outcome, FusionOutcome::Established), "{outcome:?}");

    let current = h
        .store
        .read_change_lane(&h.account, &scope())
        .await
        .unwrap()
        .generation;
    assert_ne!(current, fusion.lane_generations.change);
    let receipts: Vec<_> = h
        .drain()
        .into_iter()
        .filter_map(|event| event.ack_token().cloned())
        .collect();
    assert_eq!(receipts.len(), 2, "page and terminal receipts");
    for receipt in &receipts {
        assert_eq!(receipt.1.claim.lane_generation, Some(current));
    }

    assert!(
        h.store
            .retire_lane(
                &h.account,
                h.fence,
                &scope(),
                crate::PurgeLane::Change,
                crate::RetireExpect::Current
            )
            .await
            .expect("retire the change lane without moving the coverage fence")
    );
    let terminal = receipts.into_iter().last().unwrap();
    let result = h.writer.ack(terminal).await;
    assert!(
        matches!(&result, Err(Error::AckStore(error)) if matches!(**error, Error::Superseded)),
        "{result:?}"
    );
    assert!(
        h.store
            .get_change_cursor(&h.account, &scope())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn ckpt_live_drive_keeps_fusion_authority_through_cutover() {
    let (mut h, _) = Harness::seeded().await;
    let fusion = h.fusion().await;
    let outcome = fusion
        .run_stream(scope(), empty_walk(H, b"H1"))
        .await
        .expect("walk");
    assert!(matches!(outcome, FusionOutcome::Established));
    h.drain();

    // Cutover overlays the live cursor and its authority as one entry.
    let replacement = CursorRegistry::new();
    replacement.put_registered(crate::cursor::RegisteredCursor {
        cursor: cursor(b"H1"),
        lane_generation: Some(fusion.lane_generations.change),
        chain: None,
        continuity_lost: false,
    });
    fusion
        .cursors
        .replace_topology_preserving_cursors(&replacement);

    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    account.changes_hook = Some(Arc::new(|_| {
        vec![SyncEvent::Done(Some(Checkpoint::Change(cursor(b"H2"))))]
    }));
    let (_boundary, view) = crate::cancel::Boundary::new();
    for input in [b"H1", b"H2"] {
        crate::multiplexer::changes::drive_changes_stream(
            &account,
            scope(),
            cursor(input),
            Arc::clone(&fusion.cursors),
            Arc::clone(&h.delivery),
            view.clone(),
            h.control.clone(),
            fusion.cursors.drive_generation(&scope()),
        )
        .await
        .expect("live drive");
    }
    let receipt = h
        .drain()
        .into_iter()
        .rev()
        .find_map(|event| event.ack_token().cloned())
        .expect("live receipt");
    let current = h
        .store
        .read_change_lane(&h.account, &scope())
        .await
        .unwrap();
    assert_ne!(current.generation, fusion.lane_generations.change);
    assert_eq!(receipt.1.claim.lane_generation, Some(current.generation));

    h.store
        .retire_lane(
            &h.account,
            h.fence,
            &scope(),
            crate::PurgeLane::Change,
            crate::RetireExpect::Generation(current.generation),
        )
        .await
        .expect("retire change lane");
    let result = h.writer.ack(receipt).await;
    assert!(
        matches!(&result, Err(Error::AckStore(error)) if matches!(**error, Error::Superseded)),
        "{result:?}"
    );
}

/// A walk that finds the generation the lineage already names is a
/// same-identity repair: nothing begins, the lineage id and the completed
/// backfill survive, and the announcement repeats G, which sweeps nothing.
#[tokio::test]
async fn a_same_generation_repair_keeps_the_lineage_and_its_rows() {
    let (mut h, l1) = Harness::seeded().await;
    let outcome = h
        .fusion()
        .await
        .run_stream(scope(), empty_walk(G, b"G5"))
        .await
        .expect("walk");
    assert!(matches!(outcome, FusionOutcome::Established), "{outcome:?}");
    assert_eq!(announced(&h.drain()[0]), Some(generation(G)));
    assert_eq!(h.lineage().await, Some(l1));
    assert_eq!(
        h.store.get_backfill(&h.account, &scope()).await.unwrap(),
        Some(completion_row())
    );
}

/// G -> H -> G. The returning G is a NEW lineage: the original G receipt and a
/// reattach's delayed insert of a G cursor, both made under the first G
/// lineage, are refused, though their generation matches the current one.
/// Equality of generations is not continuity: H swept the consumer's G rows.
#[tokio::test]
async fn a_return_to_an_earlier_generation_does_not_revive_its_writes() {
    let (h, l1) = Harness::seeded().await;
    let held = h.live_receipt(b"G2").await;
    for (tag, done) in [(H, b"H1"), (G, b"G9")] {
        let outcome = h
            .fusion()
            .await
            .run_stream(scope(), empty_walk(tag, done))
            .await
            .expect("walk");
        assert!(matches!(outcome, FusionOutcome::Established), "{outcome:?}");
    }
    let l3 = h.lineage().await.expect("lineage");
    assert_eq!(l3.generation, generation(G));
    assert_ne!(l3.id, l1.id);

    assert!(matches!(
        h.writer.ack(held).await,
        Err(Error::AckRejected(crate::AckRejection::RetiredLineage))
    ));
    assert!(matches!(
        h.writer
            .reattach_insert(
                crate::engine::ReattachAttempt::for_test(3),
                cursor(b"G2"),
                Some(l1.id),
            )
            .await,
        Err(Error::Superseded)
    ));
    assert!(
        h.store
            .get_change_cursor(&h.account, &scope())
            .await
            .unwrap()
            .is_none()
    );
}

/// A walk resumed from an acknowledged position walked only the suffix after
/// it, while its completion report names the whole scope, so its terminal
/// claim records debt and no proof; the same completion from a walk that
/// started at the beginning proves.
///
/// Ablation: dropping the `resumed` check makes the resumed walk prove.
#[tokio::test]
async fn a_resumed_walk_proves_nothing() {
    for resumed in [None, Some(cursor(b"G2"))] {
        let (mut h, _) = Harness::seeded().await;
        let mut account = crate::test_common::StubAccount::new(vec![scope()]);
        account.cursor_identity = Some(classify);
        h.fusion()
            .await
            .run_stream_with(
                Some(&account),
                scope(),
                empty_walk(G, b"G3"),
                resumed.as_ref(),
            )
            .await
            .expect("walk");
        let token = h
            .drain()
            .iter()
            .rev()
            .find_map(|event| event.ack_token().cloned())
            .expect("the completion carries a token");
        let crate::cursor::ClaimLookup::Apply(claim) = h.coverage.claim(token) else {
            panic!("the completion's claim is outstanding");
        };
        assert_eq!(claim.proves(), resumed.is_none(), "resumed: {resumed:?}");
    }
}

/// A barrier on a resumed walk's first report still names the acknowledged
/// prefix the walk was admitted from; a fresh walk's names nothing.
///
/// Ablation: starting fusion's walk from `InventoryWalk::default()` records
/// `None` for the resumed walk too.
#[tokio::test]
async fn a_resumed_walks_first_barrier_records_its_resume_position() {
    for resumed in [None, Some(cursor(b"G2"))] {
        let (h, _) = Harness::seeded().await;
        let mut account = crate::test_common::StubAccount::new(vec![scope()]);
        account.cursor_identity = Some(classify);
        let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
            bifrost_types::RequestCause::Malformed {
                detail: bifrost_types::DiagnosticText::support_only("barrier"),
            },
        ))
        .try_build()
        .expect("valid error");
        let coverage = bifrost_types::InventoryCoverageReport::degraded(
            bifrost_types::CoverageDomain::full(scope()),
            vec![bifrost_types::InventoryObligation::Region {
                key: bifrost_types::ObligationKey(b"blocked-page".to_vec()),
                failure_label: "unidentifiable-value".into(),
                error,
                recovery: bifrost_types::RegionRecovery::barrier(),
            }],
        );
        let mut completion = bifrost_types::InventoryCompletion::new(
            Some(Checkpoint::Change(cursor(b"G3"))),
            coverage,
            bifrost_types::PartitionEnd::Exhausted,
        );
        completion.identity = Some(generation(G));
        let walk: bifrost_types::AccountStream<InventoryEvent> = Box::pin(futures::stream::iter(
            vec![InventoryEvent::Done(completion)],
        ));
        h.fusion()
            .await
            .run_stream_with(Some(&account), scope(), walk, resumed.as_ref())
            .await
            .expect("walk");
        let ledger = h.writer.get_ledger().await.expect("ledger");
        let barrier = ledger.barriers().next().expect("the barrier is recorded");
        assert_eq!(
            barrier.resume_from,
            resumed.clone().map(Checkpoint::Change),
            "resumed: {resumed:?}"
        );
    }
}

/// A resumed walk whose selection is no longer its input cursor's generation
/// would skip the new generation's prefix. It publishes nothing, begins
/// nothing, and asks for the fresh walk a restart runs.
#[tokio::test]
async fn a_resumed_walk_selecting_another_generation_publishes_nothing() {
    let (mut h, l1) = Harness::seeded().await;
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    let resumed = cursor(b"G3");
    let outcome = h
        .fusion()
        .await
        .run_stream_with(
            Some(&account),
            scope(),
            empty_walk(H, b"H1"),
            Some(&resumed),
        )
        .await
        .expect("walk");
    let FusionOutcome::Terminated(error) = outcome else {
        panic!("a moved resume must restart the scope: {outcome:?}");
    };
    assert!(matches!(
        error.recovery(),
        bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(_))
    ));
    assert!(
        h.drain()
            .iter()
            .all(|event| matches!(event.event.as_ref(), SyncEvent::Terminated(_)))
    );
    assert_eq!(h.lineage().await, Some(l1));
}

/// A retained position of another generation, resumed after the scope's
/// lineage moved on, does not begin a lineage over the present one: its walk
/// starts past that generation's prefix and could not reconstruct what the
/// retirement would sweep. It restarts the scope instead, begins nothing and
/// publishes nothing.
#[tokio::test]
async fn a_resume_never_begins_over_a_present_lineage() {
    let (mut h, l1) = Harness::seeded().await;
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    let retained = cursor(b"H0");
    let outcome = h
        .fusion()
        .await
        .run_stream_with(
            Some(&account),
            scope(),
            empty_walk(H, b"H1"),
            Some(&retained),
        )
        .await
        .expect("walk");
    let FusionOutcome::Terminated(error) = outcome else {
        panic!("a resume over another lineage must restart: {outcome:?}");
    };
    assert!(matches!(
        error.recovery(),
        bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(_))
    ));
    assert_eq!(h.lineage().await, Some(l1));
    assert!(
        h.drain()
            .iter()
            .all(|event| matches!(event.event.as_ref(), SyncEvent::Terminated(_)))
    );
}

/// The live drive repeats its input cursor's generation at the head of every
/// batch, so a consumer that missed the establishment's announcement still
/// learns it. Once a lineage begin has moved the scope on, a drive from the old
/// position publishes nothing and asks for a restart.
#[tokio::test]
async fn a_live_drive_announces_its_input_generation_and_stops_after_a_begin() {
    let (mut h, _) = Harness::seeded().await;
    h.writer.load_lineage(scope()).await.expect("lineage read");
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    account.changes_hook = Some(Arc::new(|_| {
        vec![SyncEvent::Batch(bifrost_types::Batch {
            items: crate::inventory_walk::created(&[bifrost_types::ObjectId("new".into())])
                .collect(),
            page_boundary: bifrost_types::PageBoundary::Final,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(Checkpoint::Change(cursor(b"G2"))),
        })]
    }));
    // The boundary sender stays alive for the whole test: a dropped one reads
    // as a stop request.
    let (_boundary, view) = crate::cancel::Boundary::new();
    // An engine-owned drive: its input is the registry's cursor, under the
    // registry's drive generation.
    let registry = Arc::new(CursorRegistry::new());
    registry.put(cursor(b"G1"));
    let drive = |h: &Harness| {
        crate::multiplexer::changes::drive_changes_stream(
            &account,
            scope(),
            cursor(b"G1"),
            Arc::clone(&registry),
            Arc::clone(&h.delivery),
            view.clone(),
            h.control.clone(),
            registry.drive_generation(&scope()),
        )
    };
    drive(&h).await.expect("drive");
    let events = h.drain();
    assert_eq!(announced(&events[0]), Some(generation(G)), "{events:?}");

    h.writer
        .begin_lineage(
            scope(),
            generation(H),
            true,
            h.coverage.scope_fence(&scope()),
            None,
        )
        .await
        .expect("begin");
    let outcome = drive(&h).await.expect("drive");
    let crate::multiplexer::changes::ChangesEvent::Terminated(error) = outcome else {
        panic!("a drive of a retired lineage must stop: {outcome:?}");
    };
    assert!(matches!(
        error.recovery(),
        bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(_))
    ));
    assert!(
        h.drain()
            .iter()
            .all(|event| !matches!(event.event.as_ref(), SyncEvent::Batch(_))),
        "nothing of the old lineage is published"
    );
}

/// A live drive whose delivery was closed under it (detach in flight) sends
/// nothing, so it installs no cursor for the batch and leaves no registration
/// behind, and it ends quietly rather than asking for a restart: the account
/// is going away. An open gate with no numbered receiver still installs.
#[tokio::test]
async fn a_live_drive_on_a_closed_gate_installs_no_cursor() {
    let (h, _) = Harness::seeded().await;
    h.writer.load_lineage(scope()).await.expect("lineage read");
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    account.changes_hook = Some(Arc::new(|_| {
        vec![SyncEvent::Batch(bifrost_types::Batch {
            items: crate::inventory_walk::created(&[bifrost_types::ObjectId("new".into())])
                .collect(),
            page_boundary: bifrost_types::PageBoundary::Final,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(Checkpoint::Change(cursor(b"G2"))),
        })]
    }));
    let (_boundary, view) = crate::cancel::Boundary::new();
    let registry = Arc::new(CursorRegistry::new());
    registry.put(cursor(b"G1"));
    h.delivery.close();
    let outcome = crate::multiplexer::changes::drive_changes_stream(
        &account,
        scope(),
        cursor(b"G1"),
        Arc::clone(&registry),
        Arc::clone(&h.delivery),
        view.clone(),
        h.control.clone(),
        registry.drive_generation(&scope()),
    )
    .await
    .expect("drive");
    assert!(
        matches!(outcome, crate::multiplexer::changes::ChangesEvent::Done),
        "{outcome:?}"
    );
    assert_eq!(
        registry.snapshot(&scope()),
        Some(cursor(b"G1")),
        "no cursor for a batch nobody was sent"
    );
    assert_eq!(h.coverage.pending_checkpoints(), 0);
}

/// An account clear forgets every lineage. A scope whose provider has no
/// identity generations, whose (absent) lineage the writer had read before
/// the clear, keeps publishing afterwards: no path of such a scope ever reads
/// a lineage again, so a clear that left its entry "unknown" stalled it.
#[tokio::test]
async fn an_account_clear_does_not_stall_a_scope_without_generations() {
    let (h, _) = Harness::seeded().await;
    let plain = CursorScope::Type(bifrost_types::ObjectType::Email);
    assert_eq!(
        h.writer.load_lineage(plain.clone()).await.expect("read"),
        None
    );
    h.writer
        .reset_account_for_schema_recovery()
        .await
        .expect("clear");
    assert!(
        h.control
            .publish_live_checkpoint(
                Checkpoint::Change(crate::test_common::cursor_for(&plain, b"after")),
                h.coverage.scope_fence(&plain),
                &crate::cursor::coverage::LineageClaim::Announcing(None),
                None,
                None,
            )
            .is_some(),
        "a scope that never announces must not wait on a lineage read"
    );
}

/// A walk that began a lineage and then failed still moved the scope's fence.
/// The fence it minted is handed back to the owner, whose retry continues
/// under it; without it the retry reads its own begin as a superseding reset
/// and leaves the scope with no cursor and nothing queued to establish it.
#[tokio::test]
async fn a_failed_walk_hands_back_the_fence_its_begin_minted() {
    let (h, _) = Harness::seeded().await;
    let mut page = bifrost_types::InventoryBatch::try_new(
        Vec::new(),
        bifrost_types::PageBoundary::Page,
        std::time::Duration::ZERO,
        0,
        None,
        bifrost_types::InventoryCoverageReport::complete(bifrost_types::CoverageDomain::full(
            scope(),
        )),
    )
    .expect("page");
    page.identity = Some(generation(H));
    let failure = crate::engine_errors::restart_scope_error(
        scope(),
        bifrost_types::AccountOperation::SyncInventory,
    );
    let fusion = h.fusion().await;
    let before = fusion.expected_fence;
    let outcome = fusion
        .run_stream(
            scope(),
            Box::pin(futures::stream::iter(vec![
                InventoryEvent::Batch(page),
                InventoryEvent::Terminated(failure),
            ])),
        )
        .await
        .expect("walk");
    assert!(
        matches!(outcome, FusionOutcome::Terminated(_)),
        "{outcome:?}"
    );
    let adopted = fusion.adopted_fence().expect("the begin's fence");
    assert_ne!(adopted, before);
    assert_eq!(adopted, h.coverage.scope_fence(&scope()));
}

/// A retirement is the engine's to announce. A provider that slips one into a
/// live batch - here an H retirement inside a batch of a G drive - is a
/// contract violation, and nothing of that batch reaches the consumer.
#[tokio::test]
async fn a_provider_supplied_retirement_is_refused() {
    let (mut h, _) = Harness::seeded().await;
    h.writer.load_lineage(scope()).await.expect("read");
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    account.changes_hook = Some(Arc::new(|_| {
        vec![SyncEvent::Batch(bifrost_types::Batch {
            items: vec![bifrost_types::Change::MembershipGeneration(
                bifrost_types::MembershipGeneration {
                    membership: MembershipScope::Folder(bifrost_types::FolderId("inbox".into())),
                    generation: IdentityGeneration(vec![H]),
                },
            )],
            page_boundary: bifrost_types::PageBoundary::Final,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(Checkpoint::Change(cursor(b"G2"))),
        })]
    }));
    let (_boundary, view) = crate::cancel::Boundary::new();
    let registry = Arc::new(CursorRegistry::new());
    registry.put(cursor(b"G1"));
    let outcome = crate::multiplexer::changes::drive_changes_stream(
        &account,
        scope(),
        cursor(b"G1"),
        Arc::clone(&registry),
        Arc::clone(&h.delivery),
        view,
        h.control.clone(),
        registry.drive_generation(&scope()),
    )
    .await
    .expect("drive");
    let crate::multiplexer::changes::ChangesEvent::Terminated(error) = outcome else {
        panic!("a provider retirement must stop the drive: {outcome:?}");
    };
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Internal(
            bifrost_types::InternalErrorKind::AccountContract
        )
    );
    assert!(
        h.drain()
            .iter()
            .all(|event| !matches!(event.event.as_ref(), SyncEvent::Batch(_))),
        "nothing of the batch is forwarded"
    );
}

/// An inventory entry is a walk page's observation. A provider that yields one
/// on its live change stream is breaking the `Change` contract, and nothing of
/// that batch reaches the consumer.
#[tokio::test]
async fn a_provider_supplied_inventory_entry_is_refused() {
    let (mut h, _) = Harness::seeded().await;
    h.writer.load_lineage(scope()).await.expect("read");
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    account.changes_hook = Some(Arc::new(|_| {
        vec![SyncEvent::Batch(bifrost_types::Batch {
            items: vec![bifrost_types::Change::Inventory(
                bifrost_types::InventoryEntry {
                    id: bifrost_types::ObjectId("g:1".into()),
                    memberships: vec![MembershipScope::Folder(bifrost_types::FolderId(
                        "inbox".into(),
                    ))],
                    blob_id: None,
                    fingerprint: bifrost_types::Fingerprint {
                        server_version: bifrost_types::ServerVersion::Unavailable,
                        size: None,
                        flags_hash: bifrost_types::canonical_flags_hash(std::iter::empty::<&str>()),
                    },
                    thread_id: None,
                    message_id: None,
                    references: Vec::new(),
                    in_reply_to: None,
                },
            )],
            page_boundary: bifrost_types::PageBoundary::Final,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(Checkpoint::Change(cursor(b"G2"))),
        })]
    }));
    let (_boundary, view) = crate::cancel::Boundary::new();
    let registry = Arc::new(CursorRegistry::new());
    registry.put(cursor(b"G1"));
    let outcome = crate::multiplexer::changes::drive_changes_stream(
        &account,
        scope(),
        cursor(b"G1"),
        Arc::clone(&registry),
        Arc::clone(&h.delivery),
        view,
        h.control.clone(),
        registry.drive_generation(&scope()),
    )
    .await
    .expect("drive");
    let crate::multiplexer::changes::ChangesEvent::Terminated(error) = outcome else {
        panic!("a provider inventory entry must stop the drive: {outcome:?}");
    };
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Internal(
            bifrost_types::InternalErrorKind::AccountContract
        )
    );
    assert!(
        h.drain()
            .iter()
            .all(|event| !matches!(event.event.as_ref(), SyncEvent::Batch(_))),
        "nothing of the batch is forwarded"
    );
}

/// The public page door announces nothing, and it refuses a caller-built page
/// that carries a retirement of its own - even on a scope with no lineage,
/// where the gate alone would admit it.
#[tokio::test]
async fn the_public_page_door_refuses_a_caller_built_retirement() {
    let (mut h, _) = Harness::seeded().await;
    let plain = CursorScope::Type(bifrost_types::ObjectType::Email);
    let checkpoint = Checkpoint::Change(crate::test_common::cursor_for(&plain, b"p1"));
    let event = MultiplexerEvent {
        scope: EventScope::Cursor(plain.clone()),
        event: Arc::new(SyncEvent::Batch(bifrost_types::Batch {
            items: vec![bifrost_types::Change::MembershipGeneration(
                bifrost_types::MembershipGeneration {
                    membership: MembershipScope::Folder(bifrost_types::FolderId("inbox".into())),
                    generation: IdentityGeneration(vec![H]),
                },
            )],
            page_boundary: bifrost_types::PageBoundary::Final,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(checkpoint.clone()),
        })),
        checkpoint: Some(checkpoint),
        publication: None,
    };
    let publisher = crate::delivery::PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        h.writer.clone(),
        tokio_util::sync::CancellationToken::new(),
    );
    assert!(
        publisher
            .publish_page(
                &plain,
                event,
                crate::cursor::CoverageClaim {
                    lane_generation: None,
                    reports: Vec::new(),
                    generation: h.coverage.next_generation(),
                },
                h.coverage.scope_fence(&plain),
            )
            .is_err()
    );
    assert!(h.drain().is_empty());
}

/// A drive handed a cursor from outside the registry cannot prove which
/// lineage wrote it: after G -> H -> G a retained G position matches the
/// current generation while predating its lineage. Such a drive announces
/// nothing, so on a scope with a lineage it is refused, mints no receipt, and
/// asks for a restart.
#[tokio::test]
async fn a_drive_of_a_cursor_outside_the_registry_mints_nothing() {
    let (mut h, _) = Harness::seeded().await;
    h.writer.load_lineage(scope()).await.expect("read");
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    account.changes_hook = Some(Arc::new(|_| {
        vec![SyncEvent::Batch(bifrost_types::Batch {
            items: Vec::new(),
            page_boundary: bifrost_types::PageBoundary::Final,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(Checkpoint::Change(cursor(b"G2"))),
        })]
    }));
    let (_boundary, view) = crate::cancel::Boundary::new();
    // A current registry generation paired with a cursor the caller kept,
    // which is not the registry's.
    let registry = Arc::new(CursorRegistry::new());
    registry.put(cursor(b"G9"));
    let outcome = crate::multiplexer::changes::drive_changes_stream(
        &account,
        scope(),
        cursor(b"G1"),
        Arc::clone(&registry),
        Arc::clone(&h.delivery),
        view.clone(),
        h.control.clone(),
        registry.drive_generation(&scope()),
    )
    .await
    .expect("drive");
    assert!(
        matches!(
            outcome,
            crate::multiplexer::changes::ChangesEvent::Terminated(_)
        ),
        "{outcome:?}"
    );
    assert_eq!(h.coverage.pending_checkpoints(), 0, "no receipt was minted");
    assert!(
        h.drain()
            .iter()
            .all(|event| !matches!(event.event.as_ref(), SyncEvent::Batch(_)))
    );
    assert_eq!(registry.snapshot(&scope()), Some(cursor(b"G9")));
}

/// An empty backfill partition publishes no page, so nothing admits its
/// generation but the completion itself. One that selected another
/// generation proves nothing about the scope's current lineage: it fails with
/// no progress instead of letting the walk conclude.
#[tokio::test]
async fn an_empty_backfill_of_another_generation_concludes_nothing() {
    let (h, _) = Harness::seeded().await;
    h.writer.load_lineage(scope()).await.expect("read");
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.partition_hook = Some(Arc::new(|scope: &CursorScope, _: &_| {
        let mut completion = bifrost_types::InventoryCompletion::complete(
            bifrost_types::CoverageDomain::full(scope.clone()),
            None,
            bifrost_types::PartitionEnd::Exhausted,
        );
        completion.identity = Some(IdentityGeneration(vec![H]));
        vec![InventoryEvent::Done(completion)]
    }));
    let publisher = crate::delivery::PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        h.writer.clone(),
        tokio_util::sync::CancellationToken::new(),
    );
    let result = crate::backfill::runner::BackfillRunner::run_partition(
        &account,
        scope(),
        bifrost_types::InventoryPartition::Full,
        &crate::backfill::runner::LiveSupersedes::default(),
        bifrost_types::TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
        &publisher,
        h.coverage.next_generation(),
        None,
        h.coverage.scope_fence(&scope()),
        None,
        h.coverage.undelivered_watermark(&scope()),
    )
    .await;
    assert!(matches!(result, Err(Error::Superseded)), "{result:?}");
}

/// A page's own checkpoint can become durable before the walk ends, so a
/// page whose position belongs to another generation than the walk announces
/// is a contract failure at that page, not only at the terminal cursor.
#[tokio::test]
async fn a_page_checkpoint_of_another_generation_is_refused_at_the_page() {
    let (mut h, _) = Harness::seeded().await;
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    let mut page = bifrost_types::InventoryBatch::try_new(
        Vec::new(),
        bifrost_types::PageBoundary::Page,
        std::time::Duration::ZERO,
        0,
        Some(Checkpoint::Change(cursor(b"G7"))),
        bifrost_types::InventoryCoverageReport::complete(bifrost_types::CoverageDomain::full(
            scope(),
        )),
    )
    .expect("page");
    page.identity = Some(generation(H));
    let outcome = h
        .fusion()
        .await
        .run_stream_with(
            Some(&account),
            scope(),
            Box::pin(futures::stream::iter(vec![InventoryEvent::Batch(page)])),
            None,
        )
        .await
        .expect("walk");
    let FusionOutcome::Terminated(error) = outcome else {
        panic!("a mismatched page position must stop the walk: {outcome:?}");
    };
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Internal(
            bifrost_types::InternalErrorKind::AccountContract
        )
    );
    assert!(
        h.drain().iter().all(|event| event.checkpoint.is_none()),
        "the G position was never published"
    );
}

fn other_scope() -> CursorScope {
    CursorScope::Folder(bifrost_types::FolderId("archive".into()))
}

/// Registration keys by a checkpoint's own scope and an acknowledgement routes
/// by it, so a walk of inbox answered with an archive position could make the
/// archive cursor durable. Both fusion arms refuse it as a contract failure
/// before the lineage decision: the H stamp here would otherwise begin a new
/// lineage over inbox's G rows.
#[tokio::test]
async fn a_fusion_checkpoint_naming_another_scope_is_refused_before_anything() {
    for terminal in [false, true] {
        let (mut h, l1) = Harness::seeded().await;
        let foreign = Some(Checkpoint::Change(crate::test_common::cursor_for(
            &other_scope(),
            b"H1",
        )));
        let event = if terminal {
            let mut completion = bifrost_types::InventoryCompletion::complete(
                bifrost_types::CoverageDomain::full(scope()),
                foreign,
                bifrost_types::PartitionEnd::Exhausted,
            );
            completion.identity = Some(generation(H));
            InventoryEvent::Done(completion)
        } else {
            let mut page = bifrost_types::InventoryBatch::try_new(
                Vec::new(),
                bifrost_types::PageBoundary::Page,
                std::time::Duration::ZERO,
                0,
                foreign,
                bifrost_types::InventoryCoverageReport::complete(
                    bifrost_types::CoverageDomain::full(scope()),
                ),
            )
            .expect("page");
            page.identity = Some(generation(H));
            InventoryEvent::Batch(page)
        };
        let outcome = h
            .fusion()
            .await
            .run_stream(scope(), Box::pin(futures::stream::iter(vec![event])))
            .await
            .expect("walk");
        let FusionOutcome::Terminated(error) = outcome else {
            panic!("terminal {terminal}: a foreign position must stop the walk: {outcome:?}");
        };
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Internal(
                bifrost_types::InternalErrorKind::AccountContract
            )
        );
        assert!(
            h.drain().iter().all(|event| event.checkpoint.is_none()),
            "terminal {terminal}: the archive position was never published"
        );
        assert_eq!(h.coverage.pending_checkpoints(), 0);
        assert_eq!(h.lineage().await, Some(l1), "no lineage began");
    }
}

/// The live twin: a drive of inbox answered with an archive cursor installs
/// nothing for either scope, mints nothing and forwards nothing of the batch.
#[tokio::test]
async fn a_live_checkpoint_naming_another_scope_is_refused() {
    let (mut h, _) = Harness::seeded().await;
    h.writer.load_lineage(scope()).await.expect("lineage read");
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    account.changes_hook = Some(Arc::new(|_| {
        vec![SyncEvent::Batch(bifrost_types::Batch {
            items: Vec::new(),
            page_boundary: bifrost_types::PageBoundary::Final,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(Checkpoint::Change(crate::test_common::cursor_for(
                &other_scope(),
                b"G2",
            ))),
        })]
    }));
    let (_boundary, view) = crate::cancel::Boundary::new();
    let registry = Arc::new(CursorRegistry::new());
    registry.put(cursor(b"G1"));
    let outcome = crate::multiplexer::changes::drive_changes_stream(
        &account,
        scope(),
        cursor(b"G1"),
        Arc::clone(&registry),
        Arc::clone(&h.delivery),
        view,
        h.control.clone(),
        registry.drive_generation(&scope()),
    )
    .await
    .expect("drive");
    let crate::multiplexer::changes::ChangesEvent::Terminated(error) = outcome else {
        panic!("a foreign live position must stop the drive: {outcome:?}");
    };
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Internal(
            bifrost_types::InternalErrorKind::AccountContract
        )
    );
    assert_eq!(registry.snapshot(&other_scope()), None);
    assert_eq!(registry.snapshot(&scope()), Some(cursor(b"G1")));
    assert_eq!(h.coverage.pending_checkpoints(), 0);
    assert!(
        h.drain()
            .iter()
            .all(|event| !matches!(event.event.as_ref(), SyncEvent::Batch(_)))
    );
}

/// A drive of one scope handed another scope's cursor is a caller's wiring
/// fault, refused before the provider stream opens.
#[tokio::test]
async fn a_live_drive_of_another_scopes_cursor_is_refused() {
    let (h, _) = Harness::seeded().await;
    let account = crate::test_common::StubAccount::new(vec![scope()]);
    let (_boundary, view) = crate::cancel::Boundary::new();
    let registry = Arc::new(CursorRegistry::new());
    let result = crate::multiplexer::changes::drive_changes_stream(
        &account,
        scope(),
        crate::test_common::cursor_for(&other_scope(), b"G1"),
        Arc::clone(&registry),
        Arc::clone(&h.delivery),
        view,
        h.control.clone(),
        registry.drive_generation(&scope()),
    )
    .await;
    assert!(
        matches!(result, Err(Error::CursorScopeMismatch { .. })),
        "{result:?}"
    );
    assert_eq!(h.coverage.pending_checkpoints(), 0);
}

/// The public page door is told the page's scope and refuses, before minting
/// anything, a checkpoint naming another scope, and an event labelled with
/// another scope than the one it is published under (a page shown as A that
/// carries B's position would advance B once acknowledged).
#[tokio::test]
async fn the_public_page_door_refuses_a_checkpoint_of_another_scope() {
    let (mut h, _) = Harness::seeded().await;
    let plain = CursorScope::Type(bifrost_types::ObjectType::Email);
    let foreign = CursorScope::Type(bifrost_types::ObjectType::Contact);
    let checkpoint = Checkpoint::Change(crate::test_common::cursor_for(&foreign, b"p1"));
    let publisher = crate::delivery::PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        h.writer.clone(),
        tokio_util::sync::CancellationToken::new(),
    );
    // (published under, labelled as): the checkpoint names `foreign` in both.
    for (under, label) in [(&plain, &plain), (&foreign, &plain)] {
        let event = MultiplexerEvent {
            scope: EventScope::Cursor(label.clone()),
            event: Arc::new(SyncEvent::Done(Some(checkpoint.clone()))),
            checkpoint: Some(checkpoint.clone()),
            publication: None,
        };
        assert!(
            publisher
                .publish_page(
                    under,
                    event,
                    crate::cursor::CoverageClaim {
                        lane_generation: None,
                        reports: Vec::new(),
                        generation: h.coverage.next_generation(),
                    },
                    h.coverage.scope_fence(under),
                )
                .is_err(),
            "{under:?} labelled {label:?}"
        );
        assert_eq!(h.coverage.pending_checkpoints(), 0);
        assert!(h.drain().is_empty());
    }
}

/// A checkpoint-bearing live `Done` is preceded by its announcement-only page,
/// in that order, and the pair installs the cursor. This pins the shape the
/// shared send produces, not the shared lock itself: a subscription between
/// the two sends cannot be staged from a test, since a hook there would have
/// to take the delivery lock the send holds.
#[tokio::test]
async fn a_live_done_checkpoint_follows_its_announcement() {
    let (mut h, _) = Harness::seeded_with_capacity(1).await;
    h.writer.load_lineage(scope()).await.expect("lineage read");
    let mut account = crate::test_common::StubAccount::new(vec![scope()]);
    account.cursor_identity = Some(classify);
    account.changes_hook = Some(Arc::new(|_| {
        vec![SyncEvent::Done(Some(Checkpoint::Change(cursor(b"G2"))))]
    }));
    let (_boundary, view) = crate::cancel::Boundary::new();
    let registry = Arc::new(CursorRegistry::new());
    registry.put(cursor(b"G1"));
    crate::multiplexer::changes::drive_changes_stream(
        &account,
        scope(),
        cursor(b"G1"),
        Arc::clone(&registry),
        Arc::clone(&h.delivery),
        view,
        h.control.clone(),
        registry.drive_generation(&scope()),
    )
    .await
    .expect("drive");
    let events = h.drain();
    assert_eq!(events.len(), 2, "{events:?}");
    assert_eq!(announced(&events[0]), Some(generation(G)));
    assert!(events[0].checkpoint.is_none());
    assert!(matches!(events[1].event.as_ref(), SyncEvent::Done(Some(_))));
    assert!(events[1].publication.is_some());
    assert_eq!(registry.snapshot(&scope()), Some(cursor(b"G2")));
}

/// The writer mirrors what it reads and begins into the coverage ledger,
/// which is what admits publications under its lock.
#[tokio::test]
async fn the_writer_mirrors_the_lineage_it_reads_and_begins() {
    let (h, l1) = Harness::seeded().await;
    assert_eq!(h.coverage.lineage(&scope()), None);
    h.writer.load_lineage(scope()).await.expect("read");
    assert_eq!(h.coverage.lineage(&scope()), Some(LineageGate::Present(l1)));
    let fence = h.coverage.scope_fence(&scope());
    let (l2, minted, _) = h
        .writer
        .begin_lineage(scope(), generation(H), true, fence, None)
        .await
        .expect("begin");
    assert_ne!(minted, fence, "a begin moves the fence its owner adopts");
    assert_eq!(h.coverage.lineage(&scope()), Some(LineageGate::Present(l2)));
    // A begin from an owner whose fence has moved is refused outright, and
    // hands back no fence: it never opened, so it moved nothing.
    assert!(matches!(
        h.writer
            .begin_lineage(scope(), generation(G), true, fence, None)
            .await,
        Err(crate::engine::writer::BeginFailure {
            error: Error::Superseded,
            minted: None,
            reread: false,
        })
    ));
}

use super::*;
use tokio::sync::mpsc;

#[test]
fn account_cursor_and_attachment_events_are_distinct() {
    let cursor = EventScope::Cursor(CursorScope::Account);
    assert_ne!(cursor, EventScope::Account);
    assert_eq!(cursor.cursor(), Some(&CursorScope::Account));
    assert_eq!(EventScope::Account.cursor(), None);
}

fn inventory_entry(id: &str) -> bifrost_types::InventoryEntry {
    bifrost_types::InventoryEntry {
        id: bifrost_types::ObjectId(id.into()),
        memberships: vec![bifrost_types::MembershipScope::Folder(
            bifrost_types::FolderId("inbox".into()),
        )],
        blob_id: Some(bifrost_types::BlobId("blob".into())),
        fingerprint: bifrost_types::Fingerprint {
            server_version: bifrost_types::ServerVersion::Unavailable,
            size: Some(42),
            flags_hash: bifrost_types::canonical_flags_hash(["\\Seen"]),
        },
        thread_id: Some(bifrost_types::ThreadId("thread".into())),
        message_id: Some("m@example.test".into()),
        references: vec!["r@example.test".into()],
        in_reply_to: Some("r@example.test".into()),
    }
}

/// A walk page hands the consumer each listed entry whole, ahead of its
/// removals, in the page's one batch. The id-only
/// projection threw memberships, fingerprint and threading away here, and the
/// consumer had to fetch them again.
#[test]
fn an_inventory_page_carries_each_entry_whole() {
    let h = delivery_harness(4);
    let mut receiver = h.subscribe();
    let (writer_tx, writer_rx) = mpsc::channel(4);
    drop(writer_rx);
    let publisher = PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        writer_tx,
        CancellationToken::new(),
    );
    let scope = CursorScope::Account;
    let entry = inventory_entry("listed");
    let batch = bifrost_types::InventoryBatch {
        items: vec![entry.clone()],
        removed: vec![bifrost_types::ObjectId("gone".into())],
        page_boundary: bifrost_types::PageBoundary::Page,
        server_latency: std::time::Duration::ZERO,
        bytes_in: 0,
        checkpoint: bifrost_types::PageCheckpoint::None,
        coverage: bifrost_types::InventoryCoverageReport::complete(
            bifrost_types::CoverageDomain::full(scope.clone()),
        ),
        identity: None,
    };
    let result = publisher
        .publish_inventory(
            publisher.delivery.try_reserve().unwrap(),
            &scope,
            &batch,
            batch.items.iter(),
            batch.removed.iter(),
            None,
            h.coverage.next_generation(),
            h.coverage.scope_fence(&scope),
            None,
            crate::delivery::PageClaim::Debt,
            None,
        )
        .expect("valid inventory projection");
    assert!(matches!(result, InventoryPublication::Published));
    let event = receiver.try_recv().expect("page");
    let SyncEvent::Batch(page) = event.event.as_ref() else {
        panic!("expected a batch");
    };
    let [
        bifrost_types::Change::Inventory(delivered),
        bifrost_types::Change::ObjectChange(removal),
    ] = page.items.as_slice()
    else {
        panic!("expected the entry then the removal, got {:?}", page.items);
    };
    assert!(!delivered.differs_from(&entry), "the entry arrives whole");
    assert_eq!(removal.id, bifrost_types::ObjectId("gone".into()));
    assert_eq!(removal.kind, bifrost_types::ObjectChangeKind::Destroyed);
}

fn warning_event(message: &str) -> MultiplexerEvent {
    MultiplexerEvent {
        scope: EventScope::Account,
        event: Arc::new(SyncEvent::Warning(bifrost_types::Warning::user_safe(
            bifrost_types::WarningKind::Other,
            message,
        ))),
        checkpoint: None,
        publication: None,
    }
}

pub(crate) fn lag_test_control() -> crate::control::SyncControl {
    let (boundary, _view) = crate::cancel::Boundary::new();
    let (priority, _priority_view) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, _bandwidth_view) = tokio::sync::watch::channel(None);
    crate::control::SyncControl::new(
        bifrost_types::AccountId("lag".into()),
        boundary,
        priority,
        bandwidth,
    )
}

/// The same control over a caller-supplied ledger, so a test can observe the
/// backfill charge the control's publications create - as `attach` does,
/// where the slot and the control share one `PendingCoverage`.
pub(crate) fn lag_test_control_over(
    coverage: Arc<crate::cursor::PendingCoverage>,
) -> crate::control::SyncControl {
    let (boundary, view) = crate::cancel::Boundary::new();
    let (priority, p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
    let (bandwidth, b) = tokio::sync::watch::channel(None);
    std::mem::forget((view, p, b));
    crate::control::SyncControl::new_with_publications(
        bifrost_types::AccountId("lag".into()),
        boundary,
        priority,
        bandwidth,
        coverage,
    )
}

pub(crate) fn account_change_checkpoint(state: &[u8]) -> Checkpoint {
    Checkpoint::Change(bifrost_types::ChangeCursor {
        scope: CursorScope::Account,
        server_state: bifrost_types::OpaqueChangeState {
            protocol: bifrost_types::ProtocolKind::Imap,
            envelope_version: bifrost_types::PayloadVersion::new(1),
            bytes: state.to_vec(),
        },
        advanced_through: None,
        envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
    })
}

/// A backfill delivery harness that publishes exactly the way the runner
/// does - register the publication, then `publish_backfill` to send and stamp
/// under the delivery lock. Nothing here stamps by hand, so the tests below
/// exercise the send/stamp/subscribe/sweep ordering rather than assuming it.
struct Delivery {
    delivery: Arc<ChangeDelivery>,
    coverage: Arc<crate::cursor::PendingCoverage>,
    control: crate::control::SyncControl,
    _sentinel: ChangesReceiver,
}

fn delivery_harness(capacity: usize) -> Delivery {
    let delivery = Arc::new(ChangeDelivery::with_capacities(capacity, capacity));
    let sentinel = delivery.observe();
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let control = lag_test_control_over(Arc::clone(&coverage));
    Delivery {
        delivery,
        coverage,
        control,
        _sentinel: sentinel,
    }
}

#[test]
fn an_unreachable_page_is_retired_and_records_the_walk_loss() {
    let h = delivery_harness(4);
    let mut observer = h.delivery.observe();
    let (writer_tx, writer_rx) = mpsc::channel(4);
    drop(writer_rx);
    let publisher = PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        writer_tx,
        CancellationToken::new(),
    );
    let checkpoint = Delivery::backfill_page("page:0:10");
    let before = h.coverage.undelivered_watermark(&CursorScope::Account);
    let event = MultiplexerEvent {
        scope: EventScope::Cursor(CursorScope::Account),
        event: Arc::new(SyncEvent::Done(Some(checkpoint.clone()))),
        checkpoint: Some(checkpoint),
        publication: None,
    };
    assert!(
        !publisher
            .publish_page(
                &CursorScope::Account,
                event,
                crate::cursor::CoverageClaim::new(
                    bifrost_types::InventoryCoverageReport::complete(
                        bifrost_types::CoverageDomain::full(CursorScope::Account),
                    ),
                    h.coverage.next_generation(),
                ),
                h.coverage.scope_fence(&CursorScope::Account),
            )
            .expect("current fence")
    );
    // The observer still sees the terminal Done and its checkpoint, but no
    // token: a retired, unreached publication must leave no receipt anywhere
    // the writer's receipt fallback could resolve and persist.
    let copy = observer.try_recv().expect("observer delivery");
    assert!(copy.checkpoint.is_some());
    assert!(copy.publication.is_none());
    assert_eq!(h.coverage.pending_checkpoints(), 0);
    assert_ne!(
        h.coverage.undelivered_watermark(&CursorScope::Account),
        before
    );
}

/// One fenced send reaches both doors: the numbered receiver holds the token
/// it acknowledges with, and the observer ring copy carries none. Observers
/// certify nothing, structurally, even when the send reached a numbered
/// receiver.
///
/// Ablation: broadcasting the event unstripped in `SubscriberState::broadcast`
/// fails the observer assertion.
#[test]
fn only_the_numbered_copy_of_a_fenced_send_carries_a_token() {
    let h = delivery_harness(4);
    let mut observer = h.delivery.observe();
    let mut receiver = h.subscribe();
    let (writer_tx, _writer_rx) = mpsc::channel(4);
    let publisher = PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        writer_tx,
        CancellationToken::new(),
    );
    let checkpoint = Delivery::backfill_page("page:0:10");
    let event = MultiplexerEvent {
        scope: EventScope::Cursor(CursorScope::Account),
        event: Arc::new(SyncEvent::Done(Some(checkpoint.clone()))),
        checkpoint: Some(checkpoint),
        publication: None,
    };
    assert!(
        publisher
            .publish_page(
                &CursorScope::Account,
                event,
                crate::cursor::CoverageClaim::new(
                    bifrost_types::InventoryCoverageReport::complete(
                        bifrost_types::CoverageDomain::full(CursorScope::Account),
                    ),
                    h.coverage.next_generation(),
                ),
                h.coverage.scope_fence(&CursorScope::Account),
            )
            .expect("current fence")
    );
    let numbered = receiver.try_recv().expect("numbered delivery");
    assert!(numbered.publication.is_some());
    let copy = observer.try_recv().expect("observer delivery");
    assert_eq!(copy.checkpoint, numbered.checkpoint);
    assert!(copy.publication.is_none());
}

/// The delivery rank the acknowledged-page count rests on: only a page minted
/// for a numbered receiver is ranked, ranks follow the numbered stream with no
/// gap for an observer-only send, and a completion marker carries the count
/// without adding to it.
///
/// Ablation: dropping the advance in `SubscriberState::enqueue` gives the
/// second numbered page the first one's rank; ranking regardless of numbered
/// membership gives the observer-only page a rank the next page reuses.
#[test]
fn backfill_pages_are_ranked_in_numbered_delivery_order() {
    let h = delivery_harness(8);
    let mut observer = h.delivery.observe();
    let (writer_tx, _writer_rx) = mpsc::channel(4);
    let publisher = PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        writer_tx,
        CancellationToken::new(),
    );
    let publish = |partition: &str| {
        let checkpoint = Delivery::backfill_page(partition);
        let event = MultiplexerEvent {
            scope: EventScope::Cursor(CursorScope::Account),
            event: Arc::new(SyncEvent::Batch(bifrost_types::Batch {
                items: Vec::new(),
                page_boundary: bifrost_types::PageBoundary::Page,
                server_latency: std::time::Duration::ZERO,
                bytes_in: 0,
                checkpoint: Some(checkpoint.clone()),
            })),
            checkpoint: Some(checkpoint),
            publication: None,
        };
        publisher
            .publish_page(
                &CursorScope::Account,
                event,
                crate::cursor::CoverageClaim::new(
                    bifrost_types::InventoryCoverageReport::complete(
                        bifrost_types::CoverageDomain::full(CursorScope::Account),
                    ),
                    h.coverage.next_generation(),
                ),
                h.coverage.scope_fence(&CursorScope::Account),
            )
            .expect("current fence")
    };
    let rank = |event: MultiplexerEvent| event.publication.expect("token-bearing page").1.page_rank;

    assert!(!publish("page:0:10"), "no numbered receiver yet");
    // The observer copy carries no token, so its rank is unobservable; a
    // rank minted for it would show as a shifted numbered sequence below.
    assert!(
        observer
            .try_recv()
            .expect("observer copy")
            .publication
            .is_none()
    );

    let mut receiver = h.subscribe();
    assert!(publish("page:10:20"));
    assert!(publish("page:20:30"));
    assert!(publish("complete:v2"));
    let ranks: Vec<_> = (0..3)
        .map(|_| rank(receiver.try_recv().expect("numbered delivery")))
        .collect();
    assert_eq!(ranks, [Some(1), Some(2), Some(2)]);
}

/// An already reserved marker and a new page must both refuse a closed gate
/// before registering or recording loss for an event that never existed.
#[test]
fn closed_delivery_refuses_page_and_marker_before_minting() {
    for marker in [false, true] {
        let h = delivery_harness(4);
        let reservation = h.delivery.try_reserve().unwrap();
        let _receiver = h.subscribe();
        h.delivery.close();
        let (writer_tx, writer_rx) = mpsc::channel(4);
        drop(writer_rx);
        let publisher = PagePublisher::new(
            Arc::clone(&h.delivery),
            h.control.clone(),
            writer_tx,
            CancellationToken::new(),
        );
        let scope = CursorScope::Account;
        let fence = h.coverage.scope_fence(&scope);
        let before = h.coverage.undelivered_watermark(&scope);
        let checkpoint = Delivery::backfill_page("refused");
        let event = MultiplexerEvent {
            scope: EventScope::Cursor(scope.clone()),
            event: Arc::new(SyncEvent::Done(Some(checkpoint.clone()))),
            checkpoint: Some(checkpoint),
            publication: None,
        };
        let reached = if marker {
            publisher.publish_marker(reservation, event, before, fence)
        } else {
            publisher
                .publish_page(
                    &scope,
                    event,
                    crate::cursor::CoverageClaim::new(
                        bifrost_types::InventoryCoverageReport::complete(
                            bifrost_types::CoverageDomain::full(scope.clone()),
                        ),
                        h.coverage.next_generation(),
                    ),
                    fence,
                )
                .unwrap_or(false)
        };
        assert!(!reached);
        assert_eq!(h.coverage.pending_checkpoints(), 0);
        assert_eq!(h.coverage.undelivered_watermark(&scope), before);
    }
}

/// Projection is caller-controlled iteration, so it can deterministically
/// reset after the old implementation's early fence read and before its send.
/// That implementation publishes and leaves a stale batch in the receiver.
#[test]
fn checkpoint_free_inventory_checks_the_fence_at_the_send() {
    for account_reset in [false, true] {
        let h = delivery_harness(4);
        let mut receiver = h.subscribe();
        let (writer_tx, writer_rx) = mpsc::channel(4);
        drop(writer_rx);
        let publisher = PagePublisher::new(
            Arc::clone(&h.delivery),
            h.control.clone(),
            writer_tx,
            CancellationToken::new(),
        );
        let scope = CursorScope::Account;
        let fence = h.coverage.scope_fence(&scope);
        let generation = h.coverage.next_generation();
        let batch = bifrost_types::InventoryBatch {
            items: Vec::new(),
            removed: Vec::new(),
            page_boundary: bifrost_types::PageBoundary::Page,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: bifrost_types::PageCheckpoint::None,
            coverage: bifrost_types::InventoryCoverageReport::complete(
                bifrost_types::CoverageDomain::full(scope.clone()),
            ),
            identity: None,
        };
        let id = inventory_entry("stale");
        let ids = std::iter::once_with(|| {
            if account_reset {
                h.coverage.raise_account_fence();
            } else {
                h.coverage.invalidate_scope(&scope);
            }
            &id
        });
        let result = publisher
            .publish_inventory(
                publisher.delivery.try_reserve().unwrap(),
                &scope,
                &batch,
                ids,
                [],
                None,
                generation,
                fence,
                None,
                crate::delivery::PageClaim::Debt,
                None,
            )
            .expect("valid inventory projection");
        assert!(matches!(result, InventoryPublication::Refused(_)));
        assert!(matches!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));

        // Refusal must release both locks and leave the replacement walk usable.
        let result = publisher
            .publish_inventory(
                publisher.delivery.try_reserve().unwrap(),
                &scope,
                &batch,
                [&id],
                [],
                None,
                generation,
                h.coverage.scope_fence(&scope),
                None,
                crate::delivery::PageClaim::Debt,
                None,
            )
            .expect("replacement inventory projection");
        assert!(matches!(result, InventoryPublication::Published));
        assert!(matches!(
            receiver
                .try_recv()
                .expect("replacement page")
                .event
                .as_ref(),
            SyncEvent::Batch(_)
        ));
    }
}

/// An idle numbered receiver lets the control and its watches close when
/// the last control owner goes away.
///
/// Ablation: holding a strong `SyncControl` in the receiver keeps it alive.
#[test]
fn an_idle_numbered_receiver_does_not_keep_its_control_alive() {
    let delivery = Arc::new(ChangeDelivery::with_ring_capacity(4));
    let control = lag_test_control();
    let state = control.engine_state();
    let receiver = delivery.subscribe(control);
    assert!(receiver.subscription.is_some());
    assert!(state.has_changed().is_err());
}

#[tokio::test]
async fn numbered_subscribers_cannot_split_between_coverage_ledgers() {
    let h = delivery_harness(4);
    let _first = h.subscribe();
    let other = Arc::new(crate::cursor::PendingCoverage::new());
    let mut second = h.delivery.subscribe(lag_test_control_over(other));
    assert!(matches!(
        second.recv().await,
        Err(broadcast::error::RecvError::Closed)
    ));
    assert!(second.subscription.is_none());
    assert!(second.coverage.is_none());
    assert!(h.delivery.has_numbered_subscriber());
}

/// A publisher on ledger A handed a gate whose numbered receivers belong to
/// ledger B sends nothing through any door and leaves nothing pending on A.
/// Counting B's receivers for A's token reported it delivered, so A kept it
/// pending after B's departure sweep and `checkpoint_now` on A waited forever.
///
/// Ablation: dropping the binding check from the page pre-check, the guarded
/// send or `publish_backfill` lets the corresponding event reach B's receiver.
#[test]
fn page_marker_inventory_and_backfill_doors_refuse_a_gate_bound_to_another_ledger() {
    let h = delivery_harness(8);
    let foreign = Arc::new(crate::cursor::PendingCoverage::new());
    let foreign_control = lag_test_control_over(Arc::clone(&foreign));
    let mut receiver = h.delivery.subscribe(foreign_control.clone());
    assert!(receiver.subscription.is_some(), "B binds the gate");
    let (writer_tx, writer_rx) = mpsc::channel(4);
    drop(writer_rx);
    let publisher = PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        writer_tx,
        CancellationToken::new(),
    );
    let scope = CursorScope::Account;
    let fence = h.coverage.scope_fence(&scope);
    let page = |partition: &str| {
        let checkpoint = Delivery::backfill_page(partition);
        MultiplexerEvent {
            scope: EventScope::Cursor(scope.clone()),
            event: Arc::new(SyncEvent::Done(Some(checkpoint.clone()))),
            checkpoint: Some(checkpoint),
            publication: None,
        }
    };
    let assert_nothing_sent = |receiver: &mut ChangesReceiver| {
        assert!(matches!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Empty)
        ));
    };

    let claim = crate::cursor::CoverageClaim::new(
        bifrost_types::InventoryCoverageReport::complete(bifrost_types::CoverageDomain::full(
            scope.clone(),
        )),
        h.coverage.next_generation(),
    );
    assert!(
        publisher
            .publish_page(&scope, page("page"), claim, fence)
            .is_err()
    );
    assert_nothing_sent(&mut receiver);
    assert_eq!(h.coverage.pending_checkpoints(), 0, "nothing minted on A");

    let watermark = h.coverage.undelivered_watermark(&scope);
    assert!(!publisher.publish_marker(
        publisher.delivery.try_reserve().unwrap(),
        page("marker"),
        watermark,
        fence
    ));
    assert_nothing_sent(&mut receiver);
    assert_eq!(h.coverage.pending_checkpoints(), 0);

    let batch = bifrost_types::InventoryBatch {
        items: Vec::new(),
        removed: Vec::new(),
        page_boundary: bifrost_types::PageBoundary::Page,
        server_latency: std::time::Duration::ZERO,
        bytes_in: 0,
        checkpoint: bifrost_types::PageCheckpoint::None,
        coverage: bifrost_types::InventoryCoverageReport::complete(
            bifrost_types::CoverageDomain::full(scope.clone()),
        ),
        identity: None,
    };
    let id = inventory_entry("item");
    let result = publisher
        .publish_inventory(
            publisher.delivery.try_reserve().unwrap(),
            &scope,
            &batch,
            [&id],
            [],
            None,
            h.coverage.next_generation(),
            fence,
            None,
            crate::delivery::PageClaim::Debt,
            None,
        )
        .expect("valid inventory projection");
    assert!(matches!(result, InventoryPublication::LedgerMismatch(_)));
    assert_nothing_sent(&mut receiver);

    let (token, reached) = h.publish_reaching("raw");
    assert!(!reached);
    assert_nothing_sent(&mut receiver);
    assert!(
        foreign.min_live_receiver().is_some(),
        "the refusal leaves B's receiver alone"
    );
    // The raw door leaves retirement to its caller, on the minting ledger.
    assert_eq!(h.coverage.pending_checkpoints(), 1);
    h.control.retire_publication(token);
    assert_eq!(h.coverage.pending_checkpoints(), 0);
}

/// An ordinary page's acknowledgement records its obligations and never its
/// completeness: the page walked a prefix while its report names the whole
/// domain, so a clean early page would otherwise discharge debt the walk had
/// not reached. Only the terminal claim, the walk's completion report riding
/// its last data page, proves.
///
/// Ablation: building the `Debt` claim from the whole page report makes the
/// first claim carry the `Complete` proof.
#[test]
fn only_a_terminal_page_claim_carries_proof() {
    let h = delivery_harness(4);
    let mut receiver = h.subscribe();
    let (writer_tx, writer_rx) = mpsc::channel(4);
    drop(writer_rx);
    let publisher = PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        writer_tx,
        CancellationToken::new(),
    );
    let scope = CursorScope::Account;
    let clean = bifrost_types::InventoryCoverageReport::complete(
        bifrost_types::CoverageDomain::full(scope.clone()),
    );
    let batch = bifrost_types::InventoryBatch {
        items: Vec::new(),
        removed: Vec::new(),
        page_boundary: bifrost_types::PageBoundary::Page,
        server_latency: std::time::Duration::ZERO,
        bytes_in: 0,
        checkpoint: bifrost_types::PageCheckpoint::None,
        coverage: clean.clone(),
        identity: None,
    };
    for (partition, claim, proves) in [
        ("page", crate::delivery::PageClaim::Debt, false),
        ("last", crate::delivery::PageClaim::Terminal(&clean), true),
    ] {
        let result = publisher
            .publish_inventory(
                publisher.delivery.try_reserve().unwrap(),
                &scope,
                &batch,
                [],
                [],
                Some(Delivery::backfill_page(partition)),
                h.coverage.next_generation(),
                h.coverage.scope_fence(&scope),
                None,
                claim,
                None,
            )
            .expect("valid inventory projection");
        assert!(matches!(result, InventoryPublication::Published));
        let token = receiver
            .try_recv()
            .expect("the page was sent")
            .publication
            .expect("a checkpoint page carries a token");
        let crate::cursor::ClaimLookup::Apply(claim) = h.coverage.claim(token) else {
            panic!("a fresh publication is applied");
        };
        assert_eq!(claim.proves(), proves, "{partition}");
    }
}

fn backfill_page_event(partition: &str) -> MultiplexerEvent {
    let checkpoint = Delivery::backfill_page(partition);
    MultiplexerEvent {
        scope: EventScope::Cursor(CursorScope::Account),
        event: Arc::new(SyncEvent::Done(Some(checkpoint.clone()))),
        checkpoint: Some(checkpoint),
        publication: None,
    }
}

fn full_account_claim(coverage: &crate::cursor::PendingCoverage) -> crate::cursor::CoverageClaim {
    crate::cursor::CoverageClaim::new(
        bifrost_types::InventoryCoverageReport::complete(bifrost_types::CoverageDomain::full(
            CursorScope::Account,
        )),
        coverage.next_generation(),
    )
}

/// A ledger delivering through its own gate H keeps an outstanding page when
/// a producer pairs the same ledger with a second, unbound gate G and
/// publishes on the same stream. Merely checking that G was unbound let the
/// registration supersede H's outstanding page, fold its claim into the new
/// one, and then retire the new token when G reached nobody, so the page
/// H's subscriber held could no longer be acknowledged. G refuses before
/// minting and stays unbound, free for a pairing of its own.
///
/// Ablation: letting an unbound gate admit without claiming it drops the
/// outstanding page.
#[test]
fn a_second_gate_on_a_delivering_ledger_refuses_before_superseding() {
    let h = delivery_harness(4);
    let mut receiver = h.subscribe();
    let (writer_tx, writer_rx) = mpsc::channel(4);
    drop(writer_rx);
    let fence = h.coverage.scope_fence(&CursorScope::Account);
    let on_h = PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        writer_tx.clone(),
        CancellationToken::new(),
    );
    assert!(
        on_h.publish_page(
            &CursorScope::Account,
            backfill_page_event("page:0:10"),
            full_account_claim(&h.coverage),
            fence
        )
        .expect("current fence")
    );
    assert_eq!(h.coverage.pending_checkpoints(), 1);

    let g = Arc::new(ChangeDelivery::with_ring_capacity(4));
    let on_g = PagePublisher::new(
        Arc::clone(&g),
        h.control.clone(),
        writer_tx,
        CancellationToken::new(),
    );
    assert!(
        on_g.publish_page(
            &CursorScope::Account,
            backfill_page_event("page:0:10"),
            full_account_claim(&h.coverage),
            fence
        )
        .is_err()
    );
    assert_eq!(
        h.coverage.pending_checkpoints(),
        1,
        "the page outstanding through H survives"
    );
    assert!(receiver.try_recv().expect("H's page").publication.is_some());

    let other = Arc::new(crate::cursor::PendingCoverage::new());
    assert!(
        g.subscribe(lag_test_control_over(other))
            .subscription
            .is_some()
    );
}

/// The pairing is claimed by the producer, whether or not delivery is open:
/// a closed, never subscribed gate claims a fresh ledger, its page takes the
/// closed path without minting a receipt or recording walk loss, and a
/// later gate on that ledger is refused like any second pairing.
#[test]
fn a_closed_unbound_gate_claims_the_ledger_it_publishes_on() {
    let h = delivery_harness(4);
    h.delivery.close();
    let (writer_tx, writer_rx) = mpsc::channel(4);
    drop(writer_rx);
    let publisher = PagePublisher::new(
        Arc::clone(&h.delivery),
        h.control.clone(),
        writer_tx,
        CancellationToken::new(),
    );
    let before = h.coverage.undelivered_watermark(&CursorScope::Account);
    assert!(
        !publisher
            .publish_page(
                &CursorScope::Account,
                backfill_page_event("page:0:10"),
                full_account_claim(&h.coverage),
                h.coverage.scope_fence(&CursorScope::Account),
            )
            .unwrap_or(false)
    );
    assert_eq!(h.coverage.pending_checkpoints(), 0);
    assert_eq!(
        h.coverage.undelivered_watermark(&CursorScope::Account),
        before
    );

    let second = Arc::new(ChangeDelivery::with_ring_capacity(4));
    assert!(second.subscribe(h.control.clone()).subscription.is_none());
}

/// The raw backfill door also refuses a token the supplied ledger did not
/// mint, even when the gate is bound to that ledger: stamping it would number
/// a publication the ledger cannot sweep.
///
/// Ablation: dropping the issuer check sends the batch and reports it reached.
#[test]
fn publish_backfill_refuses_a_token_minted_by_another_ledger() {
    let h = delivery_harness(4);
    let mut receiver = h.subscribe();
    let foreign = Arc::new(crate::cursor::PendingCoverage::new());
    let foreign_control = lag_test_control_over(Arc::clone(&foreign));
    let checkpoint = Delivery::backfill_page("foreign");
    let id = foreign_control.expect_checkpoint(checkpoint.clone());
    let event = MultiplexerEvent {
        scope: EventScope::Cursor(CursorScope::Account),
        event: Arc::new(SyncEvent::Done(Some(checkpoint.clone()))),
        checkpoint: Some(checkpoint),
        publication: Some(id.clone()),
    };
    assert!(!h.delivery.publish_backfill(event, &h.coverage));
    assert!(matches!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
}

/// The ledgerless door refuses an event carrying a token: here a token minted
/// on a foreign ledger, replayed through a gate whose numbered receiver
/// belongs to this one, which would otherwise be answered as delivered on the
/// wrong ledger's receivers. A token-free event still goes out.
///
/// Ablation: dropping the token refusal sends the event and reports it reached.
#[test]
fn the_ledgerless_door_refuses_a_token_bearing_event() {
    let h = delivery_harness(4);
    let mut receiver = h.subscribe();
    let foreign = Arc::new(crate::cursor::PendingCoverage::new());
    let foreign_control = lag_test_control_over(Arc::clone(&foreign));
    let checkpoint = account_change_checkpoint(b"foreign");
    let id = foreign_control.expect_checkpoint(checkpoint.clone());
    let event = |publication| MultiplexerEvent {
        scope: EventScope::Cursor(CursorScope::Account),
        event: Arc::new(SyncEvent::Done(Some(checkpoint.clone()))),
        checkpoint: Some(checkpoint.clone()),
        publication,
    };
    assert!(!h.delivery.publish_acknowledgeable(event(Some(id))));
    assert!(matches!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    assert!(h.delivery.publish_acknowledgeable(event(None)));
    assert!(receiver.try_recv().is_ok());
}

/// An inventory entry reaches a consumer only on a walk page. A caller-built
/// batch carrying one is refused at the caller doors, as a caller-built
/// retirement is, while the same batch without it goes through.
#[test]
fn caller_doors_refuse_a_caller_built_inventory_entry() {
    let h = delivery_harness(4);
    let mut receiver = h.subscribe();
    let event = |items| {
        MultiplexerEvent::unacked(
            EventScope::Cursor(CursorScope::Account),
            Arc::new(SyncEvent::Batch(bifrost_types::Batch {
                items,
                page_boundary: bifrost_types::PageBoundary::Page,
                server_latency: std::time::Duration::ZERO,
                bytes_in: 0,
                checkpoint: None,
            })),
        )
    };
    let entry = || vec![bifrost_types::Change::Inventory(inventory_entry("forged"))];
    assert!(!h.delivery.publish_acknowledgeable(event(entry())));
    assert!(matches!(
        h.delivery.publish_unacked(event(entry())),
        UnackedPublication::Refused
    ));
    assert!(matches!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Empty)
    ));
    assert!(h.delivery.publish_acknowledgeable(event(Vec::new())));
    assert!(receiver.try_recv().is_ok());
}

impl Delivery {
    fn backfill_page(partition: &str) -> Checkpoint {
        Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
            scope: CursorScope::Account,
            partition: bifrost_types::Partition(partition.as_bytes().to_vec()),
            progress_marker: None,
            progress: bifrost_types::BackfillProgress::default(),
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        })
    }

    /// Register and broadcast one backfill page, as `run_partition` does.
    fn publish(&self, partition: &str) -> crate::cursor::AckToken {
        self.publish_reaching(partition).0
    }

    /// `publish`, also reporting what the gate reported: whether a
    /// NUMBERED receiver took delivery.
    fn publish_reaching(&self, partition: &str) -> (crate::cursor::AckToken, bool) {
        let checkpoint = Self::backfill_page(partition);
        let id = self.control.expect_checkpoint(checkpoint.clone());
        let event = MultiplexerEvent {
            scope: EventScope::Cursor(CursorScope::Account),
            event: Arc::new(SyncEvent::Batch(bifrost_types::Batch {
                items: Vec::new(),
                page_boundary: bifrost_types::PageBoundary::Final,
                server_latency: std::time::Duration::ZERO,
                bytes_in: 0,
                checkpoint: Some(checkpoint.clone()),
            })),
            checkpoint: Some(checkpoint),
            publication: Some(id.clone()),
        };
        let reached = self.delivery.publish_backfill(event, &self.coverage);
        (id, reached)
    }

    fn subscribe(&self) -> ChangesReceiver {
        self.delivery.subscribe(self.control.clone())
    }
}

#[cfg(feature = "metrics")]
#[test]
fn publication_metrics_count_logical_units_that_reach_numbered_receivers() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let h = delivery_harness(8);
    let _observer = h.delivery.observe();
    let _receivers = metrics::with_local_recorder(&recorder, || {
        assert!(!h.publish_reaching("observer-only").1);
        let first = h.subscribe();
        let second = h.subscribe();
        assert!(h.publish_reaching("page:0:10").1);
        assert!(h.publish_reaching("complete:v2").1);
        let _ = h.delivery.publish_unacked(warning_event("numbered"));
        (first, second)
    });

    let snapshot = recorder.snapshotter().snapshot().into_vec();
    assert_eq!(snapshot.len(), 3);
    for (kind, token) in [
        ("batch", "present"),
        ("backfill_complete", "present"),
        ("warning", "absent"),
    ] {
        let expected = metrics::Key::from_parts(
            "bifrost_sync_publications_total",
            vec![
                metrics::Label::new("kind", kind),
                metrics::Label::new("token", token),
            ],
        );
        assert!(
            snapshot.iter().any(|(key, _, _, value)| {
                key.key() == &expected && *value == DebugValue::Counter(1)
            }),
            "expected {expected:?} in {snapshot:?}"
        );
    }
}

/// FINDINGS 3, 4 and 5 at the seam that has to notice, and all three are one
/// ordering question. Receiver A takes delivery of two pages, B subscribes
/// afterwards, A drops. The subscriber COUNT never reaches zero, and B joined
/// with an empty queue beyond A's pages, so nothing can ever acknowledge them
/// and the producer would park for the life of the attachment.
///
/// Every step goes through the real path - `ChangeDelivery::publish_backfill`
/// for the send AND stamp, `subscribe` for the numbering,
/// `ChangesReceiver::drop` for the sweep. A version of this that stamped by
/// hand could not have exercised the ordering at all, which is exactly how
/// three separate interleavings survived the previous round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_overlapping_receiver_replacement_frees_pages_nobody_can_reach() {
    let h = delivery_harness(8);
    let a = h.subscribe();
    h.publish("page:0:10");
    h.publish("page:10:20");
    assert_eq!(h.coverage.backfill_in_flight(), 2);

    // B arrives BEFORE A leaves, so the count never touches zero.
    let mut b = h.subscribe();
    assert!(
        h.delivery.has_numbered_subscriber(),
        "a consumer is present throughout"
    );
    assert_eq!(
        h.coverage.backfill_in_flight(),
        2,
        "B's arrival alone settles nothing"
    );
    assert!(
        b.try_recv().is_err(),
        "B really did join beyond those pages - it can never receive them"
    );

    drop(a);

    assert_eq!(
        h.coverage.backfill_in_flight(),
        0,
        "B joined with an empty queue and can never receive A's pages, so their \
             capacity must come back when A leaves"
    );
}

/// The receipt bound itself. A numbered receiver's READ returns the page's
/// lane capacity, with no acknowledgement anywhere in sight - and the
/// boundary registration survives it, because reading and acknowledging
/// answer different questions.
///
/// The ablation is the whole point: with `note_receipt` removed, or with
/// `backfill_in_flight` summing entries rather than unread pages, the first
/// assertion reads 2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_numbered_receivers_read_frees_capacity_without_an_acknowledgement() {
    let h = delivery_harness(8);
    let mut a = h.subscribe();
    h.publish("page:0:10");
    h.publish("page:10:20");
    assert_eq!(h.coverage.backfill_in_flight(), 2);

    a.try_recv().expect("the first page");
    assert_eq!(
        h.coverage.backfill_in_flight(),
        1,
        "reading a page takes it out of the queue, so its capacity comes back"
    );
    a.try_recv().expect("the second page");
    assert_eq!(h.coverage.backfill_in_flight(), 0);

    assert_eq!(
        h.coverage.pending_checkpoints(),
        2,
        "and neither page is answered for: a read frees the producer, an \
             acknowledgement retires the registration"
    );

    // The completion guarantee is unchanged by the receipt. A receiver that
    // departs holding pages it READ but never acknowledged still strands them.
    drop(a);
    assert_eq!(
        h.coverage.undelivered_watermark(&CursorScope::Account),
        crate::cursor::UndeliveredMark::for_test(2),
        "read-but-unacknowledged pages leaving with their reader are still a loss"
    );
}

/// The backfill bound stays charged while the slowest numbered reader holds
/// an unread page. Its departure releases the charge for pages the other
/// numbered readers have already received.
///
/// Ablation: with first-read semantics the first assertion reads 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bound_follows_the_slowest_live_numbered_reader() {
    let h = delivery_harness(8);
    let mut slow = h.subscribe();
    let mut fast = h.subscribe();
    h.publish("page:0:10");
    h.publish("page:10:20");
    assert_eq!(h.coverage.backfill_in_flight(), 2);

    fast.try_recv().expect("the first page");
    fast.try_recv().expect("the second page");
    assert_eq!(
        h.coverage.backfill_in_flight(),
        2,
        "both pages are still in the queue as far as the slow reader is concerned, \
             so the fast one's reads must buy the producer nothing"
    );

    slow.try_recv().expect("the first page");
    assert_eq!(
        h.coverage.backfill_in_flight(),
        1,
        "the page every eligible reader has now taken out of the queue is the only \
             one released"
    );

    // And the slow reader walking away frees the rest, rather than parking the
    // producer for the life of the attachment.
    drop(slow);
    assert_eq!(
        h.coverage.backfill_in_flight(),
        0,
        "a departed reader can no longer be holding anything in the queue; the \
             departure has to recompute its charge, not only sweep what nobody can \
             reach"
    );
}

/// A page that a later publication SUPERSEDED keeps its own receipt, on the
/// survivor that inherited its charge.
///
/// Supersession is the one place the "capacity is the live record" rule is
/// corrected, so it is also the one place a per-page bit can be lost by
/// folding. Reading both pages of one partition must free both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reading_a_superseded_page_frees_the_charge_it_left_on_its_survivor() {
    let h = delivery_harness(8);
    let mut a = h.subscribe();
    h.publish("partition:one");
    h.publish("partition:one");
    assert_eq!(
        h.coverage.backfill_in_flight(),
        2,
        "the survivor inherited the superseded page's charge"
    );

    a.try_recv().expect("the superseded page");
    assert_eq!(
        h.coverage.backfill_in_flight(),
        1,
        "the receipt has to reach the page inside the survivor, not only the \
             survivor's own bit"
    );
    a.try_recv().expect("the survivor");
    assert_eq!(h.coverage.backfill_in_flight(), 0);
}

/// An UNNUMBERED receiver's read frees nothing.
///
/// The bound follows the reader that can acknowledge. A reader the delivery
/// gate never numbered is by construction not that one, and letting its read
/// free the producer would let a walk run a queue ahead of the consumer
/// who does answer for the pages - the overrun the bound exists to prevent.
/// This is also the condition the ruled observer subscription rests on.
///
/// A NUMBERED receiver has to be present and unread for this to observe
/// anything. With none, the page's `delivered_at` is 0, no live receiver is
/// eligible, and `page_unread` answers from its "has anybody read it"
/// fallback - so the count reads 1 whether or not the unnumbered read was
/// recorded, and the test passes against the bug.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unnumbered_receivers_read_frees_no_capacity() {
    let h = delivery_harness(8);
    // The acknowledger, numbered 0, which reads nothing yet.
    let mut acker = h.subscribe();
    let mut observer = h.delivery.observe();
    h.publish("page:0:10");
    assert_eq!(h.coverage.backfill_in_flight(), 1);

    observer.try_recv().expect("the observer takes delivery");
    assert_eq!(
        h.coverage.backfill_in_flight(),
        1,
        "a reader that never acknowledges must not free the producer to run \
             further ahead of the one that does"
    );

    acker.try_recv().expect("the acknowledger takes delivery");
    assert_eq!(
        h.coverage.backfill_in_flight(),
        0,
        "and the NUMBERED receiver's read is what frees it, so the assertion \
             above is about the numbering and not about the page being unreadable"
    );
}

/// An OBSERVER counts for neither the subscriber gate nor the delivery
/// decision, and its reads touch the bound not at all.
///
/// The three places that used to see only a raw receiver count, driven
/// through the real path. Before the explicit observer subscription, an
/// observer arriving first satisfied the gate and took delivery of pages the
/// acknowledger - joining at the ring's tail - could never see; and once the
/// acknowledger had gone, every later page was judged delivered because the
/// observer had it, stayed charged, and could never be answered for.
///
/// Ablation: an observer minted through `subscribe` fails the first assertion;
/// a delivery decision read off `receiver_count()` fails the second.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_observer_counts_for_neither_the_gate_nor_the_delivery() {
    let h = delivery_harness(8);
    let mut observer = h.delivery.observe();
    assert!(
        !h.delivery.has_numbered_subscriber(),
        "an observer must not open the subscriber gate"
    );

    let (unreached, reached) = h.publish_reaching("page:0:10");
    assert!(
        !reached,
        "a page that reached only an observer reached nobody who can acknowledge it"
    );
    // What the runner does with that answer: retire the publication, since
    // no acknowledgement can ever come for it.
    h.control.retire_publication(unreached);
    assert_eq!(h.coverage.backfill_in_flight(), 0);
    assert!(
        !h.delivery
            .publish_acknowledgeable(MultiplexerEvent::unacked(
                EventScope::Account,
                Arc::new(SyncEvent::Warning(bifrost_types::Warning::user_safe(
                    bifrost_types::WarningKind::Other,
                    "live".to_owned(),
                ))),
            )),
        "the same answer on the live-lane path"
    );
    observer
        .try_recv()
        .expect("the observer still takes delivery");
    observer.try_recv().expect("of everything");

    // The acknowledger arrives SECOND, which is the order that used to lose
    // pages, and is now the ordinary one.
    let mut acker = h.subscribe();
    assert!(h.delivery.has_numbered_subscriber());
    let (_, reached) = h.publish_reaching("page:10:20");
    assert!(reached, "a numbered receiver took delivery");
    assert_eq!(h.coverage.backfill_in_flight(), 1);

    observer.try_recv().expect("the observer reads the page");
    assert_eq!(
        h.coverage.backfill_in_flight(),
        1,
        "an observer's read frees nothing"
    );
    acker.try_recv().expect("the acknowledger reads the page");
    assert_eq!(
        h.coverage.backfill_in_flight(),
        0,
        "the numbered receiver's read is what frees it"
    );

    // And the observer's departure sweeps nothing: it was never holding
    // anything on the ledger's account.
    h.publish("page:20:30");
    assert_eq!(h.coverage.backfill_in_flight(), 1);
    drop(observer);
    assert_eq!(
        h.coverage.backfill_in_flight(),
        1,
        "the page is still the acknowledger's to read"
    );
    drop(acker);
}

/// Observer overflow leaves numbered data and its backfill charge intact.
#[tokio::test]
async fn an_observers_lag_abandons_nothing() {
    let h = delivery_harness(1);
    let mut acker = h.subscribe();
    let mut observer = h.delivery.observe();
    let page = h.publish("page:0:10");
    let _ = h
        .delivery
        .publish_unacked(warning_event("overwrites observer page"));

    let lag = observer.try_recv().expect("lag becomes an event");
    assert!(matches!(
        lag.event.as_ref(),
        SyncEvent::Warning(warning)
            if warning.kind == bifrost_types::WarningKind::ChangeStreamLagged
    ));
    assert_eq!(h.coverage.pending_checkpoints(), 1);
    assert_eq!(h.coverage.backfill_in_flight(), 1);
    assert_eq!(
        acker.try_recv().expect("numbered page").publication,
        Some(page)
    );
    assert_eq!(h.coverage.backfill_in_flight(), 0);
    assert_eq!(h.coverage.pending_checkpoints(), 1);
}

/// Once teardown has begun, a departing receiver's sweep is inert: no loss
/// is recorded and no discard is requested for the pages it was holding.
///
/// The ruling this pins (2026-09-06, at `PendingCoverage::release_undelivered`):
/// a page delivered but unacknowledged at detach is the consumer's, exactly
/// as at a crash, and a drop anywhere in the teardown window behaves like a
/// drop after `detach` returns. The registration itself is untouched - the
/// sweep is what goes inert, not the ledger.
///
/// Ablation: without the teardown check the watermark reads 1 and a discard
/// request is left for a writer that has already been drained.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_departure_during_teardown_records_no_loss() {
    let h = delivery_harness(8);
    let mut a = h.subscribe();
    h.publish("page:0:10");
    a.try_recv().expect("delivered, never acknowledged");
    h.publish("page:10:20");
    assert_eq!(h.coverage.backfill_in_flight(), 1);

    h.delivery.begin_teardown(&h.coverage);
    drop(a);

    assert_eq!(
        h.coverage.undelivered_watermark(&CursorScope::Account),
        crate::cursor::UndeliveredMark::for_test(0),
        "pages in a consumer's hands at detach are the consumer's, not a loss"
    );
    assert!(
        h.coverage.take_backfill_discards().is_empty(),
        "and nothing asks the departed writer to drop rows"
    );
    assert_eq!(
        h.coverage.pending_checkpoints(),
        2,
        "the sweep is inert; the ledger is not touched"
    );
    // The unread page stays charged under the no-live-receiver fallback
    // ("has anybody read it"), as a page published to nobody always does
    // until something retires it. Harmless here: teardown has already
    // cancelled the producer this charge would otherwise park.
    assert_eq!(
        h.coverage.backfill_in_flight(),
        1,
        "the read page is uncharged; the unread one waits for a retirement that \
             teardown will never need"
    );
}

/// The mirror, and the reason the sweep is keyed on the numbering rather than
/// on "did anyone leave": a receiver that predates the page can still
/// acknowledge it, so the bound must stay in force when a LATER receiver
/// departs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_departing_latecomer_does_not_free_a_page_its_predecessor_holds() {
    let h = delivery_harness(8);
    let _a = h.subscribe();
    let b = h.subscribe();
    h.publish("page:0:10");

    drop(b);
    assert_eq!(
        h.coverage.backfill_in_flight(),
        1,
        "A still holds the page and can still acknowledge it"
    );
}

/// FINDING 4 specifically. A receiver that subscribes AFTER the send must not
/// be counted as a possible reader of it. The stamp is taken inside the
/// delivery lock at send time, so a post-hoc read of the numbering - which is
/// what the previous revision did - cannot mis-attribute the batch.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscriber_that_arrives_after_the_send_is_not_a_possible_reader() {
    let h = delivery_harness(8);
    let a = h.subscribe();
    h.publish("page:0:10");
    let _late = h.subscribe();

    drop(a);
    assert_eq!(
        h.coverage.backfill_in_flight(),
        0,
        "the only receiver that could read the page has gone; a latecomer must not \
             keep it charged"
    );
}

/// FINDING 6. Retiring the last outstanding registration can make the account
/// quiescent, and a `pause` waiter sits on the checkpoint watch rather than on
/// the ledger. The sweep goes through the ledger directly, so it has to
/// republish quiescence itself or the waiter never wakes.
///
/// Current-thread and paused, so "the waiter has parked" is a fact rather
/// than a hope: a spawned task runs deterministically to its first await
/// before control returns here. A multi-threaded version of this passed
/// against the bug, because the waiter had not started when the sweep ran and
/// then found the boundary already gone.
#[tokio::test(start_paused = true)]
async fn a_receiver_drop_sweep_wakes_a_boundary_waiter() {
    use crate::Control as _;

    let h = delivery_harness(8);
    let a = h.subscribe();
    h.publish("page:0:10");

    let waiter_control = h.control.clone();
    let pause = tokio::spawn(async move { waiter_control.pause().await });
    // Let the waiter reach its park on the checkpoint watch, and confirm the
    // outstanding registration really is gating it.
    tokio::task::yield_now().await;
    tokio::task::yield_now().await;
    assert!(
        !pause.is_finished(),
        "the outstanding registration must gate the boundary before the sweep"
    );

    drop(a);

    let released = tokio::time::timeout(std::time::Duration::from_secs(5), pause)
        .await
        .expect("the sweep must wake a boundary waiter, not only the capacity gate");
    assert_eq!(
        released.expect("pause task").expect("pause"),
        crate::DurableCheckpointSet::default(),
        "nothing became durable, so nothing may be reported as durable"
    );
}

#[tokio::test]
async fn departure_regressions_wake_controls_sharing_one_ledger() {
    use crate::Control as _;

    let h = delivery_harness(8);
    let receiver = h.subscribe();
    assert!(h.publish_reaching("page:0:10").1);
    let other = lag_test_control_over(Arc::clone(&h.coverage));
    let mut pause = h.control.pause();
    let mut checkpoint = other.checkpoint_now();
    assert!(futures::poll!(&mut pause).is_pending());
    assert!(futures::poll!(&mut checkpoint).is_pending());

    drop(receiver);

    for result in [futures::poll!(&mut pause), futures::poll!(&mut checkpoint)] {
        let std::task::Poll::Ready(result) = result else {
            panic!("the departure must release both boundary waiters");
        };
        assert_eq!(
            result.expect("boundary"),
            crate::DurableCheckpointSet::default()
        );
    }
}

#[test]
fn departure_regressions_sweep_after_the_gate_is_dropped() {
    let h = delivery_harness(8);
    let mut receiver = h.subscribe();
    assert!(h.publish_reaching("page:0:10").1);
    let Delivery {
        delivery,
        coverage,
        control: _control,
        _sentinel,
    } = h;
    drop(delivery);

    assert!(
        receiver.try_recv().is_ok(),
        "buffered data remains readable"
    );
    assert!(matches!(
        receiver.try_recv(),
        Err(broadcast::error::TryRecvError::Closed)
    ));
    assert_eq!(coverage.pending_checkpoints(), 1);
    assert!(coverage.min_live_receiver().is_some());

    drop(receiver);

    assert!(coverage.min_live_receiver().is_none());
    assert_eq!(coverage.pending_checkpoints(), 0);
    assert!(coverage.take_backfill_discard(&CursorScope::Account));
}

#[tokio::test]
async fn changes_receiver_surfaces_broadcast_lag_as_lag_warning() {
    let delivery = ChangeDelivery::with_ring_capacity(1);
    let sentinel = delivery.observe();
    let mut receiver = delivery.observe();
    for text in ["overwritten", "retained"] {
        assert_eq!(
            delivery.publish_unacked(warning_event(text)),
            UnackedPublication::Published(2)
        );
    }

    let lag = receiver.recv().await.expect("lag becomes an event");
    assert!(matches!(
        lag.event.as_ref(),
        SyncEvent::Warning(warning)
            if warning.kind == bifrost_types::WarningKind::ChangeStreamLagged
    ));
    let retained = receiver
        .recv()
        .await
        .expect("retained event follows warning");
    assert!(matches!(
        retained.event.as_ref(),
        SyncEvent::Warning(warning)
            if warning.kind == bifrost_types::WarningKind::Other
    ));
    drop(sentinel);
}

#[test]
fn closing_retained_delivery_drains_then_closes_every_receiver() {
    let h = delivery_harness(4);
    let mut numbered = h.subscribe();
    let mut observer = h.delivery.observe();
    let retained = Arc::clone(&h.delivery);
    let _ = h.delivery.publish_unacked(warning_event("buffered"));
    h.delivery.close();
    retained.close();
    assert!(numbered.try_recv().is_ok());
    assert!(observer.try_recv().is_ok());
    for receiver in [&mut numbered, &mut observer] {
        assert!(matches!(
            receiver.try_recv(),
            Err(broadcast::error::TryRecvError::Closed)
        ));
    }
    assert!(matches!(
        retained.observe().try_recv(),
        Err(broadcast::error::TryRecvError::Closed)
    ));
    assert!(matches!(
        h.subscribe().try_recv(),
        Err(broadcast::error::TryRecvError::Closed)
    ));
    assert_eq!(
        retained.publish_unacked(warning_event("late")),
        UnackedPublication::NoReceivers
    );
}

#[test]
fn registered_pages_and_markers_are_not_sent_after_invalidation() {
    for marker in [false, true] {
        for discard in [false, true] {
            let h = delivery_harness(4);
            let mut receiver = h.subscribe();
            let scope = CursorScope::Account;
            let fence = h.coverage.scope_fence(&scope);
            let checkpoint = Delivery::backfill_page("registered");
            let claim = crate::cursor::CoverageClaim {
                lane_generation: None,
                reports: Default::default(),
                generation: h.coverage.next_generation(),
            };
            let id = if marker {
                h.control
                    .publish_walk_marker_if_fence(
                        checkpoint.clone(),
                        h.coverage.undelivered_watermark(&scope),
                        fence,
                        None,
                    )
                    .expect("marker registered")
            } else {
                h.control
                    .publish_checkpoint_if_fence(
                        checkpoint.clone(),
                        claim,
                        fence,
                        &crate::cursor::coverage::LineageClaim::Announcing(None),
                        None,
                        false,
                    )
                    .expect("page registered")
            };
            // Stage the exact gap between registration and the guarded send.
            if discard {
                let ceiling = h.coverage.own_publication(&id).expect("minted here");
                h.coverage.invalidate_scope_backfill(&scope, Some(ceiling));
                assert_eq!(h.coverage.scope_fence(&scope), fence);
            } else {
                h.coverage.invalidate_scope(&scope);
            }
            let event = MultiplexerEvent {
                scope: EventScope::Cursor(scope.clone()),
                event: Arc::new(SyncEvent::Done(Some(checkpoint.clone()))),
                checkpoint: Some(checkpoint),
                publication: Some(id),
            };
            assert_eq!(
                h.delivery.publish_inventory_if_fence(
                    event,
                    &h.coverage,
                    &scope,
                    fence,
                    &crate::cursor::coverage::LineageClaim::Announcing(None),
                    None,
                ),
                super::FencedSend::Refused
            );
            assert!(matches!(
                receiver.try_recv(),
                Err(broadcast::error::TryRecvError::Empty)
            ));
        }
    }
}

// Registration and sending are separate synchronous operations. Stage a live
// publication in that gap rather than relying on thread scheduling.
#[test]
fn a_superseded_change_inventory_page_is_still_sent() {
    let h = delivery_harness(4);
    let mut receiver = h.subscribe();
    let scope = CursorScope::Account;
    let fence = h.coverage.scope_fence(&scope);
    let checkpoint = account_change_checkpoint(b"inventory");
    let claim = || crate::cursor::CoverageClaim {
        lane_generation: None,
        reports: Default::default(),
        generation: h.coverage.next_generation(),
    };
    let inventory = h
        .control
        .publish_checkpoint_if_fence(
            checkpoint.clone(),
            claim(),
            fence,
            &crate::cursor::coverage::LineageClaim::Announcing(None),
            None,
            false,
        )
        .expect("inventory registered");
    let live = h
        .control
        .publish_checkpoint_if_fence(
            account_change_checkpoint(b"live"),
            claim(),
            fence,
            &crate::cursor::coverage::LineageClaim::Announcing(None),
            None,
            false,
        )
        .expect("live publication supersedes inventory");
    assert_ne!(inventory, live);
    assert_eq!(h.coverage.pending_checkpoints(), 1);
    let event = MultiplexerEvent {
        scope: EventScope::Cursor(scope.clone()),
        event: Arc::new(SyncEvent::Batch(bifrost_types::Batch {
            items: crate::inventory_walk::created(&[bifrost_types::ObjectId("page-item".into())])
                .collect(),
            page_boundary: bifrost_types::PageBoundary::Final,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(checkpoint.clone()),
        })),
        checkpoint: Some(checkpoint.clone()),
        publication: Some(inventory.clone()),
    };
    assert_eq!(
        h.delivery.publish_inventory_if_fence(
            event,
            &h.coverage,
            &scope,
            fence,
            &crate::cursor::coverage::LineageClaim::Announcing(None),
            None,
        ),
        super::FencedSend::Sent(true)
    );
    let received = receiver
        .try_recv()
        .expect("superseded inventory still delivered");
    assert!(matches!(received.event.as_ref(), SyncEvent::Batch(batch) if batch.items.len() == 1));
    assert_eq!(received.checkpoint, Some(checkpoint));
    assert_eq!(received.ack_token(), Some(&inventory));
}

#[tokio::test]
async fn numbered_queue_fanout_follows_the_slowest_reader() {
    let delivery = Arc::new(ChangeDelivery::with_capacities(1, 1));
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let control = lag_test_control_over(Arc::clone(&coverage));
    let mut fast = delivery.subscribe(control.clone());
    let mut observer = delivery.observe();
    let reservation = delivery.reserve().await.expect("empty queue");
    // Eligibility is decided at commit, including a subscriber that joined
    // after capacity was acquired.
    let mut slow = delivery.subscribe(control.clone());
    let page = MultiplexerEvent::unacked(EventScope::Account, Arc::new(SyncEvent::Done(None)));
    assert_eq!(
        reservation.admit(|admission| admission.publish_acknowledgeable(page.clone())),
        Some(true)
    );
    assert!(matches!(
        fast.try_recv().expect("fast copy").event.as_ref(),
        SyncEvent::Done(None)
    ));

    let mut next = std::pin::pin!(delivery.reserve());
    assert!(matches!(
        futures::poll!(&mut next),
        std::task::Poll::Pending
    ));
    assert!(matches!(
        slow.recv().await.expect("slow copy").event.as_ref(),
        SyncEvent::Done(None)
    ));
    let std::task::Poll::Ready(Some(next)) = futures::poll!(&mut next) else {
        panic!("the last dequeue must release capacity");
    };
    assert_eq!(
        next.admit(|admission| admission.publish_acknowledgeable(page)),
        Some(true)
    );
    assert!(matches!(
        observer.try_recv().expect("observer sees lag").event.as_ref(),
        SyncEvent::Warning(warning) if warning.kind == bifrost_types::WarningKind::ChangeStreamLagged
    ));
    assert!(matches!(
        fast.recv().await.expect("second fast copy").event.as_ref(),
        SyncEvent::Done(None)
    ));
    assert!(delivery.try_admit().is_none());
    drop(slow);
    assert!(delivery.try_admit().is_some());
}

#[tokio::test]
async fn numbered_queue_keeps_a_lead_and_done_in_one_slot() {
    use crate::cursor::lineage::{LineageGate, LineageId, ScopeLineage};

    let delivery = Arc::new(ChangeDelivery::with_capacities(1, 1));
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let control = lag_test_control_over(Arc::clone(&coverage));
    let mut reader = delivery.subscribe(control.clone());
    let scope = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
    let generation = bifrost_types::IdentityGeneration(vec![1]);
    let lead = crate::cursor::lineage::announcement(&scope, &generation).expect("folder lineage");
    coverage.set_lineage(
        &scope,
        LineageGate::Present(ScopeLineage {
            id: LineageId([1; 16]),
            generation: generation.clone(),
        }),
    );
    let marker = MultiplexerEvent::unacked(
        EventScope::Cursor(scope.clone()),
        Arc::new(SyncEvent::Done(None)),
    );
    let reservation = delivery.reserve().await.expect("empty queue");
    assert_eq!(
        reservation.admit(|admission| admission.publish_inventory_if_fence(
            marker,
            &coverage,
            &scope,
            coverage.scope_fence(&scope),
            &crate::cursor::coverage::LineageClaim::Announcing(Some(generation)),
            Some(lead),
        )),
        Some(FencedSend::Sent(true))
    );
    assert!(matches!(
        reader.try_recv().expect("lead").event.as_ref(),
        SyncEvent::Batch(batch)
            if matches!(batch.items.as_slice(), [bifrost_types::Change::MembershipGeneration(_)])
    ));
    assert!(
        delivery.try_admit().is_none(),
        "the marker still occupies the unit"
    );
    assert!(matches!(
        reader.recv().await.expect("marker").event.as_ref(),
        SyncEvent::Done(None)
    ));
    let reserved = delivery.reserve().await.expect("both events were read");
    delivery.close();
    assert!(
        reserved
            .admit::<()>(|_| panic!("closed gate admitted a publication"))
            .is_none(),
        "close invalidates even an acquired reservation"
    );
    assert!(delivery.reserve().await.is_none());
    assert!(matches!(
        reader.recv().await,
        Err(broadcast::error::RecvError::Closed)
    ));
}

#[tokio::test]
async fn a_termination_reaches_a_numbered_reader_whose_advisory_allowance_is_spent() {
    use bifrost_types::{
        AccountErrorBuilder, AccountOperation, AttemptCause, Cause, PrimaryCause, ServerCause,
        TransmissionState,
    };
    let delivery = Arc::new(ChangeDelivery::with_capacities(1, 1));
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let control = lag_test_control_over(Arc::clone(&coverage));
    let mut reader = delivery.subscribe(control.clone());
    // One unread warning spends the whole advisory allowance.
    delivery.publish_warning(
        EventScope::Account,
        bifrost_types::Warning::user_safe(bifrost_types::WarningKind::Other, "w"),
    );
    let error = AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
        throttle: Default::default(),
        retry_hint: None,
    }))
    .push_cause(Cause::Attempt(AttemptCause::new(TransmissionState::Unsent)))
    .operation(AccountOperation::SyncChanges)
    .try_build()
    .expect("valid");
    delivery.publish_terminated(EventScope::Account, error);
    assert!(matches!(
        reader.recv().await.expect("warning").event.as_ref(),
        SyncEvent::Warning(_)
    ));
    assert!(matches!(
        reader.recv().await.expect("termination").event.as_ref(),
        SyncEvent::Terminated(_)
    ));
}

fn live_deletion(scope: &CursorScope) -> MultiplexerEvent {
    MultiplexerEvent::unacked(
        EventScope::Cursor(scope.clone()),
        Arc::new(SyncEvent::Batch(bifrost_types::Batch {
            items: vec![bifrost_types::Change::ObjectChange(
                bifrost_types::ObjectChange {
                    id: bifrost_types::ObjectId("x".into()),
                    kind: bifrost_types::ObjectChangeKind::Destroyed,
                },
            )],
            page_boundary: bifrost_types::PageBoundary::Page,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: None,
        })),
    )
}

async fn send_live(
    delivery: &Arc<ChangeDelivery>,
    coverage: &crate::cursor::PendingCoverage,
    scope: &CursorScope,
) -> FencedSend {
    let reservation = delivery.reserve().await.expect("open gate");
    reservation
        .admit(|admission| {
            admission.publish_live_if_fence(
                live_deletion(scope),
                coverage,
                scope,
                coverage.scope_fence(scope),
                &crate::cursor::coverage::LineageClaim::Current,
                None,
                true,
            )
        })
        .expect("admitted")
}

/// R takes a live deletion, S subscribes after it, R departs uncommitted:
/// no live receiver can ever hold the deletion, so the scope owes a sweep.
#[tokio::test]
async fn a_live_batch_lost_with_its_departing_receiver_raises_a_delivery_gap() {
    let delivery = Arc::new(ChangeDelivery::with_capacities(8, 8));
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let control = lag_test_control_over(Arc::clone(&coverage));
    let scope = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
    let departing = delivery.subscribe(control.clone());
    assert_eq!(
        send_live(&delivery, &coverage, &scope).await,
        FencedSend::Sent(true)
    );
    let _successor = delivery.subscribe(control.clone());
    assert!(coverage.delivery_gap(&scope).is_none());
    drop(departing);
    assert!(
        coverage.delivery_gap(&scope).is_some(),
        "the successor joined behind the deletion"
    );
}

/// An overlapping successor that was live at the send still holds it.
#[tokio::test]
async fn a_departure_leaving_an_eligible_reader_raises_no_delivery_gap() {
    let delivery = Arc::new(ChangeDelivery::with_capacities(8, 8));
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let control = lag_test_control_over(Arc::clone(&coverage));
    let scope = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
    let departing = delivery.subscribe(control.clone());
    let _overlapping = delivery.subscribe(control.clone());
    send_live(&delivery, &coverage, &scope).await;
    drop(departing);
    assert!(coverage.delivery_gap(&scope).is_none());
}

/// A live batch of changes sent while no numbered receiver is live is a gap
/// at once; a departure during teardown raises none.
#[tokio::test]
async fn a_readerless_live_batch_is_a_gap_and_teardown_departures_are_not() {
    let delivery = Arc::new(ChangeDelivery::with_capacities(8, 8));
    let coverage = Arc::new(crate::cursor::PendingCoverage::new());
    let control = lag_test_control_over(Arc::clone(&coverage));
    let scope = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
    drop(delivery.subscribe(control.clone()));
    assert_eq!(
        send_live(&delivery, &coverage, &scope).await,
        FencedSend::Sent(false)
    );
    assert!(coverage.delivery_gap(&scope).is_some());

    let other = CursorScope::Folder(bifrost_types::FolderId("other".into()));
    let departing = delivery.subscribe(control.clone());
    send_live(&delivery, &coverage, &other).await;
    delivery.begin_teardown(&coverage);
    drop(departing);
    assert!(coverage.delivery_gap(&other).is_none());
}

#[test]
fn a_rebaseline_page_is_refused_after_its_attempt_is_voided() {
    use crate::cursor::coverage::RebaselineUnit;
    use bifrost_types::{Batch, Change, ObjectType, PageBoundary, Rebaseline, RebaselineDomain};

    let h = delivery_harness(8);
    let evidence = bifrost_types::TopologyEvidence::default();
    h.delivery.install_topology(evidence.clone());
    let mut receiver = h.subscribe();
    receiver.try_recv().expect("bootstrap marker");
    let scope = CursorScope::Account;
    let attempt = [1; 16];
    let demand = [2; 16];
    let fence = h.coverage.scope_fence(&scope);
    let event = |unit| {
        MultiplexerEvent::unacked(
            EventScope::Cursor(scope.clone()),
            Arc::new(SyncEvent::Batch(Batch {
                items: vec![Change::Rebaseline(unit)],
                page_boundary: PageBoundary::Page,
                server_latency: std::time::Duration::ZERO,
                bytes_in: 0,
                checkpoint: None,
            })),
        )
    };
    let (_, cohort) = h
        .delivery
        .send_rebaseline_unit(
            || {
                Some(event(Rebaseline::Begin {
                    demand,
                    attempt,
                    domain: RebaselineDomain::AccountType {
                        ty: ObjectType::Email,
                        authoritative_memberships: false,
                    },
                }))
            },
            None,
            false,
            &h.coverage,
            &scope,
            Some(fence),
            RebaselineUnit::Begin(attempt),
        )
        .expect("begin");
    receiver.try_recv().expect("the cohort received Begin");

    let admit_page = |reservation| {
        h.delivery.admit_rebaseline_page(
            reservation,
            event(Rebaseline::Entries { demand, attempt }),
            &h.coverage,
            &scope,
            fence,
            attempt,
            &cohort,
        )
    };
    assert_eq!(
        admit_page(h.delivery.try_reserve().expect("first reservation")),
        FencedSend::Sent(true)
    );
    receiver.try_recv().expect("page while the attempt is open");

    // The cut voids the attempt even though the fence and cohort stay valid.
    let pending = h.delivery.try_reserve().expect("next reservation");
    h.delivery.begin_topology_transition(1);
    assert_eq!(
        h.delivery.cut_topology(evidence, 1, |_| true),
        Some(Vec::new())
    );
    receiver.try_recv().expect("cut marker");
    assert_eq!(admit_page(pending), FencedSend::Refused);
    assert!(matches!(
        receiver.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
}

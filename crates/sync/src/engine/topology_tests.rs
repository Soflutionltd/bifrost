//! Topology markers end to end: delivery at attach, subscription and
//! cutover, the reissue rule, and settlement through `ack_topology`.

use std::sync::Arc;

use bifrost_types::{
    AccountId, Change, CursorScope, FolderId, NamespaceDisposition, NamespaceFamily, NamespaceId,
    Rebaseline, RebaselineNamespace, SyncEvent, TopologyDiscovery, TopologyVerdict,
};

use crate::cursor::CheckpointStore;
use crate::delivery::{ChangesReceiver, MultiplexerEvent};
use crate::test_common as common;
use crate::{
    DebtLedger, InMemoryCheckpointStore, PurgeLane, RebaselineDemand, RebaselineReason,
    RebaselineTarget, SyncEngine, TopologyAckOutcome,
};

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(FolderId(name.into()))
}

fn ns(family: &str, key: &str) -> NamespaceId {
    NamespaceId {
        family: NamespaceFamily(family.into()),
        key: key.into(),
    }
}

/// The acceptance shape: a complete primary namespace listing only the
/// inbox, and a shared namespace whose enumeration failed.
fn discovery() -> Vec<TopologyDiscovery> {
    vec![
        TopologyDiscovery::Namespace(RebaselineNamespace {
            namespace: ns("primary", "me"),
            discovered: vec![folder("inbox")],
            disposition: NamespaceDisposition::Complete,
        }),
        TopologyDiscovery::Namespace(RebaselineNamespace {
            namespace: ns("shared", "team"),
            discovered: Vec::new(),
            disposition: NamespaceDisposition::Incomplete(Vec::new()),
        }),
        TopologyDiscovery::Families {
            authoritative: vec![
                NamespaceFamily("primary".into()),
                NamespaceFamily("shared".into()),
            ],
            complete: true,
        },
    ]
}

fn account() -> common::StubAccount {
    let mut account = common::StubAccount::new(vec![folder("inbox")]);
    account.topology = Some(discovery());
    account
}

/// A store holding an account demand left by a clear, with children for X
/// (bound to the complete primary namespace) and Y (bound to the failed
/// shared one), as an earlier discovery left them.
async fn seeded(id: &AccountId) -> Arc<InMemoryCheckpointStore> {
    let store = Arc::new(InMemoryCheckpointStore::new());
    let mut ledger = DebtLedger::new();
    ledger.rebaseline_after_account_clear(RebaselineReason::SchemaReset);
    for (scope, namespace) in [
        (folder("x"), ns("primary", "me")),
        (folder("y"), ns("shared", "team")),
    ] {
        let mut demand = RebaselineDemand::new(
            RebaselineTarget::Scope(scope),
            RebaselineReason::MissingCheckpoint,
        );
        demand.namespace = Some(namespace);
        ledger.put_rebaseline_demand(demand);
    }
    let fence = store.claim_attachment(id).await.expect("claim");
    store.put_ledger(id, fence, ledger).await.expect("seed");
    store
}

async fn attach(
    id: &AccountId,
    store: &Arc<InMemoryCheckpointStore>,
    accounts: Vec<Arc<common::StubAccount>>,
) -> SyncEngine {
    let engine = SyncEngine::builder(Arc::clone(store) as Arc<crate::DynCheckpointStore>)
        .build()
        .expect("engine");
    engine
        .attach(id.clone(), Arc::new(common::StubFactory::queue(accounts)))
        .await
        .expect("attach");
    engine
}

/// The marker's demand, discovery id and issuance id.
fn marker(event: &MultiplexerEvent) -> (Option<[u8; 16]>, [u8; 16], [u8; 16]) {
    let SyncEvent::Batch(batch) = event.event.as_ref() else {
        panic!("expected a marker batch, got {:?}", event.event);
    };
    match batch.items.as_slice() {
        [
            Change::Rebaseline(Rebaseline::Topology {
                demand,
                discovery,
                issuance,
                ..
            }),
        ] => (*demand, *discovery, *issuance),
        other => panic!("expected a topology marker, got {other:?}"),
    }
}

fn first(receiver: &mut ChangesReceiver) -> MultiplexerEvent {
    receiver
        .try_recv()
        .expect("the topology marker leads the stream")
}

/// After a clear, the subscriber's first item is the destructive marker.
/// X, absent from a complete namespace, is resolved and both its lanes owe a
/// purge; Y, whose namespace failed, stays owed; the parent stays. A token of
/// any other issuance settles nothing.
#[tokio::test(start_paused = true)]
async fn a_destructive_marker_resolves_only_authoritative_absence() {
    let id = AccountId("topology-accept".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, vec![Arc::new(account())]).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let event = first(&mut receiver);
    let (demand, _, _) = marker(&event);
    assert!(
        demand.is_some(),
        "an outstanding demand makes it destructive"
    );
    let token = event.topology_token().expect("destructive token");

    let mut stale = token;
    stale.issuance = [0; 16];
    assert_eq!(
        engine
            .ack_topology(&id, stale, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Stale
    );

    assert_eq!(
        engine
            .ack_topology(&id, token, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Recorded {
            account_settled: false
        },
        "no child has a validated continuation yet"
    );
    let ledger = store.get_ledger(&id).await.expect("ledger");
    let owed = |scope: &CursorScope| {
        ledger
            .rebaseline_demands()
            .iter()
            .any(|demand| demand.target == RebaselineTarget::Scope(scope.clone()))
    };
    assert!(!owed(&folder("x")), "authoritatively absent: resolved");
    assert!(owed(&folder("y")), "its namespace failed: unknown, kept");
    assert!(owed(&folder("inbox")), "activation gave the inbox a child");
    assert!(
        ledger
            .rebaseline_demands()
            .iter()
            .any(|demand| demand.target == RebaselineTarget::Account)
    );
    for lane in PurgeLane::ALL {
        assert!(ledger.purges_owed(lane).contains(&folder("x")));
    }
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// Once the only receiver holding the destructive marker departs, the
/// receiver still live gets it again under a fresh issuance id but the same
/// discovery id (a stage it opened stays valid), and the departed receiver's
/// token is stale.
#[tokio::test(start_paused = true)]
async fn a_departed_holder_gets_the_marker_reissued() {
    let id = AccountId("topology-reissue".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, vec![Arc::new(account())]).await;
    let mut first_receiver = engine.account_changes_stream(&id).expect("subscribe");
    let old_event = first(&mut first_receiver);
    let old = old_event.topology_token().expect("destructive");
    let (_, old_discovery, _) = marker(&old_event);
    // A second receiver while the first holds it: a provenance snapshot.
    let mut second = engine.account_changes_stream(&id).expect("subscribe");
    assert!(first(&mut second).topology_token().is_none());
    drop(first_receiver);
    // The departure reissued it to the receiver still live.
    let reissued_event = second
        .try_recv()
        .expect("reissued to the remaining receiver");
    let reissued = reissued_event.topology_token().expect("destructive");
    assert_ne!(reissued.issuance(), old.issuance());
    assert_eq!(
        marker(&reissued_event).1,
        old_discovery,
        "a reissue names the same discovery"
    );
    assert_eq!(reissued.demand(), old.demand());
    assert_eq!(
        engine
            .ack_topology(&id, old, TopologyVerdict::Unresolved)
            .await
            .expect("ack"),
        TopologyAckOutcome::Stale
    );
    assert!(matches!(
        engine
            .ack_topology(&id, reissued, TopologyVerdict::Unresolved)
            .await
            .expect("ack"),
        TopologyAckOutcome::Recorded { .. }
    ));
    drop(second);
    engine.detach(&id).await.expect("detach");
}

/// A committed cutover publishes its marker to every live receiver; a token
/// of the replaced discovery is stale.
#[tokio::test(start_paused = true)]
async fn a_cutover_publishes_a_new_marker() {
    let id = AccountId("topology-cutover".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, vec![Arc::new(account()), Arc::new(account())]).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let before_event = first(&mut receiver);
    let before = before_event.topology_token().expect("destructive");
    engine.reattach(&id).await.expect("cutover");
    let (after, after_event) = loop {
        let event = receiver.try_recv().expect("cutover marker");
        if let Some(token) = event.topology_token() {
            break (token, event);
        }
    };
    assert_ne!(after.issuance(), before.issuance());
    assert_ne!(
        marker(&after_event).1,
        marker(&before_event).1,
        "a cutover names a new discovery"
    );
    assert_eq!(
        engine
            .ack_topology(&id, before, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Stale
    );
    assert!(matches!(
        engine
            .ack_topology(&id, after, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Recorded { .. }
    ));
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

/// A `Reconciled` verdict followed by an `Unresolved` one on the same
/// issuance leaves the issuance owed again: when its holder then departs,
/// the remaining receiver gets the destructive marker reissued, and a
/// `Reconciled` on that issuance is recorded.
#[tokio::test(start_paused = true)]
async fn an_unresolved_verdict_after_a_reconciled_one_reissues_on_departure() {
    let id = AccountId("topology-reverdict".into());
    let store = seeded(&id).await;
    let engine = attach(&id, &store, vec![Arc::new(account())]).await;
    let mut holder = engine.account_changes_stream(&id).expect("subscribe");
    let token = first(&mut holder).topology_token().expect("destructive");
    let mut other = engine.account_changes_stream(&id).expect("subscribe");
    assert!(first(&mut other).topology_token().is_none());
    for verdict in [TopologyVerdict::Reconciled, TopologyVerdict::Unresolved] {
        assert!(matches!(
            engine.ack_topology(&id, token, verdict).await.expect("ack"),
            TopologyAckOutcome::Recorded { .. }
        ));
    }
    drop(holder);
    let reissued = loop {
        let event = other
            .try_recv()
            .expect("the unresolved issuance is reissued to the live receiver");
        if let Some(token) = event.topology_token() {
            break token;
        }
    };
    assert_ne!(reissued.issuance(), token.issuance());
    assert!(matches!(
        engine
            .ack_topology(&id, reissued, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Recorded { .. }
    ));
    drop(other);
    engine.detach(&id).await.expect("detach");
}

/// Gate-level: a destructive marker issued while only an observer is attached
/// reaches the ring as the provenance snapshot of that issuance, with no
/// demand and so no topology token: an observer certifies nothing. The
/// destructive marker is still owed, and the first numbered receiver gets it
/// under a fresh issuance of the same discovery.
#[test]
fn an_observer_gets_no_topology_token() {
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(16));
    let mut ring = delivery.observe();
    let control = crate::delivery::tests::lag_test_control();
    delivery.install_topology(bifrost_types::TopologyEvidence::default());
    let (_, installed_discovery, _) = marker(&ring.try_recv().expect("install snapshot"));
    let demand = uuid::Uuid::new_v4();
    delivery.set_topology_demand(Some(demand));
    let observed = ring.try_recv().expect("the ring sees the marker");
    let (observed_demand, discovery, issuance) = marker(&observed);
    assert_eq!(observed_demand, None, "the ring copy carries no demand");
    assert_eq!(discovery, installed_discovery, "provenance is kept");
    assert!(observed.topology_token().is_none());

    let mut numbered = delivery.subscribe(control);
    let token = numbered
        .try_recv()
        .expect("bootstrap")
        .topology_token()
        .expect("nobody numbered held it: still owed, destructive");
    assert_eq!(token.demand(), *demand.as_bytes());
    assert_ne!(token.issuance(), issuance, "a fresh issuance");
    assert!(delivery.accept_topology_ack(token).is_some());
}

/// A `Reconciled` verdict on complete evidence listing no scope makes the
/// children proof vacuously true; a live delivery gap not yet recorded as a
/// demand, of a scope the marker proves nothing about, still holds the
/// parent, and the stored account demand stays owed.
#[tokio::test(start_paused = true)]
async fn an_empty_discovery_does_not_settle_over_an_unrecorded_gap() {
    let id = AccountId("topology-empty-gap".into());
    let store = Arc::new(InMemoryCheckpointStore::new());
    let mut ledger = DebtLedger::new();
    ledger.rebaseline_after_account_clear(RebaselineReason::SchemaReset);
    let fence = store.claim_attachment(&id).await.expect("claim");
    store.put_ledger(&id, fence, ledger).await.expect("seed");
    let mut account = common::StubAccount::new(Vec::new());
    account.topology = Some(vec![
        TopologyDiscovery::Namespace(RebaselineNamespace {
            namespace: ns("primary", "me"),
            discovered: Vec::new(),
            disposition: NamespaceDisposition::Complete,
        }),
        TopologyDiscovery::Families {
            authoritative: vec![NamespaceFamily("primary".into())],
            complete: true,
        },
    ]);
    let engine = attach(&id, &store, vec![Arc::new(account)]).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let token = first(&mut receiver).topology_token().expect("destructive");
    let slot = engine.slot(&id).expect("slot");
    slot.coverage.record_live_send(
        &folder("unbound"),
        crate::delivery::ReceiverSequence::for_test(0),
        None,
        true,
        false,
    );
    assert!(slot.coverage.has_delivery_gaps(), "pending, not recorded");
    assert_eq!(
        engine
            .ack_topology(&id, token, TopologyVerdict::Reconciled)
            .await
            .expect("ack"),
        TopologyAckOutcome::Recorded {
            account_settled: false
        }
    );
    let ledger = store.get_ledger(&id).await.expect("ledger");
    assert!(
        ledger
            .rebaseline_demands()
            .iter()
            .any(|demand| demand.target == RebaselineTarget::Account),
        "the stored parent stays owed"
    );
    drop(receiver);
    engine.detach(&id).await.expect("detach");
}

fn evidence_listing(scopes: Vec<CursorScope>) -> bifrost_types::TopologyEvidence {
    bifrost_types::TopologyEvidence {
        namespaces: vec![RebaselineNamespace {
            namespace: ns("primary", "me"),
            discovered: scopes,
            disposition: NamespaceDisposition::Complete,
        }],
        authoritative_families: vec![NamespaceFamily("primary".into())],
        families_complete: true,
    }
}

/// Gate-level: a targeted cut proves every once-bound scope its evidence
/// makes absent, under a NEW discovery id, bars it, and stamps the live data
/// sent before its marker. The verdict's landing proves the removal; only a
/// discovery listing the scope lifts the bar. A gap raised before the marker
/// is ignored by the parent decision under the proof and retired once it
/// lands; a gap of a scope outside the proof is not.
#[test]
fn a_cut_proves_its_absences_and_bars_them_until_listed() {
    use crate::delivery::{AbsenceState, ReceiverSequence, VerdictWrite};
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(16));
    let _ring = delivery.observe();
    let control = crate::delivery::tests::lag_test_control();
    let coverage = control.publication_ledger();
    delivery.install_topology(evidence_listing(vec![folder("inbox"), folder("gone")]));
    delivery.set_topology_demand(Some(uuid::Uuid::new_v4()));
    let mut receiver = delivery.subscribe(control.clone());
    let (_, before, _) = marker(&receiver.try_recv().expect("bootstrap"));
    // Live data of both folders that no numbered receiver could take.
    for scope in [folder("gone"), folder("inbox")] {
        coverage.record_live_send(&scope, ReceiverSequence::for_test(0), None, true, false);
    }

    let refused = delivery.cut_topology(evidence_listing(vec![folder("inbox")]), 7, |_| true);
    assert!(
        refused.is_none(),
        "no transition of its own: nothing installed"
    );
    delivery.begin_topology_transition(7);
    assert!(
        delivery
            .cut_topology(evidence_listing(vec![folder("inbox")]), 7, |_| false)
            .is_none()
    );
    assert!(
        !delivery.publication_barred(&folder("gone")),
        "a declined cut changes nothing"
    );
    let absent = delivery
        .cut_topology(evidence_listing(vec![folder("inbox")]), 7, |absent| {
            absent == [folder("gone")]
        })
        .expect("committed");
    assert_eq!(absent, [folder("gone")]);
    assert!(delivery.publication_barred(&folder("gone")));
    assert!(!delivery.publication_barred(&folder("inbox")));
    assert_eq!(
        delivery.absence(&folder("gone")),
        Some(AbsenceState::Awaiting)
    );
    let event = loop {
        let event = receiver.try_recv().expect("the cut's marker");
        if event.topology_token().is_some() {
            break event;
        }
    };
    assert_ne!(marker(&event).1, before, "a cut names a new discovery");
    let token = event.topology_token().expect("destructive");
    let accepted = delivery.accept_topology_ack(token).expect("current");
    assert_eq!(accepted.proofs.len(), 1);
    assert!(
        coverage.has_delivery_gaps_beyond(&accepted.proofs),
        "the inbox gap is outside the proof and still holds the parent"
    );
    coverage.delivery_gap_recorded(
        &folder("inbox"),
        coverage.delivery_gap(&folder("inbox")).expect("gap"),
    );
    assert!(!coverage.has_delivery_gaps_beyond(&accepted.proofs));
    assert!(
        coverage.has_delivery_gaps(),
        "not yet retired: the write has not landed"
    );
    coverage.absence_proved(&accepted.proofs);
    delivery.topology_verdict_resolved(token, VerdictWrite::Landed { reconciled: false });
    assert!(!coverage.has_delivery_gaps());
    assert_eq!(
        delivery.absence(&folder("gone")),
        Some(AbsenceState::Proven)
    );

    // An install omitting it under an incomplete namespace keeps the bar;
    // one listing it lifts it.
    let mut unknown = evidence_listing(vec![folder("inbox")]);
    unknown.namespaces[0].disposition = NamespaceDisposition::Incomplete(Vec::new());
    delivery.install_topology(unknown);
    assert!(delivery.publication_barred(&folder("gone")));
    delivery.install_topology(evidence_listing(vec![folder("inbox"), folder("gone")]));
    assert!(!delivery.publication_barred(&folder("gone")));
}

/// Gate-level: a cut voids every open, non-completing rebaseline attempt,
/// since the consumer discards its stage at the new discovery's marker: its
/// pages and both Ends are refused from the marker on.
#[test]
fn a_cut_voids_open_rebaseline_attempts() {
    use crate::cursor::coverage::RebaselineUnit;
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(16));
    let control = crate::delivery::tests::lag_test_control();
    let coverage = control.publication_ledger();
    delivery.install_topology(evidence_listing(vec![folder("inbox")]));
    let _receiver = delivery.subscribe(control.clone());
    let attempt = [3; 16];
    coverage
        .with_rebaseline_unit(
            &folder("inbox"),
            None,
            RebaselineUnit::Begin(attempt),
            || vec![()],
        )
        .expect("begin");
    assert!(coverage.rebaseline_attempt_open(&folder("inbox"), attempt));
    delivery.begin_topology_transition(9);
    delivery
        .cut_topology(evidence_listing(vec![folder("inbox")]), 9, |_| true)
        .expect("committed");
    assert!(!coverage.rebaseline_attempt_open(&folder("inbox"), attempt));
    assert!(!coverage.rebaseline_unit_admitted(
        &folder("inbox"),
        RebaselineUnit::End {
            attempt,
            complete: true
        }
    ));
}

/// Gate-level: a verdict pending its ledger write defers every reissue. A
/// holder departing meanwhile reissues nothing and a subscriber gets the
/// snapshot; the landed verdict then decides.
#[test]
fn a_pending_verdict_defers_the_reissue_until_it_resolves() {
    use crate::delivery::VerdictWrite;
    let delivery = Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(16));
    let _ring = delivery.observe();
    let control = crate::delivery::tests::lag_test_control();
    delivery.install_topology(bifrost_types::TopologyEvidence::default());
    delivery.set_topology_demand(Some(uuid::Uuid::new_v4()));
    let mut holder = delivery.subscribe(control.clone());
    let token = holder
        .try_recv()
        .expect("marker")
        .topology_token()
        .expect("destructive");
    assert!(delivery.accept_topology_ack(token).is_some());
    drop(holder);
    let mut late = delivery.subscribe(control.clone());
    assert!(
        late.try_recv()
            .expect("bootstrap")
            .topology_token()
            .is_none(),
        "pending: the subscriber gets the snapshot"
    );
    delivery.topology_verdict_resolved(token, VerdictWrite::Landed { reconciled: false });
    let reissued = late
        .try_recv()
        .expect("the unresolved verdict leaves the marker owed")
        .topology_token()
        .expect("destructive");
    assert_ne!(reissued.issuance(), token.issuance());
}

#[tokio::test(start_paused = true)]
async fn a_stalled_topology_activation_releases_reopen_before_establishment() {
    use super::supervisor::revalidate_discovery;
    use super::writer::{WriterHandle, WriterRequest};

    let id = AccountId("stalled-cut-activation".into());
    let store = seeded(&id).await;
    let inbox = folder("inbox");
    let archive = folder("archive");
    let mut provider = account();
    let [TopologyDiscovery::Namespace(primary), ..] =
        provider.topology.as_deref_mut().expect("topology")
    else {
        panic!("expected primary namespace");
    };
    primary.discovered.push(archive.clone());
    let engine = attach(&id, &store, vec![Arc::new(provider)]).await;
    let slot = engine.slot(&id).expect("slot");

    // Model an earlier cut that barred both scopes. Only the inbox has an
    // explicit return obligation. The archive comes from the new listing.
    let transition = crate::delivery::next_transition_id();
    slot.delivery.begin_topology_transition(transition);
    slot.delivery
        .cut_topology(evidence_listing(vec![]), transition, |_| true)
        .expect("bar earlier listing");
    for scope in [&inbox, &archive] {
        assert!(slot.delivery.publication_barred(scope));
        slot.cursors.delete(scope);
    }
    let owed = crate::multiplexer::PendingDeletions::default();
    owed.owe_return(inbox.clone());

    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let original = slot
        .writer
        .lock()
        .unwrap()
        .replace(WriterHandle::new(tx))
        .expect("writer");
    let action = revalidate_discovery(&slot, owed.take_runnable());
    tokio::pin!(action);
    let WriterRequest::PrepareTopology {
        transition, done, ..
    } = (tokio::select! {
        () = &mut action => panic!("cut finished before prepare"),
        request = rx.recv() => request.expect("prepare request"),
    })
    else {
        panic!("expected prepare");
    };
    slot.delivery
        .begin_topology_transition(transition.expect("cut transition"));
    done.send(Ok(Vec::new())).expect("prepare reply");
    let WriterRequest::ActivateTopology { done } = (tokio::select! {
        () = &mut action => panic!("cut finished before activation"),
        request = rx.recv() => request.expect("activation request"),
    }) else {
        panic!("expected activation");
    };

    tokio::time::timeout(slot.reopen_step_wait * 2, &mut action)
        .await
        .expect("the cut releases the lock while activation is stalled");
    assert!(slot.reopen_lock.try_lock().is_ok());
    for scope in [&inbox, &archive] {
        assert!(slot.cursors.snapshot(scope).is_none());
        assert!(!slot.delivery.publication_barred(scope));
    }
    *slot.writer.lock().unwrap() = Some(original);
    done.send(Ok(()))
        .expect("activation reply still has an owner");
    for _ in 0..1000 {
        if [&inbox, &archive]
            .into_iter()
            .all(|scope| slot.cursors.snapshot(scope).is_some())
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    for scope in [&inbox, &archive] {
        assert!(
            slot.cursors.snapshot(scope).is_some(),
            "{scope:?} establishes after activation answers"
        );
    }
    engine.detach(&id).await.expect("detach");
}

#[tokio::test]
async fn a_topology_cut_blocks_a_fresh_supervisor_establishment() {
    use super::recovery::ScopeRepair;
    use super::supervisor::{SupervisorRequest, dispatch};

    let id = AccountId("barred-establishment".into());
    let store = seeded(&id).await;
    let provider = Arc::new(account());
    let engine = attach(&id, &store, vec![Arc::clone(&provider)]).await;
    let slot = engine.slot(&id).expect("slot");
    let gone = folder("gone");

    // Model an earlier listing held by the consumer. The supervisor's
    // rediscovery reads the stub's current listing, which omits the folder.
    let earlier = evidence_listing(vec![folder("inbox"), gone.clone()]);
    slot.delivery.install_topology(earlier.clone());
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let (_, before, _) = marker(&first(&mut receiver));
    drop(slot.pending_deletions.mark(gone.clone()));
    loop {
        let event = receiver.recv().await.expect("cut marker");
        if event.topology_token().is_some() && marker(&event).1 != before {
            break;
        }
    }
    assert!(slot.delivery.publication_barred(&gone));
    assert!(!slot.pending_deletions.pending(&gone));
    assert!(slot.cursors.snapshot(&gone).is_none());

    let establish = || {
        dispatch(
            &slot,
            SupervisorRequest::EstablishIfAbsent {
                scope: gone.clone(),
                epoch: slot.cursors.lifecycle_epoch(&gone),
                generation: Some(slot.current.load().generation()),
                repair: ScopeRepair::Restart,
                observed_reset: slot.deferred_schema_reset.completed(),
            },
            slot.deferred_schema_reset.completed(),
        )
    };

    establish().await;
    assert!(
        !provider.established.lock().unwrap().contains(&gone),
        "the supervisor must decline provider work for a barred folder"
    );

    slot.delivery.install_topology(earlier);
    establish().await;
    assert!(provider.established.lock().unwrap().contains(&gone));

    engine.detach(&id).await.expect("detach");
}

#[tokio::test]
async fn a_fresh_attachment_requires_a_listing_before_restoring_a_removed_folder() {
    use super::supervisor::{ReopenRequest, SupervisorRequest, dispatch};

    let id = AccountId("removed-folder-restart".into());
    let gone = folder("gone");
    let store = seeded(&id).await;
    let mut listed = account();
    listed.topology = Some(
        evidence_listing(vec![folder("inbox"), gone.clone()])
            .namespaces
            .into_iter()
            .map(TopologyDiscovery::Namespace)
            .collect(),
    );
    let listed = Arc::new(listed);
    let engine = attach(&id, &store, vec![Arc::clone(&listed), Arc::new(account())]).await;
    let mut receiver = engine.account_changes_stream(&id).expect("subscribe");
    let (_, discovery, _) = marker(&first(&mut receiver));
    engine.reattach(&id).await.expect("omitting cutover");
    let token = loop {
        let event = receiver.recv().await.expect("cutover marker");
        if let Some(token) = event.topology_token()
            && marker(&event).1 != discovery
        {
            let SyncEvent::Batch(batch) = event.event.as_ref() else {
                unreachable!("topology marker is a batch");
            };
            let [Change::Rebaseline(Rebaseline::Topology { topology, .. })] =
                batch.items.as_slice()
            else {
                unreachable!("topology token belongs to a marker");
            };
            assert_eq!(
                topology.presence(&gone, &ns("primary", "me")),
                bifrost_types::ScopePresence::Absent
            );
            break token;
        }
    };
    assert!(matches!(
        engine
            .ack_topology(&id, token, TopologyVerdict::Unresolved)
            .await
            .unwrap(),
        TopologyAckOutcome::Recorded { .. }
    ));
    engine.detach(&id).await.expect("detach");

    // Simulate a process restart through the public ledger codec as well as
    // a fresh engine and delivery instance.
    let ledger = store.get_ledger(&id).await.expect("read ledger");
    let bytes = crate::cursor::encode_ledger(&ledger);
    let ledger = crate::cursor::decode_ledger(&bytes).expect("decode ledger");
    let fence = store.claim_attachment(&id).await.expect("claim");
    store
        .put_ledger(&id, fence, ledger)
        .await
        .expect("restore ledger");

    let omitting = Arc::new(account());
    let fresh = attach(&id, &store, vec![Arc::clone(&omitting), listed]).await;
    let slot = fresh.slot(&id).expect("slot");
    dispatch(
        &slot,
        SupervisorRequest::from(ReopenRequest::ScopeCreated {
            scope: gone.clone(),
        }),
        slot.deferred_schema_reset.completed(),
    )
    .await;
    assert!(
        !omitting.established.lock().unwrap().contains(&gone),
        "a creation may not establish the folder ahead of a listing marker"
    );
    assert!(slot.cursors.snapshot(&gone).is_none());

    fresh.reattach(&id).await.expect("listing cutover");
    assert!(slot.cursors.snapshot(&gone).is_some());
    fresh.detach(&id).await.expect("detach");
}

//! Topology marker issuance: which discovery the account's stream currently
//! describes, and which numbered receivers hold its destructive marker.
//!
//! The state lives inside the delivery gate's own lock (`SubscriberState`),
//! so issuing a marker, numbering a receiver and its departure are totally
//! ordered with every data send. See ruling 10 of the consumer rebaseline
//! design in `reference/sync/rebaseline.md` ("Topology markers").

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use bifrost_types::{
    Change, CursorScope, NamespaceId, Rebaseline, ScopePresence, SyncEvent, TopologyEvidence,
};

use super::{EventScope, MultiplexerEvent, ReceiverSequence};

/// What a consumer hands back to `SyncEngine::ack_topology`: the demand and
/// the marker issuance it acknowledges. Read it from the marker event with
/// [`MultiplexerEvent::topology_token`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TopologyToken {
    pub(crate) demand: [u8; 16],
    pub(crate) issuance: [u8; 16],
}

impl TopologyToken {
    /// The account demand the marker disposes of.
    #[must_use]
    pub fn demand(&self) -> [u8; 16] {
        self.demand
    }

    /// The marker issuance this token acknowledges.
    #[must_use]
    pub fn issuance(&self) -> [u8; 16] {
        self.issuance
    }
}

impl MultiplexerEvent {
    /// The acknowledgement token of a DESTRUCTIVE Topology marker. A
    /// provenance snapshot (a marker without a demand) carries none.
    #[must_use]
    pub fn topology_token(&self) -> Option<TopologyToken> {
        let SyncEvent::Batch(batch) = self.event.as_ref() else {
            return None;
        };
        batch.items.iter().find_map(|item| match item {
            Change::Rebaseline(Rebaseline::Topology {
                demand: Some(demand),
                issuance,
                ..
            }) => Some(TopologyToken {
                demand: *demand,
                issuance: *issuance,
            }),
            _ => None,
        })
    }
}

/// An acknowledgement the gate accepted: the demand and evidence it settles
/// against, and the absence proofs (scope, live-data stamp) its marker
/// carries, which the writer retires once the verdict's write lands.
#[derive(Debug, Clone)]
pub(crate) struct AcceptedTopologyAck {
    pub(crate) demand: uuid::Uuid,
    pub(crate) evidence: Arc<TopologyEvidence>,
    pub(crate) proofs: Vec<(CursorScope, u64)>,
}

/// Mint a topology transition id, increasing across the process.
pub(crate) fn next_transition_id() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// Ends a reattach's topology transition on every exit that did not commit,
/// cancellation included. A committed cutover ended it already, so the drop
/// is then a no-op.
pub(crate) struct TransitionGuard {
    pub(crate) delivery: Arc<super::ChangeDelivery>,
    pub(crate) id: u64,
}

impl Drop for TransitionGuard {
    fn drop(&mut self) {
        self.delivery.abort_topology_transition(self.id);
    }
}

/// The gate's issuance state.
#[derive(Debug)]
pub(super) struct Issuance {
    /// The committed discovery the stream describes.
    evidence: Arc<TopologyEvidence>,
    /// The id of that discovery, minted only by `install` (attach or
    /// cutover). A reissue keeps it, so a receiver with a staged rebaseline
    /// attempt can tell a reissue (keep the stage) from a cutover (discard it).
    discovery: uuid::Uuid,
    /// The id on the current issuance of that discovery. Re-minted on every
    /// reissue, so an acknowledgement of an issuance nobody can still act on
    /// settles nothing.
    issued: uuid::Uuid,
    /// The outstanding account demand, as the writer last reported it.
    demand: Option<uuid::Uuid>,
    /// Receivers the destructive issuance `issued` was enqueued to that are
    /// still live.
    holders: BTreeSet<ReceiverSequence>,
    /// The latest verdict the writer recorded for `issued` was `Reconciled`:
    /// nothing is reissued for it. An `Unresolved` recorded later clears it
    /// again, since the writer then forgets the reconciliation proof.
    acknowledged: bool,
    /// A verdict on `issued` was accepted and its ledger write has not
    /// answered. Meanwhile no reissue is decided: a departure only drops its
    /// holder and a subscriber gets the snapshot, and `verdict_resolved`
    /// decides once the verdict's fate is known. Writer turns are serial, so
    /// at most one verdict is pending.
    pending: Option<uuid::Uuid>,
    /// A replacement is being staged against a discovery that may replace
    /// this one: every acknowledgement is stale until the transition ends.
    transition: Option<u64>,
    /// Every transition id at or below this has ended.
    ended_through: u64,
    /// An engine attach installed a discovery. A gate no attach installed
    /// (a standalone delivery) issues no markers.
    installed: bool,
    /// Every scope any installed discovery has bound, with its latest
    /// binding: the namespace a consumer recorded it under. Kept through an
    /// omission that leaves the scope `Unknown`, so a later complete
    /// discovery can still prove it absent.
    bindings: HashMap<CursorScope, NamespaceId>,
    /// Scopes made absent by a cut or cutover, or carried forward from a
    /// prior attachment's listing history because attach did not bind them.
    /// A consumer ignores every edge into a removed scope until
    /// a later marker lists it, so while an entry stands the scope is BARRED:
    /// no establishment may publish its data. Only a discovery listing the
    /// scope in a namespace lifts it; an `Unknown` omission or an
    /// unclassified sighting does not.
    absences: HashMap<CursorScope, Absence>,
}

/// One barred scope's removal proof.
#[derive(Debug, Clone, Copy, Default)]
struct Absence {
    /// The live-data stamp (`cursor::delivery_gap`) the current discovery's
    /// marker carries for it; `None` once another discovery replaced the one
    /// that stamped it.
    stamp: Option<u64>,
    /// An acknowledgement of a marker stamping it landed: the consumer
    /// committed the removal.
    proven: bool,
}

impl Default for Issuance {
    fn default() -> Self {
        Self {
            installed: false,
            evidence: Arc::new(TopologyEvidence::default()),
            discovery: uuid::Uuid::new_v4(),
            issued: uuid::Uuid::new_v4(),
            demand: None,
            holders: BTreeSet::new(),
            acknowledged: false,
            pending: None,
            transition: None,
            ended_through: 0,
            bindings: HashMap::new(),
            absences: HashMap::new(),
        }
    }
}

/// Where a barred scope's removal proof stands ([`Issuance::absence`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AbsenceState {
    /// An acknowledgement of a marker stamping it landed.
    Proven,
    /// The current discovery's marker stamps it; no acknowledgement landed.
    Awaiting,
    /// Barred, but the current discovery (a later cutover) carries no stamp
    /// for it: only another cut can prove it.
    Unstamped,
}

/// The fate of an accepted verdict's ledger write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VerdictWrite {
    /// The write landed; `reconciled` is the verdict it recorded.
    Landed { reconciled: bool },
    /// The write was refused: the verdict counts for nothing.
    Failed,
}

/// What one marker send is.
pub(super) struct Marker {
    /// The copy numbered receivers get.
    pub(super) event: MultiplexerEvent,
    /// The copy the observer ring gets: the same discovery, issuance and
    /// evidence with no demand, so it yields no `TopologyToken`. Observers
    /// certify nothing, and an acknowledged destructive marker is the
    /// consumer's proof that it committed the removals the demand
    /// authorized; a ring copy that could be acknowledged would let a lossy
    /// tap answer for a consumer, and a marker sent while no numbered
    /// receiver is attached would reach only the ring, record no holder, and
    /// still be settled. The provenance stays so an observer can tell which
    /// discovery the stream describes.
    pub(super) observed: MultiplexerEvent,
    pub(super) destructive: bool,
}

fn marker_event(item: Change) -> MultiplexerEvent {
    MultiplexerEvent::unacked(
        EventScope::Account,
        Arc::new(SyncEvent::Batch(bifrost_types::Batch {
            items: vec![item],
            page_boundary: bifrost_types::PageBoundary::Page,
            server_latency: std::time::Duration::ZERO,
            bytes_in: 0,
            checkpoint: None,
        })),
    )
}

impl Issuance {
    fn marker(&self, destructive: bool) -> Marker {
        let item = |demand: Option<uuid::Uuid>| {
            Change::Rebaseline(Rebaseline::Topology {
                demand: demand.map(|demand| *demand.as_bytes()),
                discovery: *self.discovery.as_bytes(),
                issuance: *self.issued.as_bytes(),
                topology: (*self.evidence).clone(),
            })
        };
        Marker {
            event: marker_event(item(destructive.then_some(self.demand).flatten())),
            observed: marker_event(item(None)),
            destructive,
        }
    }

    /// Whether the destructive marker is owed to someone who does not hold it.
    fn owes_destructive(&self) -> bool {
        self.demand.is_some()
            && !self.acknowledged
            && self.holders.is_empty()
            && self.pending.is_none()
    }

    /// Mint a fresh issuance of the current discovery.
    fn reissue(&mut self) -> Marker {
        self.issued = uuid::Uuid::new_v4();
        self.pending = None;
        self.marker(true)
    }

    /// A committed discovery (attach or cutover): fresh ids, nobody holds it.
    /// Returns the marker every live receiver gets.
    pub(super) fn install(&mut self, evidence: TopologyEvidence) -> Marker {
        self.installed = true;
        for namespace in &evidence.namespaces {
            for scope in &namespace.discovered {
                self.bindings
                    .insert(scope.clone(), namespace.namespace.clone());
                // Listed again: the consumer takes its edges from here on.
                self.absences.remove(scope);
            }
        }
        // A new discovery's marker carries no earlier marker's stamps.
        for absence in self.absences.values_mut() {
            absence.stamp = None;
        }
        self.evidence = Arc::new(evidence);
        self.discovery = uuid::Uuid::new_v4();
        self.issued = uuid::Uuid::new_v4();
        self.holders.clear();
        self.acknowledged = false;
        self.pending = None;
        if let Some(transition) = self.transition.take() {
            self.ended_through = self.ended_through.max(transition);
        }
        self.marker(self.demand.is_some())
    }

    /// Every scope some installed discovery bound that `evidence` makes
    /// authoritatively absent under that binding, barred ones included: a
    /// cut restamps a scope a cutover left barred but unstamped.
    pub(super) fn absent_under(&self, evidence: &TopologyEvidence) -> Vec<CursorScope> {
        self.bindings
            .iter()
            .filter(|(scope, namespace)| {
                evidence.presence(scope, namespace) == ScopePresence::Absent
            })
            .map(|(scope, _)| scope.clone())
            .collect()
    }

    /// A cut or a cutover: install `evidence` and bar every scope in
    /// `proofs` under its stamp (proven again only by an acknowledgement of
    /// this discovery). An unstamped entry is barred with no proof: a
    /// cutover whose both-lane retirement was refused carries no exposure
    /// proof for it, so no acknowledgement retires anything on its strength.
    pub(super) fn cut(
        &mut self,
        evidence: TopologyEvidence,
        proofs: &[(CursorScope, Option<u64>)],
    ) -> Marker {
        let marker = self.install(evidence);
        for (scope, stamp) in proofs {
            self.absences.insert(
                scope.clone(),
                Absence {
                    stamp: *stamp,
                    proven: false,
                },
            );
        }
        marker
    }

    /// The (scope, stamp) proofs the current discovery's marker carries.
    pub(super) fn proofs(&self) -> Vec<(CursorScope, u64)> {
        self.absences
            .iter()
            .filter_map(|(scope, absence)| absence.stamp.map(|stamp| (scope.clone(), stamp)))
            .collect()
    }

    /// Restore bars without an absence proof for this delivery instance.
    pub(super) fn restore_bars(&mut self, scopes: Vec<CursorScope>) {
        self.absences
            .extend(scopes.into_iter().map(|scope| (scope, Absence::default())));
    }

    /// Whether a cut or prior listing requires a new listing for `scope`.
    pub(super) fn barred(&self, scope: &CursorScope) -> bool {
        self.absences.contains_key(scope)
    }

    /// Where `scope`'s removal proof stands, if it is barred.
    pub(super) fn absence(&self, scope: &CursorScope) -> Option<AbsenceState> {
        self.absences.get(scope).map(|absence| {
            if absence.proven {
                AbsenceState::Proven
            } else if absence.stamp.is_some() {
                AbsenceState::Awaiting
            } else {
                AbsenceState::Unstamped
            }
        })
    }

    /// Whether some installed discovery bound `scope`.
    pub(super) fn ever_bound(&self, scope: &CursorScope) -> bool {
        self.bindings.contains_key(scope)
    }

    /// The first item for a receiver joining as `seq`: the destructive marker
    /// if no live receiver can act on it (a reissue under a fresh id),
    /// otherwise the provenance snapshot.
    pub(super) fn for_subscriber(&mut self) -> Option<Marker> {
        if !self.installed {
            return None;
        }
        Some(if self.owes_destructive() {
            self.reissue()
        } else {
            self.marker(false)
        })
    }

    /// A receiver departed. If it was the last holder of an unacknowledged
    /// destructive marker, the marker is reissued, under a fresh id, to the
    /// receivers still live.
    pub(super) fn departed(&mut self, seq: ReceiverSequence) -> Option<Marker> {
        let held = self.holders.remove(&seq);
        (held && self.owes_destructive()).then(|| self.reissue())
    }

    /// The writer's account demand changed. A new demand is owed to every
    /// live receiver at once.
    pub(super) fn set_demand(&mut self, demand: Option<uuid::Uuid>) -> Option<Marker> {
        if self.demand == demand {
            return None;
        }
        self.demand = demand;
        self.holders.clear();
        self.acknowledged = false;
        self.pending = None;
        if !self.installed {
            return None;
        }
        demand.map(|_| self.reissue())
    }

    /// Record the receivers a destructive marker was enqueued to.
    pub(super) fn held_by(&mut self, receivers: impl IntoIterator<Item = ReceiverSequence>) {
        self.holders.extend(receivers);
    }

    /// Ids are minted increasing (`next_transition_id`); a begin that arrives
    /// after its own abort (the request was cancelled in the writer's queue)
    /// opens nothing.
    pub(super) fn begin_transition(&mut self, transition: u64) {
        if transition > self.ended_through {
            self.transition = Some(transition);
        }
    }

    /// End a transition that did not commit: the previous discovery stays.
    /// An acknowledgement refused as stale during the transition cannot be
    /// replayed under the same id, so an unacknowledged destructive marker
    /// is reissued under a fresh id to every live receiver.
    pub(super) fn abort_transition(&mut self, transition: u64) -> Option<Marker> {
        self.ended_through = self.ended_through.max(transition);
        if self.transition != Some(transition) {
            return None;
        }
        self.transition = None;
        (self.demand.is_some() && !self.acknowledged).then(|| {
            self.holders.clear();
            self.reissue()
        })
    }

    /// The evidence an acknowledgement of `token` settles against, or
    /// `None` when it is stale: another issuance, another demand, or a
    /// transition in progress. An accepted verdict is pending until
    /// `verdict_resolved`.
    pub(super) fn accept(&mut self, token: TopologyToken) -> Option<AcceptedTopologyAck> {
        let demand = self.demand?;
        let accepted = self.transition.is_none()
            && *self.issued.as_bytes() == token.issuance
            && *demand.as_bytes() == token.demand;
        accepted.then(|| {
            self.pending = Some(self.issued);
            AcceptedTopologyAck {
                demand,
                evidence: Arc::clone(&self.evidence),
                proofs: self.proofs(),
            }
        })
    }

    /// The writer's answer for an accepted verdict on `token`. A landed one
    /// sets `acknowledged` to that verdict (the latest recorded verdict
    /// counts, in the writer's arrival order), so an `Unresolved` after a
    /// `Reconciled` makes the issuance reissuable again. Then, with the
    /// verdict settled, the destructive marker is reissued to every live
    /// receiver if nobody live holds it: every holder may have departed
    /// while the verdict was pending, or while it stood reconciled.
    /// Holders are never cleared by a verdict, so a holder that departs
    /// after an `Unresolved` still triggers the reissue.
    pub(super) fn verdict_resolved(
        &mut self,
        token: TopologyToken,
        write: VerdictWrite,
    ) -> Option<Marker> {
        if *self.issued.as_bytes() != token.issuance || self.pending != Some(self.issued) {
            return None;
        }
        self.pending = None;
        if let VerdictWrite::Landed { reconciled } = write {
            self.acknowledged = reconciled;
            // Any verdict certifies the removals the marker authorized.
            for absence in self.absences.values_mut() {
                if absence.stamp.is_some() {
                    absence.proven = true;
                }
            }
        }
        (self.installed && self.owes_destructive()).then(|| self.reissue())
    }

    pub(super) fn transition_is(&self, transition: u64) -> bool {
        self.transition == Some(transition)
    }

    pub(super) fn demand(&self) -> Option<uuid::Uuid> {
        self.demand
    }

    pub(super) fn in_transition(&self) -> bool {
        self.transition.is_some()
    }

    pub(super) fn evidence(&self) -> Arc<TopologyEvidence> {
        Arc::clone(&self.evidence)
    }
}

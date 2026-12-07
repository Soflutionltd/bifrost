//! Topology marker issuance: which discovery the account's stream currently
//! describes, and which numbered receivers hold its destructive marker.
//!
//! The state lives inside the delivery gate's own lock (`SubscriberState`),
//! so issuing a marker, numbering a receiver and its departure are totally
//! ordered with every data send. See ruling 10 of the consumer rebaseline
//! design in `reference/sync.md` ("Topology markers").

use std::collections::BTreeSet;
use std::sync::Arc;

use bifrost_types::{Change, Rebaseline, SyncEvent, TopologyEvidence};

use super::{EventScope, MultiplexerEvent, ReceiverSequence};

/// What a consumer hands back to `SyncEngine::ack_topology`: the demand and
/// the marker issuance it acknowledges. Read it from the marker event with
/// [`MultiplexerEvent::topology_token`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TopologyToken {
    pub(crate) demand: [u8; 16],
    pub(crate) evidence: [u8; 16],
}

impl TopologyToken {
    /// The account demand the marker disposes of.
    #[must_use]
    pub fn demand(&self) -> [u8; 16] {
        self.demand
    }

    /// The marker issuance this token acknowledges.
    #[must_use]
    pub fn evidence(&self) -> [u8; 16] {
        self.evidence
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
                evidence,
                ..
            }) => Some(TopologyToken {
                demand: *demand,
                evidence: *evidence,
            }),
            _ => None,
        })
    }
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
    /// The id on the current issuance of that discovery. Re-minted on every
    /// reissue, so an acknowledgement of an issuance nobody can still act on
    /// settles nothing.
    issued: uuid::Uuid,
    /// The outstanding account demand, as the writer last reported it.
    demand: Option<uuid::Uuid>,
    /// Receivers the destructive issuance `issued` was enqueued to that are
    /// still live.
    holders: BTreeSet<ReceiverSequence>,
    /// `issued` was acknowledged: nothing is reissued for it.
    acknowledged: bool,
    /// A replacement is being staged against a discovery that may replace
    /// this one: every acknowledgement is stale until the transition ends.
    transition: Option<u64>,
    /// Every transition id at or below this has ended.
    ended_through: u64,
    /// An engine attach installed a discovery. A gate no attach installed
    /// (a standalone delivery) issues no markers.
    installed: bool,
}

impl Default for Issuance {
    fn default() -> Self {
        Self {
            installed: false,
            evidence: Arc::new(TopologyEvidence::default()),
            issued: uuid::Uuid::new_v4(),
            demand: None,
            holders: BTreeSet::new(),
            acknowledged: false,
            transition: None,
            ended_through: 0,
        }
    }
}

/// What one marker send is.
pub(super) struct Marker {
    pub(super) event: MultiplexerEvent,
    pub(super) destructive: bool,
}

impl Issuance {
    fn marker(&self, destructive: bool) -> Marker {
        let item = Change::Rebaseline(Rebaseline::Topology {
            demand: destructive
                .then_some(self.demand)
                .flatten()
                .map(|demand| *demand.as_bytes()),
            evidence: *self.issued.as_bytes(),
            topology: (*self.evidence).clone(),
        });
        Marker {
            event: MultiplexerEvent::unacked(
                EventScope::Account,
                Arc::new(SyncEvent::Batch(bifrost_types::Batch {
                    items: vec![item],
                    page_boundary: bifrost_types::PageBoundary::Page,
                    server_latency: std::time::Duration::ZERO,
                    bytes_in: 0,
                    checkpoint: None,
                })),
            ),
            destructive,
        }
    }

    /// Whether the destructive marker is owed to someone who does not hold it.
    fn owes_destructive(&self) -> bool {
        self.demand.is_some() && !self.acknowledged && self.holders.is_empty()
    }

    /// A committed discovery (attach or cutover): fresh ids, nobody holds it.
    /// Returns the marker every live receiver gets.
    pub(super) fn install(&mut self, evidence: TopologyEvidence) -> Marker {
        self.installed = true;
        self.evidence = Arc::new(evidence);
        self.issued = uuid::Uuid::new_v4();
        self.holders.clear();
        self.acknowledged = false;
        if let Some(transition) = self.transition.take() {
            self.ended_through = self.ended_through.max(transition);
        }
        self.marker(self.demand.is_some())
    }

    /// The first item for a receiver joining as `seq`: the destructive marker
    /// if no live receiver can act on it (a reissue under a fresh id),
    /// otherwise the provenance snapshot.
    pub(super) fn for_subscriber(&mut self) -> Option<Marker> {
        if !self.installed {
            return None;
        }
        Some(if self.owes_destructive() {
            self.issued = uuid::Uuid::new_v4();
            self.marker(true)
        } else {
            self.marker(false)
        })
    }

    /// A receiver departed. If it was the last holder of an unacknowledged
    /// destructive marker, the marker is reissued, under a fresh id, to the
    /// receivers still live.
    pub(super) fn departed(&mut self, seq: ReceiverSequence) -> Option<Marker> {
        let held = self.holders.remove(&seq);
        (held && self.owes_destructive()).then(|| {
            self.issued = uuid::Uuid::new_v4();
            self.marker(true)
        })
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
        if !self.installed {
            return None;
        }
        demand.map(|_| {
            self.issued = uuid::Uuid::new_v4();
            self.marker(true)
        })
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
            self.issued = uuid::Uuid::new_v4();
            self.marker(true)
        })
    }

    /// The evidence an acknowledgement of `token` settles against, or
    /// `None` when it is stale: another issuance, another demand, or a
    /// transition in progress.
    pub(super) fn accept(
        &self,
        token: TopologyToken,
    ) -> Option<(uuid::Uuid, Arc<TopologyEvidence>)> {
        let demand = self.demand?;
        (self.transition.is_none()
            && *self.issued.as_bytes() == token.evidence
            && *demand.as_bytes() == token.demand)
            .then(|| (demand, Arc::clone(&self.evidence)))
    }

    /// The issuance `token` names was acknowledged: no reissue for it.
    pub(super) fn acknowledged(&mut self, token: TopologyToken) {
        if *self.issued.as_bytes() == token.evidence {
            self.acknowledged = true;
            self.holders.clear();
        }
    }

    pub(super) fn in_transition(&self) -> bool {
        self.transition.is_some()
    }

    pub(super) fn evidence(&self) -> Arc<TopologyEvidence> {
        Arc::clone(&self.evidence)
    }
}

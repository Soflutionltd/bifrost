//! The account output port: publication, receiver membership and departure.

use crate::engine::writer::WriterHandle;
use bifrost_types::{Checkpoint, CursorScope, SyncEvent};
use std::sync::{Arc, Mutex as StdMutex};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

mod queue;
mod topology;
use queue::{NumberedQueues, QueueReader, QueuedPublication};
pub use topology::TopologyToken;
pub(crate) use topology::VerdictWrite;
pub(crate) use topology::{AbsenceState, AcceptedTopologyAck};
pub(crate) use topology::{TransitionGuard, next_transition_id};

/// Whether an event concerns the whole attachment or one real cursor.
/// An account cursor is distinct from attachment-wide engine diagnostics.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum EventScope {
    /// Attachment-wide status, independent of any cursor's lifetime.
    Account,
    /// One actual cursor, including providers whose cursor is account-shaped.
    Cursor(CursorScope),
}

impl EventScope {
    /// The real cursor scope, if this event belongs to one.
    #[must_use]
    pub fn cursor(&self) -> Option<&CursorScope> {
        match self {
            Self::Account => None,
            Self::Cursor(scope) => Some(scope),
        }
    }
}

/// Unified output of the multiplexer: either a synced `Change` batch
/// (with optional checkpoint) or a per-scope warning/fatal.
///
/// Wrapped in an `Arc` so subscribers receive cheap clones from the
/// broadcast.
#[derive(Debug, Clone)]
pub struct MultiplexerEvent {
    pub scope: EventScope,
    pub event: Arc<SyncEvent<bifrost_types::Change>>,
    pub checkpoint: Option<Checkpoint>,
    /// Engine-issued identity for THIS publication of `checkpoint`, to be
    /// passed back to `Engine::ack`.
    ///
    /// `Some` for every acknowledgeable publication. Both checkpoint-bearing
    /// and repair events return it through `ack`. It exists because
    /// `Checkpoint` equality is value equality and cannot identify a
    /// publication: a backfill page whose content was entirely unrepresentable
    /// increments no item count and produces a checkpoint byte-identical to its
    /// predecessor, and inventory fusion publishes its final checkpoint twice.
    /// Acknowledging by value would then apply one publication's coverage claim
    /// to a different publication's checkpoint.
    pub(crate) publication: Option<crate::cursor::AckToken>,
}

impl MultiplexerEvent {
    /// Token to acknowledge after the corresponding consumer transaction commits.
    #[must_use]
    pub fn ack_token(&self) -> Option<&crate::cursor::AckToken> {
        self.publication.as_ref()
    }

    /// An event carrying no checkpoint, and so nothing to acknowledge.
    #[must_use]
    pub fn unacked(scope: EventScope, event: Arc<SyncEvent<bifrost_types::Change>>) -> Self {
        Self {
            scope,
            event,
            checkpoint: None,
            publication: None,
        }
    }
}

/// Classify the principal event of one numbered publication. Completion is
/// encoded as a batch on the backfill lane, but contributes no data page.
#[cfg(feature = "metrics")]
fn record_publication(event: &MultiplexerEvent) {
    let kind = match event.event.as_ref() {
        SyncEvent::Batch(_)
            if matches!(
                &event.checkpoint,
                Some(Checkpoint::Backfill(row))
                    if crate::backfill::marker::BackfillKey::decode(&row.partition).is_completion()
            ) =>
        {
            "backfill_complete"
        }
        SyncEvent::Batch(_) => "batch",
        SyncEvent::Progress(_) => "progress",
        SyncEvent::Warning(_) => "warning",
        SyncEvent::Terminated(_) => "terminated",
        SyncEvent::Done(_) => "done",
        SyncEvent::CaughtUp { .. } => "caught_up",
        _ => "other",
    };
    crate::telemetry::publication(kind, event.publication.is_some());
}

/// A numbered change receiver or a best-effort observer.
///
/// Numbered subscriptions receive data through bounded queues and participate
/// in receipt and departure accounting. Data producers wait for the slowest
/// eligible reader. Observers read the broadcast ring and get a local
/// `ChangeStreamLagged` warning when it overwrites unread events.
pub struct ChangesReceiver {
    /// Observers use the broadcast receiver. Numbered subscriptions use the queue.
    /// Drop takes the active transport to unregister it under the delivery lock.
    inner: Option<broadcast::Receiver<MultiplexerEvent>>,
    numbered: Option<QueueReader>,
    /// The subscribing control, held weak: departure wakes its boundary
    /// waiters, but an idle receiver does not keep the control alive.
    control: Option<crate::control::WeakSyncControl>,
    /// This receiver's number and the account's delivery gate, so its DEPARTURE
    /// is observable.
    ///
    /// Dropping it is the moment the engine can conclude that batches only this
    /// receiver could have taken delivery of will never be acknowledged - which
    /// is what returns their backfill capacity. Nothing else in the system
    /// notices: the broadcast channel reports a count, and the count is blind to
    /// an overlapping replacement.
    ///
    /// WEAK, so a consumer holding a receiver cannot keep the account's
    /// broadcast sender alive past `detach` and then wait for ever on a channel
    /// only it is keeping open. A failed upgrade means the engine has already
    /// torn the account down, which is exactly the case where there is nothing
    /// left to sweep.
    subscription: Option<(std::sync::Weak<ChangeDelivery>, ReceiverSequence)>,
    /// The account's publication ledger, which is also its backfill capacity
    /// ledger. Used to record numbered receipts.
    coverage: Option<Arc<crate::cursor::PendingCoverage>>,
}

impl Drop for ChangesReceiver {
    fn drop(&mut self) {
        let Some((delivery, seq)) = self.subscription.take() else {
            return;
        };
        let Some(delivery) = delivery.upgrade() else {
            // The account is already torn down. Nothing to sweep, nobody to tell.
            return;
        };
        // Destroy, unregister and sweep as one step under the delivery lock.
        // Anything this receiver was the last possible reader of can never be
        // acknowledged now, so retiring it here carries its debt forward
        // and returns its capacity - a cold-start producer parked
        // behind a consumer that walked away resumes at once instead of stalling
        // for the life of the attachment.
        let retired = delivery.depart(seq, self.numbered.take());
        if retired == 0 {
            return;
        }
        // Tell whoever is still attached. A log line does not reach a consumer.
        delivery.announce_retirement(retired);
        // Retiring the last outstanding registration can make the account
        // quiescent, and a `pause` or `checkpoint_now` is waiting on the
        // checkpoint watch rather than on the ledger. Every other retirement and
        // abandonment path republishes quiescence; this one must too, or the
        // waiter sleeps for ever on a boundary that has actually been reached.
        if let Some(control) = self
            .control
            .as_ref()
            .and_then(crate::control::WeakSyncControl::upgrade)
        {
            control.publish_boundary_progress();
        }
        tracing::warn!(
            target: "bifrost.sync.changes",
            retired,
            "change stream dropped with unacknowledged batches; no live receiver can \
             acknowledge them, so their coverage debt is carried forward and the \
             consumer should reconcile from its last durable checkpoint"
        );
    }
}

/// The account's numbered change queues and observer broadcast.
///
/// A numbered receiver starts with an empty queue. A publication committed
/// when `n` numbers had been issued can reach only receivers numbered below
/// `n`. This lets the departure sweep find batches no reader can still reach.
///
/// A count, or a "has anyone left" epoch, answers correctly only when the
/// account passes through zero subscribers, and a consumer replaced by an
/// OVERLAPPING successor never does: A holds unacknowledged pages, B subscribes,
/// A drops, the count goes 1 -> 2 -> 1 without reaching zero, and B started
/// beyond A's pages.
///
/// # Why one mutex, and what it orders
///
/// The numbering is only exact if a batch's send and its stamp, a receiver's
/// queue subscription and its number, and a departing receiver's unregister and
/// its sweep are each ATOMIC with respect to the others. Three separate defects
/// came from approximating that:
///
/// - the last reader dropping between the send and the stamp swept an entry
///   whose `delivered_at` was still `None`, preserved it, and then nothing swept
///   it again - the page stayed charged against a replacement that could never
///   read it;
/// - a receiver subscribing between the send and a post-hoc `issued()` read got
///   counted as a possible reader of a batch it had joined beyond;
/// - a departing receiver that computed `min_live` and was then descheduled
///   swept with a stale answer, retiring a page a receiver which subscribed in
///   the gap was about to read.
///
/// One `Mutex` around all three makes the orders total, so the sweep is exact
/// rather than approximate. It is held across `broadcast::send` (non-blocking)
/// and across the coverage ledger's own lock; the lock order is delivery ->
/// coverage and never the reverse, because nothing in `PendingCoverage` reaches
/// back here.
///
/// Live changes use the shared numbered queue without charging the backfill
/// lane. Their publications need no backfill departure stamp. A live
/// publication sent by `PagePublisher` uses the coverage-guarded inventory
/// send, including checkpoint-free pages whose prefix Done will certify.
/// So does a live drive with a control, and a repair batch uses the
/// ledger-checked repair send; only token-free publications (a live drive
/// without a control) use [`Self::publish_acknowledgeable`].
/// Events nobody acknowledges - warnings, terminations -
/// send on [`Self::publish_unacked`] directly and share the delivery lock.
///
/// The raw broadcast sender is deliberately not exposed (no `sender()` accessor,
/// no `changes_tx` on the handle): a raw send bypasses the numbered-receiver
/// delivery guarantee and checkpoint registration. [`Self::with_ring_capacity`]
/// and [`Self::with_capacities`] build the channel inside the gate, so no raw
/// sender exists to bypass it; they are the only constructors outside this
/// crate's tests, and the engine's attach keeps a sentinel from
/// [`Self::observe`], never a raw receiver. Consumers subscribe through
/// [`Self::subscribe`] (numbered) or [`Self::observe`]; engine code publishes
/// through `PagePublisher` or [`Self::publish_unacked`].
#[derive(Debug)]
pub struct ChangeDelivery {
    state: StdMutex<SubscriberState>,
    queues: NumberedQueues,
}

/// Whether a caller-built event carries a `Change::MembershipGeneration` of its
/// own. A retirement is destructive and the engine announces it only through
/// the lineage-admitted sends (see `crate::cursor::lineage`), so every public
/// door that sends a caller's event unadmitted refuses one. The same doors
/// refuse a `Change::Inventory`: an entry is a walk page's observation and
/// reaches a consumer only through `PagePublisher::publish_inventory`.
/// Rebaseline markers likewise require engine admission. Provider
/// certificates are consumed by the live driver before publication.
fn carries_engine_change(event: &MultiplexerEvent) -> bool {
    if matches!(event.event.as_ref(), SyncEvent::CaughtUp { .. }) {
        tracing::error!("refusing a caller-built frontier certificate");
        return true;
    }
    let SyncEvent::Batch(batch) = event.event.as_ref() else {
        return false;
    };
    if batch
        .items
        .iter()
        .any(|item| matches!(item, bifrost_types::Change::MembershipGeneration(_)))
    {
        tracing::error!("refusing a caller-built retirement");
        return true;
    }
    if batch.items.iter().any(|item| {
        matches!(
            item,
            bifrost_types::Change::Inventory(_) | bifrost_types::Change::Rebaseline(_)
        )
    }) {
        tracing::error!("refusing a caller-built inventory entry or rebaseline marker");
        return true;
    }
    false
}

/// Required safety services for an inventory walk. The writer channel can be
/// served by an in-process test double; omission never selects weaker safety.
#[derive(Debug, Clone)]
pub struct PagePublisher {
    pub(crate) lane_generation: Option<crate::LaneGeneration>,
    pub(crate) delivery: Arc<ChangeDelivery>,
    pub(crate) control: crate::control::SyncControl,
    pub(crate) coverage: Arc<crate::cursor::PendingCoverage>,
    pub(crate) writer: WriterHandle,
    pub(crate) shutdown: CancellationToken,
}

/// What [`ChangeDelivery::publish_acknowledgeable_on`] did with a publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LedgerPublish {
    /// Sent while a numbered receiver was live.
    Delivered,
    /// Sent (or not) with no numbered receiver to acknowledge it.
    Undelivered,
    /// Not sent: the gate counts receivers against another ledger.
    LedgerMismatch,
}

/// Inventory forwarding keeps checkpoint-free pages under the same walk fence
/// as checkpoint registration. Broadcast acceptance alone proves no progress.
pub(crate) enum InventoryPublication {
    Published,
    Undelivered,
    Refused(crate::cursor::CoverageClaim),
    /// Not sent: the gate numbers its receivers against another ledger than
    /// the publisher's. The claim is handed back like a refusal's, but this is
    /// a wiring fault the caller surfaces as `Error::DeliveryLedgerMismatch`,
    /// with no invalidation warning sent through the foreign gate.
    LedgerMismatch(crate::cursor::CoverageClaim),
}

/// What [`PagePublisher::publish_page_claimed`] did with a page.
pub(crate) enum PagePublish {
    /// Registered and sent; whether a numbered receiver took delivery.
    Sent(bool),
    /// Refused by the fence, the lineage or the checkpoint shape; nothing sent.
    Refused(crate::cursor::CoverageClaim),
    /// Refused because the gate is bound to another ledger; nothing sent. The
    /// claim is the original one when the refusal came before registration,
    /// and an empty claim of the same generation when a registered token had
    /// to be retired (retirement already carries its debt on the ledger).
    LedgerMismatch(crate::cursor::CoverageClaim),
}

/// What [`ChangeDelivery::publish_inventory_if_fence`] did with an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FencedSend {
    /// Sent; whether a numbered receiver took delivery.
    Sent(bool),
    /// Refused by the fence or lineage; nothing sent.
    Refused,
    /// Refused because the gate is bound to another ledger; nothing sent.
    LedgerMismatch,
    /// Admitted by the fence, but delivery was closed (detach): nothing sent
    /// and no receiver can ever take it. Distinct from `Sent(false)`, an open
    /// gate with no numbered receiver, so a live drive installs no cursor for
    /// an event it never broadcast and ends quietly instead.
    Closed,
}

/// What an inventory page's acknowledgement may make durable; see
/// [`PagePublisher::publish_inventory`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum PageClaim<'a> {
    /// An ordinary page: its obligations only.
    Debt,
    /// The walk's last data page, carrying the walk's completion report.
    Terminal(&'a bifrost_types::InventoryCoverageReport),
    /// The walk's last data page, carrying a completion report that may not
    /// prove: it names more than the partition the walk requested. The page
    /// still ends its window, and the report's obligations are recorded under
    /// their own domain, but nothing is discharged.
    TerminalDebt(&'a bifrost_types::InventoryCoverageReport),
}

impl PageClaim<'_> {
    pub(crate) fn coverage_claim(
        self,
        page: &bifrost_types::InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
    ) -> crate::cursor::CoverageClaim {
        let (report, proves) = match self {
            Self::Debt => (page, false),
            Self::Terminal(report) => (report, true),
            Self::TerminalDebt(report) => (report, false),
        };
        let claim = crate::cursor::CoverageClaim::new(report.clone(), generation);
        if proves { claim } else { claim.debt_only() }
    }

    /// Whether this page ends its walk's window.
    pub(crate) fn closes_window(self) -> bool {
        matches!(self, Self::Terminal(_) | Self::TerminalDebt(_))
    }
}

impl PagePublisher {
    pub(crate) async fn reserve_page(
        &self,
        scope: &CursorScope,
        fence: crate::cursor::ScopeFence,
        release: impl FnOnce(),
    ) -> Result<DeliveryReservation, crate::Error> {
        self.delivery
            .reserve_until(
                &mut self.control.drive_boundary(),
                Some((&self.coverage, scope, fence)),
                Some(&self.shutdown),
                release,
            )
            .await
    }

    /// Both inventory front ends use this projection (each kept entry whole as
    /// `Change::Inventory`, then the removals) and fence-before-forward rule. The caller supplies only its accepted or minted checkpoint.
    ///
    /// `announced` is the identity generation the page belongs to, as the walk
    /// established it. For a scope the engine announces for (see
    /// `crate::cursor::lineage`), the page carries the
    /// `Change::MembershipGeneration` at its head and is admitted only while
    /// the scope's lineage names that generation; elsewhere it is ignored.
    ///
    /// `claim` decides what the page's acknowledgement may make durable.
    /// [`PageClaim::Debt`] is every ordinary page: its report's obligations
    /// are recorded, its completeness is not. A page has walked only a prefix
    /// of the domain its report names, and no provider coordinate lets it name
    /// that prefix (Gmail and Graph delta have none), so a `Complete` page
    /// report over the whole domain would discharge debt on ground the walk had
    /// not reached. [`PageClaim::Terminal`] is the last data page of a walk
    /// carrying that walk's completion report, which does describe the whole
    /// walk.
    ///
    /// `walk_watermark` is the scope's undelivered watermark when the walk
    /// began, for a backfill page; the receipt carries it so the ack writer
    /// can refuse the page's row and proof once a page of that walk has been
    /// recorded lost (see `acknowledge::walk_whole`). `None` for a page whose
    /// walk tracks no per-page loss.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_inventory<'a>(
        &self,
        reservation: DeliveryReservation,
        scope: &CursorScope,
        batch: &bifrost_types::InventoryBatch,
        entries: impl IntoIterator<Item = &'a bifrost_types::InventoryEntry>,
        removed: impl IntoIterator<Item = &'a bifrost_types::ObjectId>,
        checkpoint: Option<Checkpoint>,
        generation: crate::cursor::WalkGeneration,
        fence: crate::cursor::ScopeFence,
        announced: Option<&bifrost_types::IdentityGeneration>,
        claim: PageClaim<'_>,
        walk_watermark: Option<crate::cursor::UndeliveredMark>,
    ) -> Result<InventoryPublication, bifrost_types::AccountError> {
        if checkpoint.is_none() && self.coverage.scope_fence(scope) != fence {
            return Ok(InventoryPublication::Refused(
                crate::cursor::CoverageClaim {
                    lane_generation: None,
                    reports: Vec::new(),
                    generation,
                },
            ));
        }
        let removals = crate::inventory_walk::removals(scope, removed).inspect_err(|error| {
            self.delivery
                .publish_terminated(EventScope::Cursor(scope.clone()), error.clone());
        })?;
        let announced = crate::cursor::lineage::announced_generation(scope, announced);
        let head = announced
            .as_ref()
            .and_then(|generation| crate::cursor::lineage::announcement(scope, generation));
        let lineage = crate::cursor::coverage::LineageClaim::Announcing(announced);
        let synthetic = bifrost_types::Batch {
            items: head
                .into_iter()
                .chain(crate::inventory_walk::listed(entries))
                .chain(removals)
                .collect(),
            page_boundary: batch.page_boundary,
            server_latency: batch.server_latency,
            bytes_in: batch.bytes_in,
            checkpoint: checkpoint.clone(),
        };
        let event = MultiplexerEvent {
            scope: EventScope::Cursor(scope.clone()),
            event: Arc::new(SyncEvent::Batch(synthetic)),
            checkpoint: checkpoint.clone(),
            publication: None,
        };
        let reached = if checkpoint.is_some() {
            match self.register_and_send(
                Some(reservation),
                scope,
                event,
                claim.coverage_claim(&batch.coverage, generation),
                fence,
                &lineage,
                walk_watermark,
                None,
                None,
            ) {
                PagePublish::Sent(reached) => reached,
                PagePublish::Refused(claim) => return Ok(InventoryPublication::Refused(claim)),
                PagePublish::LedgerMismatch(claim) => {
                    return Ok(InventoryPublication::LedgerMismatch(claim));
                }
            }
        } else {
            let empty = crate::cursor::CoverageClaim {
                lane_generation: None,
                reports: Vec::new(),
                generation,
            };
            // This page belongs to the prefix Done would certify, even though
            // it has no standalone acknowledgement. Fusion must retry if lost.
            match reservation
                .admit(|admission| {
                    admission.publish_inventory_if_fence(
                        event,
                        &self.coverage,
                        scope,
                        fence,
                        &lineage,
                        None,
                    )
                })
                .unwrap_or(FencedSend::Closed)
            {
                FencedSend::Sent(reached) => reached,
                FencedSend::Closed => false,
                FencedSend::Refused => return Ok(InventoryPublication::Refused(empty)),
                FencedSend::LedgerMismatch => {
                    return Ok(InventoryPublication::LedgerMismatch(empty));
                }
            }
        };
        Ok(if reached {
            InventoryPublication::Published
        } else {
            InventoryPublication::Undelivered
        })
    }

    #[must_use]
    pub fn new(
        delivery: Arc<ChangeDelivery>,
        control: crate::control::SyncControl,
        writer: impl Into<WriterHandle>,
        shutdown: CancellationToken,
    ) -> Self {
        let coverage = control.publication_ledger();
        Self {
            delivery,
            control,
            coverage,
            writer: writer.into(),
            lane_generation: None,
            shutdown,
        }
    }

    /// Stamp every position this publisher mints with the lane generation the
    /// producer's input was read under. The generation must come from the same
    /// read as the position the walk resumes (or, for a fresh walk, the read
    /// that found the lane empty): `BackfillCheckpointWriter::lane_generation`
    /// for the backfill lane. The writer compares it with the stored lane, so a
    /// position of a lane retired since (a provider deletion, a discard, an
    /// account reset) is refused rather than resurrected.
    #[must_use]
    pub fn with_lane_generation(mut self, generation: crate::LaneGeneration) -> Self {
        self.lane_generation = Some(generation);
        self
    }

    #[must_use]
    pub fn coverage(&self) -> &Arc<crate::cursor::PendingCoverage> {
        &self.coverage
    }

    /// The one refusal for a backfill bound that numbers publications
    /// against a different ledger than this publisher. Every backfill entry
    /// point checks here, logs once, and refuses rather than panicking, so a
    /// user sees a stalled walk instead of a crashed sync engine.
    #[must_use]
    pub(crate) fn shares_bound_ledger(
        &self,
        bound: &crate::engine::backfill_bound::BackfillBound,
    ) -> bool {
        let same = Arc::ptr_eq(&self.coverage, bound.coverage());
        if !same {
            tracing::error!("refusing backfill bound using a different coverage ledger");
        }
        same
    }

    pub(crate) fn publish_marker(
        &self,
        reservation: DeliveryReservation,
        mut event: MultiplexerEvent,
        watermark: crate::cursor::UndeliveredMark,
        fence: crate::cursor::ScopeFence,
    ) -> bool {
        let checkpoint = match event.checkpoint.clone() {
            Some(checkpoint @ bifrost_types::Checkpoint::Backfill(_)) => checkpoint,
            _ => {
                tracing::error!("refusing invalid backfill marker");
                return false;
            }
        };
        let scope = match &checkpoint {
            bifrost_types::Checkpoint::Backfill(cursor) => cursor.scope.clone(),
            _ => return false,
        };
        // Claim the pairing before minting: a registration can supersede an
        // entry already outstanding on this ledger, and retiring the new
        // token afterwards would not restore it.
        if !self.delivery.claim_ledger(&self.coverage) {
            return false;
        }
        reservation
            .admit(|admission| {
                let Ok(mut id) = self.control.publish_walk_marker_if_fence(
                    checkpoint,
                    watermark,
                    fence,
                    self.lane_generation,
                ) else {
                    return false;
                };
                admission.rank(&self.coverage, &mut id);
                event.publication = Some(id.clone());
                let reached = matches!(
                    admission.publish_inventory_if_fence(
                        event,
                        &self.coverage,
                        &scope,
                        fence,
                        &crate::cursor::coverage::LineageClaim::Current,
                        None,
                    ),
                    FencedSend::Sent(true)
                );
                if !reached {
                    self.coverage.note_undelivered_publication(&id);
                    self.control.retire_publication(id);
                }
                reached
            })
            .unwrap_or(false)
    }

    /// Register against the walk's original fence, recheck under the send guard,
    /// then send and retire an unreachable publication synchronously. Cancellation cannot split these
    /// steps. A mail user must get a retry rather than a completed empty folder.
    ///
    /// The page announces no identity generation, so it is admitted only on a
    /// scope with no scope lineage (see `crate::cursor::lineage`); a page of a
    /// scope that has one is refused like a stale fence, its claim handed back.
    /// So is a page whose batch carries a `Change::MembershipGeneration` of its
    /// own: a retirement is the engine's to announce, under a lineage it began.
    ///
    /// A delivery gate whose numbered receivers are counted against another
    /// ledger than this publisher's control is refused the same way (logged
    /// as a wiring fault): counting B's receivers for a token A minted would
    /// leave A waiting for an acknowledgement nobody can send.
    ///
    /// `scope` is the scope the page belongs to, and a checkpoint naming any
    /// other is refused before anything is minted: registration keys by the
    /// checkpoint's own scope and an acknowledgement routes by it, so a page of
    /// one scope carrying another's position could make that position durable.
    pub fn publish_page(
        &self,
        scope: &CursorScope,
        event: MultiplexerEvent,
        claim: crate::cursor::CoverageClaim,
        fence: crate::cursor::ScopeFence,
    ) -> Result<bool, crate::cursor::CoverageClaim> {
        if carries_engine_change(&event) {
            return Err(claim);
        }
        match self.publish_page_claimed(
            scope,
            event,
            claim,
            fence,
            &crate::cursor::coverage::LineageClaim::Announcing(None),
            None,
            None,
        ) {
            PagePublish::Sent(reached) => Ok(reached),
            PagePublish::Refused(claim) | PagePublish::LedgerMismatch(claim) => Err(claim),
        }
    }

    /// [`Self::publish_page`] for a page that claims a lineage: registration
    /// and send are both admitted against it. `chain` places a change
    /// position in its row ancestry (`cursor::chain`); only a fusion
    /// terminal passes one.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_page_claimed(
        &self,
        scope: &CursorScope,
        event: MultiplexerEvent,
        claim: crate::cursor::CoverageClaim,
        fence: crate::cursor::ScopeFence,
        lineage: &crate::cursor::coverage::LineageClaim,
        reserved: Option<(DeliveryReservation, Option<bifrost_types::Change>)>,
        chain: Option<crate::cursor::ChainPosition>,
    ) -> PagePublish {
        let (reservation, lead) = reserved.map_or((None, None), |(reservation, lead)| {
            (Some(reservation), lead)
        });
        self.register_and_send(
            reservation,
            scope,
            event,
            claim,
            fence,
            lineage,
            None,
            lead,
            chain,
        )
    }

    /// [`Self::publish_page_claimed`] with the walk's undelivered watermark
    /// stamped into the receipt (see [`Self::publish_inventory`]).
    #[allow(clippy::too_many_arguments)]
    fn register_and_send(
        &self,
        reservation: Option<DeliveryReservation>,
        scope: &CursorScope,
        mut event: MultiplexerEvent,
        claim: crate::cursor::CoverageClaim,
        fence: crate::cursor::ScopeFence,
        lineage: &crate::cursor::coverage::LineageClaim,
        walk_watermark: Option<crate::cursor::UndeliveredMark>,
        lead: Option<bifrost_types::Change>,
        chain: Option<crate::cursor::ChainPosition>,
    ) -> PagePublish {
        let Some(checkpoint) = event.checkpoint.clone() else {
            tracing::error!("refusing page without checkpoint");
            return PagePublish::Refused(claim);
        };
        let backfill = matches!(checkpoint, bifrost_types::Checkpoint::Backfill(_));
        if !matches!(
            checkpoint,
            bifrost_types::Checkpoint::Backfill(_) | bifrost_types::Checkpoint::Change(_)
        ) {
            tracing::error!("refusing unsupported page checkpoint");
            return PagePublish::Refused(claim);
        }
        // The event's own label must name the scope too, or a page published
        // as A could carry (and, once acknowledged, advance) B's position.
        if crate::engine_errors::names_foreign_scope(Some(&checkpoint), scope)
            || event.scope != EventScope::Cursor(scope.clone())
        {
            tracing::error!("refusing a page checkpoint naming another scope");
            return PagePublish::Refused(claim);
        }
        // Claim the pairing before minting: registration can supersede an
        // entry already outstanding on this ledger, and retiring the new token
        // afterwards would not restore it. Once claimed, the gate cannot bind
        // elsewhere before the send.
        if !self.delivery.claim_ledger(&self.coverage) {
            return PagePublish::LedgerMismatch(claim);
        }
        let terminal = reservation.is_some() && matches!(event.event.as_ref(), SyncEvent::Done(_));
        let Some(reservation) = reservation.or_else(|| self.delivery.try_reserve()) else {
            return PagePublish::Refused(claim);
        };
        let mut claim = claim;
        claim.lane_generation = self.lane_generation;
        let generation = claim.generation;
        let mut claim = Some(claim);
        reservation
            .admit(|admission| {
                let claim = claim.take().expect("admit runs once");
                let mut id = match self.control.publish_checkpoint_if_fence_at(
                    checkpoint,
                    claim,
                    fence,
                    lineage,
                    walk_watermark,
                    terminal,
                    chain,
                ) {
                    Ok(id) => id,
                    Err(claim) => return PagePublish::Refused(claim),
                };
                admission.rank(&self.coverage, &mut id);
                event.publication = Some(id.clone());
                let sent = admission.publish_inventory_if_fence(
                    event,
                    &self.coverage,
                    scope,
                    fence,
                    lineage,
                    lead,
                );
                let reached = sent == FencedSend::Sent(true);
                if !reached {
                    // Keep the discard even if detach just closed delivery. Closing
                    // delivery does not fence acknowledgements of already sent pages
                    // or prove retained resume rows stop before this unsent page.
                    // Retiring only its receipt cannot establish that proof. Users
                    // expect a replay rather than a resume that could skip messages.
                    // A close landing between the claim and this send is not ordered
                    // against registration, and need not be: a same-stream page this
                    // one folded stays acknowledgeable, and its acknowledgement commits
                    // its own prefix's debt (`ClaimLookup::Folded`), so retiring here
                    // loses only proof, which costs a re-walk.
                    if backfill {
                        self.coverage.note_undelivered_publication(&id);
                    }
                    self.control.retire_publication(id);
                }
                if sent == FencedSend::LedgerMismatch {
                    // Retirement carried the claim's debt on this ledger; handing the
                    // claim back as well would record it twice.
                    return PagePublish::LedgerMismatch(crate::cursor::CoverageClaim {
                        lane_generation: None,
                        reports: Vec::new(),
                        generation,
                    });
                }
                PagePublish::Sent(reached)
            })
            .unwrap_or_else(|| PagePublish::Refused(claim.expect("closed before admission")))
    }
}

/// Sequence in one delivery gate's subscriber set. Only subscription admission
/// advances it; coverage may compare snapshots but cannot mint subscribers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ReceiverSequence(u64);

impl ReceiverSequence {
    fn admit(&mut self) {
        self.0 += 1;
    }

    #[cfg(test)]
    pub(crate) const fn for_test(value: u64) -> Self {
        Self(value)
    }
}

#[derive(Debug)]
struct SubscriberState {
    tx: Option<broadcast::Sender<MultiplexerEvent>>,
    numbered: std::collections::BTreeMap<ReceiverSequence, queue::QueueSender>,
    /// How many consumer receivers this account has ever handed out.
    next: ReceiverSequence,
    /// Bound by the first numbered subscription; this ledger alone owns membership.
    coverage: Option<Arc<crate::cursor::PendingCoverage>>,
    /// The Topology marker issuance, ordered with every send under this lock.
    topology: topology::Issuance,
}

impl Default for SubscriberState {
    fn default() -> Self {
        Self {
            tx: None,
            numbered: Default::default(),
            next: ReceiverSequence(0),
            coverage: None,
            topology: topology::Issuance::default(),
        }
    }
}

impl SubscriberState {
    /// Enqueue a Topology marker to `only` (one receiver) or to every live
    /// numbered receiver and the observer ring (the demand-free copy,
    /// `Marker::observed`, which yields no `TopologyToken`). Never waits: each copy takes
    /// a forced advisory permit, so marker backlog grows by one per issuance
    /// for a reader that has stopped reading (bounded by cutovers, departures
    /// and demand changes). A destructive marker records who holds it.
    fn send_marker(
        &mut self,
        queues: &NumberedQueues,
        marker: &topology::Marker,
        only: Option<ReceiverSequence>,
    ) {
        let targets: Vec<ReceiverSequence> = match only {
            Some(seq) => vec![seq],
            None => self.numbered.keys().copied().collect(),
        };
        let mut reached = Vec::new();
        for seq in targets {
            let Some(sender) = self.numbered.get(&seq) else {
                continue;
            };
            let Some(permit) = queues.force_advisory() else {
                continue;
            };
            if sender
                .send(QueuedPublication::new(
                    None,
                    marker.event.clone(),
                    Arc::new(permit),
                ))
                .is_ok()
            {
                reached.push(seq);
            }
        }
        if only.is_none() {
            self.broadcast(marker.observed.clone());
        }
        if !reached.is_empty() {
            crate::telemetry::publication("topology", marker.destructive);
        }
        if marker.destructive {
            self.topology.held_by(reached);
        }
    }
    /// Whether this gate numbers its receivers against a ledger other than
    /// `coverage`. An unbound gate is bound to nothing and admits any ledger:
    /// it has no numbered receiver, so a send through it reads as undelivered.
    fn bound_elsewhere(&self, coverage: &crate::cursor::PendingCoverage) -> bool {
        self.coverage
            .as_ref()
            .is_some_and(|bound| !std::ptr::eq(Arc::as_ptr(bound), coverage))
    }

    fn enqueue(
        &self,
        permit: tokio::sync::OwnedSemaphorePermit,
        lead: Option<&MultiplexerEvent>,
        event: &MultiplexerEvent,
    ) {
        if self.numbered.is_empty() {
            return;
        }
        let permit = Arc::new(permit);
        for sender in self.numbered.values() {
            sender
                .send(QueuedPublication::new(
                    lead.cloned(),
                    event.clone(),
                    Arc::clone(&permit),
                ))
                .expect("numbered receiver drops under the delivery lock");
        }
        // Before telemetry and the observer broadcast, still under the
        // delivery lock: the rank a numbered receiver now holds is never
        // handed to a later mint (`PendingCoverage::rank_numbered_send`).
        if let (Some(coverage), Some(id)) = (&self.coverage, &event.publication) {
            coverage.numbered_send_reached(id);
        }
        #[cfg(feature = "metrics")]
        record_publication(event);
    }

    /// Put a copy of `event` on the observer ring, returning how many ring
    /// receivers took it. Every ring write goes through here.
    ///
    /// The copy never carries an acknowledgement token: observers certify
    /// nothing, and the ring is lossy, so an observer can lose an
    /// announcement lead and still hold the terminal `Done` after it. A token
    /// on that copy would be the one way a send that reached no numbered
    /// receiver - whose registration is retired - could still be resolved by
    /// the writer's receipt fallback and persisted. Stripping it here makes
    /// the "observer acks are a contract violation" rule structural instead
    /// of a convention. The checkpoint stays: it is inert without a token
    /// (`SyncEngine::ack` takes only an `AckToken`) and an observer may read
    /// progress from it. A Topology marker reaches here only as its
    /// demand-free copy, so no ring event yields a `TopologyToken` either.
    fn broadcast(&self, mut event: MultiplexerEvent) -> usize {
        event.publication = None;
        debug_assert!(
            event.topology_token().is_none(),
            "a ring copy must not carry a topology acknowledgement token"
        );
        self.tx
            .as_ref()
            .map_or(0, |tx| tx.send(event).unwrap_or_default())
    }

    fn min_live(&self) -> Option<ReceiverSequence> {
        self.coverage
            .as_ref()
            .and_then(|coverage| coverage.min_live_receiver())
    }
}

/// Outcome of a publication that carries no acknowledgement obligation.
/// The count includes observer and sentinel receivers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[must_use]
pub enum UnackedPublication {
    /// Delivery accepted the event for this many receivers.
    Published(usize),
    /// No receiver accepted the event.
    NoReceivers,
    /// The event carried evidence or data that requires a guarded send.
    Refused,
}

impl ChangeDelivery {
    /// Build a gate that owns its observer broadcast ring of `ring` events,
    /// with the default numbered capacity. No raw sender exists outside the
    /// gate, so every send passes its guards. A caller that needs the ring to
    /// stay open while no consumer subscribes keeps a receiver from
    /// [`Self::observe`].
    ///
    /// # Panics
    ///
    /// Panics if `ring` is zero or exceeds the broadcast channel's limit.
    #[must_use]
    pub fn with_ring_capacity(ring: usize) -> Self {
        Self::with_capacities(ring, crate::MultiplexerConfig::default().changes_capacity)
    }

    /// Build a gate that owns its observer ring of `ring` events and a
    /// lossless numbered queue of exactly `numbered` publication units. The
    /// engine passes its configured `changes_capacity` to both.
    ///
    /// # Panics
    ///
    /// Panics if either capacity is zero, if `ring` exceeds the broadcast
    /// channel's limit, or if `numbered` exceeds Tokio's semaphore limit.
    #[must_use]
    pub fn with_capacities(ring: usize, numbered: usize) -> Self {
        let (tx, _) = broadcast::channel(ring);
        Self {
            queues: NumberedQueues::new(numbered),
            state: StdMutex::new(SubscriberState {
                tx: Some(tx),
                ..SubscriberState::default()
            }),
        }
    }

    /// Close delivery even when workers or callers retain this gate's Arc.
    /// Buffered events remain readable; subsequent subscriptions are closed.
    /// Call synchronously when detach removes the slot, before worker teardown.
    pub fn close(&self) {
        let mut state = self.guard();
        state.tx.take();
        state.numbered.clear();
        self.queues.close();
    }

    /// Whether [`Self::close`] has run. A point-in-time read: the fenced send
    /// still answers `Closed` for a close landing after it.
    pub(crate) fn is_closed(&self) -> bool {
        self.guard().tx.is_none()
    }

    fn receiver(state: &SubscriberState) -> broadcast::Receiver<MultiplexerEvent> {
        if let Some(tx) = &state.tx {
            tx.subscribe()
        } else {
            let (tx, receiver) = broadcast::channel(1);
            drop(tx);
            receiver
        }
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, SubscriberState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Publish status that carries no acknowledgement obligation. Advisory
    /// traffic has a separate bounded allowance at numbered receivers.
    /// Data requires a reserved publication.
    /// Acceptance cannot justify cursor advancement.
    pub fn publish_unacked(&self, event: MultiplexerEvent) -> UnackedPublication {
        let payload_unacked = match event.event.as_ref() {
            SyncEvent::Batch(batch) => batch.checkpoint.is_none(),
            SyncEvent::Done(checkpoint) => checkpoint.is_none(),
            _ => true,
        };
        if event.checkpoint.is_some() || event.publication.is_some() || !payload_unacked {
            tracing::error!("refusing unregistered checkpoint publication");
            return UnackedPublication::Refused;
        }
        // Nor a retirement.
        if carries_engine_change(&event) {
            return UnackedPublication::Refused;
        }
        self.send_unacked(&self.guard(), event)
    }

    pub(crate) fn publish_status_if_fence(
        &self,
        event: MultiplexerEvent,
        coverage: &crate::cursor::PendingCoverage,
        scope: &CursorScope,
        fence: crate::cursor::ScopeFence,
        lineage: &crate::cursor::coverage::LineageClaim,
    ) -> bool {
        let state = self.guard();
        state.tx.is_some()
            && !state.bound_elsewhere(coverage)
            && coverage
                .with_scope_fence(scope, fence, None, lineage, false, || {
                    self.send_unacked(&state, event)
                })
                .is_some()
    }

    fn send_unacked(&self, state: &SubscriberState, event: MultiplexerEvent) -> UnackedPublication {
        if state.tx.is_none() {
            return UnackedPublication::NoReceivers;
        }
        // Data needs a reservation even when it carries no checkpoint.
        if matches!(
            event.event.as_ref(),
            SyncEvent::Batch(_) | SyncEvent::Done(_)
        ) {
            return UnackedPublication::Refused;
        }
        let permit = if matches!(event.event.as_ref(), SyncEvent::Terminated(_)) {
            self.queues.force_advisory()
        } else {
            self.queues.try_advisory()
        };
        let numbered = permit.map_or(0, |permit| {
            state.enqueue(permit, None, &event);
            state.numbered.len()
        });
        let accepted = numbered + state.broadcast(event);
        if accepted == 0 {
            UnackedPublication::NoReceivers
        } else {
            UnackedPublication::Published(accepted)
        }
    }

    /// Announce a warning without an acknowledgement obligation.
    pub fn publish_warning(&self, scope: EventScope, mut warning: bifrost_types::Warning) {
        // The publisher supplies the affected delivery domain even when the
        // warning has no narrower identity. Keep that account attribution so
        // users can locate an advisory in their account, while preserving any
        // more specific identity the producer supplied. Account here does not
        // claim that every cursor failed or authorize account-wide recovery.
        if warning.scope.is_none() {
            warning.scope = Some(match &scope {
                EventScope::Cursor(scope) => bifrost_types::ErrorScope::Cursor(scope.clone()),
                EventScope::Account => bifrost_types::ErrorScope::Account,
            });
        }
        // This constructor cannot carry checkpoint evidence. Status delivery is
        // advisory and does not advance a cursor when no receiver is present.
        let _ = self.publish_unacked(MultiplexerEvent::unacked(
            scope,
            Arc::new(SyncEvent::Warning(warning)),
        ));
    }

    /// Announce termination without an acknowledgement obligation.
    pub fn publish_terminated(&self, scope: EventScope, error: bifrost_types::AccountError) {
        // This constructor cannot carry checkpoint evidence. Status delivery is
        // advisory and does not advance a cursor when no receiver is present.
        let _ = self.publish_unacked(MultiplexerEvent::unacked(
            scope,
            Arc::new(SyncEvent::Terminated(error)),
        ));
    }

    /// Claim this gate and `coverage` as one pair for a producer about to
    /// register on `coverage`, answering whether it may. A refusal is a
    /// producer wiring fault and is logged here, once per refused call.
    ///
    /// A gate bound to `coverage` admits. A gate bound to another ledger
    /// refuses. An UNBOUND gate is bound to `coverage` here, exactly as a first
    /// numbered subscription would bind it, and refuses if `coverage` already
    /// belongs to another gate. The pairing is established by the producer
    /// handing the two over together, independently of fence admission,
    /// receiver presence, open or closed delivery, and send success: a
    /// later subscriber with another ledger, or another gate on this ledger,
    /// is refused like any second pairing.
    ///
    /// Producers ask this before they register, because a registration can
    /// supersede an entry already outstanding on the ledger and retiring the
    /// new token afterwards does not restore it. Merely checking an unbound
    /// gate left two holes: a ledger already delivering through its real gate
    /// could have an outstanding page folded by a registration sent through a
    /// second, receiverless gate; and a foreign first subscriber could bind the
    /// gate between the check and the send. Binding here closes both: once the
    /// pair is claimed no other gate can hold outstanding deliveries on the
    /// ledger, and the gate cannot be bound elsewhere. Lock order is the one
    /// `subscribe` takes, delivery lock then the ledger's owner slot.
    #[must_use]
    pub(crate) fn claim_ledger(
        self: &Arc<Self>,
        coverage: &Arc<crate::cursor::PendingCoverage>,
    ) -> bool {
        let mut state = self.guard();
        let admitted = match &state.coverage {
            Some(bound) => Arc::ptr_eq(bound, coverage),
            None if coverage.bind_delivery(self) => {
                state.coverage = Some(Arc::clone(coverage));
                true
            }
            None => false,
        };
        drop(state);
        if !admitted {
            tracing::error!("refusing a publication minted on a different coverage ledger");
        }
        admitted
    }

    /// Wait for space in the whole fan-out. Dropping the wait or the returned
    /// reservation leaves no registration or cursor behind.
    pub async fn reserve(self: &Arc<Self>) -> Option<DeliveryReservation> {
        let permit = self.queues.reserve().await?;
        Some(DeliveryReservation {
            delivery: Arc::clone(self),
            permit,
        })
    }

    pub(crate) async fn reserve_until(
        self: &Arc<Self>,
        boundary: &mut crate::cancel::BoundaryView,
        fence: Option<(
            &crate::cursor::PendingCoverage,
            &CursorScope,
            crate::cursor::ScopeFence,
        )>,
        shutdown: Option<&CancellationToken>,
        release: impl FnOnce(),
    ) -> Result<DeliveryReservation, crate::Error> {
        use crate::Error;
        tokio::select! {
            biased;
            () = async {
                match shutdown {
                    Some(shutdown) => shutdown.cancelled().await,
                    None => std::future::pending().await,
                }
            } => Err(Error::ShuttingDown),
            error = boundary.publication_interrupted() => Err(error),
            () = async {
                match fence {
                    Some((coverage, scope, fence)) => coverage.fence_moved(scope, fence).await,
                    None => std::future::pending().await,
                }
            } => Err(Error::Superseded),
            reserved = async {
                if let Some(reserved) = self.try_reserve() {
                    return Some(reserved);
                }
                release();
                self.reserve().await
            } => reserved.ok_or(Error::ShuttingDown),
        }
    }

    /// Reserve without parking, so a producer can keep its scheduler admission
    /// when the fan-out has space.
    #[must_use]
    pub fn try_reserve(self: &Arc<Self>) -> Option<DeliveryReservation> {
        let permit = self.queues.try_reserve()?;
        Some(DeliveryReservation {
            delivery: Arc::clone(self),
            permit,
        })
    }

    fn try_admit(&self) -> Option<DeliveryAdmission<'_>> {
        self.admit(self.queues.try_reserve()?)
    }

    fn admit(&self, permit: tokio::sync::OwnedSemaphorePermit) -> Option<DeliveryAdmission<'_>> {
        let state = self.guard();
        state.tx.as_ref()?;
        Some(DeliveryAdmission {
            state,
            permit: Some(permit),
        })
    }

    /// Immediately attempt to queue and stamp a backfill batch in one step.
    /// If the queue is full, returns `false`. Producers that must wait for
    /// space use [`Self::reserve`] before minting the publication.
    ///
    /// Returns whether a NUMBERED receiver took delivery - see
    /// [`Self::publish_acknowledgeable`] for why that, and not the broadcast's
    /// own count, is the answer a publisher needs.
    ///
    /// Sends nothing and returns `false` when this gate numbers its receivers
    /// against a ledger other than `coverage`, or when the event's own token
    /// was not minted by `coverage`: either pairing would stamp a token with
    /// receiver numbers no ledger that holds it can sweep, so the token's
    /// checkpoint would wait for an acknowledgement nobody can send. On any
    /// `false` the caller retires the token on the ledger that minted it.
    ///
    /// The token judged is the one the event carries, not one supplied beside
    /// it: a separate argument let a replayed event forward a foreign token
    /// past a check made on a different (or absent) one.
    pub fn publish_backfill(
        &self,
        event: MultiplexerEvent,
        coverage: &crate::cursor::PendingCoverage,
    ) -> bool {
        let Some(admission) = self.try_admit() else {
            return false;
        };
        admission.publish_backfill(event, coverage)
    }

    /// Immediately attempt to queue a token-free publication and report
    /// whether it reached a numbered receiver. If the queue is full, returns
    /// `false`. Use [`Self::reserve`] to wait for capacity. Every token-bearing publication goes
    /// through a door that names its minting ledger instead: inventory pages,
    /// markers and controlled live drives through the fenced send, repair
    /// batches through the repair send, backfill through
    /// [`Self::publish_backfill`].
    ///
    /// The broadcast's own delivery count cannot answer that. It counts the
    /// slot's sentinel and every observer alongside the receivers that may
    /// acknowledge, so "more than the sentinel" was satisfied by an observer
    /// alone: a page it took delivery of was judged delivered, stayed
    /// registered, and could never be answered for once the acknowledger had
    /// gone. The live set here holds exactly the numbered receivers, and a
    /// numbered receiver's queue is destroyed only
    /// under this lock ([`Self::depart`]), so a send made while the set is
    /// non-empty reached one of them - and a send made while it is empty
    /// reached nobody who can acknowledge, whatever else it reached.
    ///
    /// Events that expect no acknowledgement - warnings, terminations - go on
    /// [`Self::publish_unacked`] directly and share the delivery lock.
    ///
    /// This door names no ledger, so it refuses (sends nothing, answers
    /// `false`) an event that carries an acknowledgement token. A token is
    /// the only thing a ledger can be charged or answered through: the writer
    /// acknowledges nothing without one and receipt marking reads it. With no
    /// token to misattribute, a gate bound to another ledger is harmless here;
    /// with one, it could report a token ledger A minted as delivered on gate
    /// B's receivers, which is why every token-bearing door
    /// ([`Self::publish_backfill`], the crate's fenced and repair sends) takes
    /// the minting ledger and refuses a gate bound elsewhere. Its in-crate
    /// caller, a live drive without a control, never mints a token; a token
    /// reaches an outside caller only on an event it received, and replaying
    /// that through another gate is exactly what is refused.
    pub fn publish_acknowledgeable(&self, event: MultiplexerEvent) -> bool {
        let Some(admission) = self.try_admit() else {
            return false;
        };
        admission.publish_acknowledgeable(event)
    }

    /// Order inventory pages, live changes and checkpoint markers with reset
    /// and lineage begin under the fence owner. Only `Sent` sent anything.
    ///
    /// A gate bound to a ledger other than `coverage` is refused before the
    /// fence is consulted, under the same lock as the send, so a first
    /// subscription cannot bind it between the check and the send.
    ///
    /// `announcement`, when present, is sent on a checkpoint-free page of its
    /// own just before `event`, inside the same fence admission and the same
    /// delivery lock: the pair is one decision, so no gate-managed receiver can
    /// subscribe between them and receive the event without the announcement
    /// that precedes it, and a fence move cannot admit one and refuse the
    /// other. Only the event's send answers whether a numbered receiver took
    /// delivery; a numbered receiver live for the first send is live for the
    /// second, since departure needs this lock. It is a `Change`, not an
    /// event, so a caller cannot slip a second checkpoint or token past the
    /// admission that describes only `event`.
    #[cfg(test)]
    pub(crate) fn publish_inventory_if_fence(
        &self,
        event: MultiplexerEvent,
        coverage: &crate::cursor::PendingCoverage,
        scope: &CursorScope,
        fence: crate::cursor::ScopeFence,
        lineage: &crate::cursor::coverage::LineageClaim,
        announcement: Option<bifrost_types::Change>,
    ) -> FencedSend {
        let Some(admission) = self.try_admit() else {
            return if self.is_closed() {
                FencedSend::Closed
            } else {
                FencedSend::Refused
            };
        };
        admission.publish_inventory_if_fence(event, coverage, scope, fence, lineage, announcement)
    }

    /// Whether any NUMBERED receiver is live: the subscriber gate's question.
    ///
    /// A cold-start producer parks until a consumer that can acknowledge is
    /// present. The broadcast's receiver count used to stand in for this, and
    /// an observer satisfied it - the gate opened, the walk ran its pages into
    /// the observer, and the acknowledger, joining at the ring's tail
    /// afterwards, could never see them.
    #[must_use]
    pub fn has_numbered_subscriber(&self) -> bool {
        self.guard().min_live().is_some()
    }

    /// Hand out an OBSERVER on the account's change stream: a receiver that
    /// reads the best-effort broadcast ring and is never waited on.
    ///
    /// Unnumbered, so it is invisible to the subscriber gate, to the delivery
    /// decision above, and to the backfill bound; it carries no control handle,
    /// so its lag warns without abandoning anything; and it carries no coverage
    /// handle, so its read and its departure touch no ledger. The delivery lock
    /// orders its subscription against close without updating membership.
    ///
    /// Held WEAK-free on purpose: an observer keeps no reference back here at
    /// all, so it cannot keep the sender alive past `close` any more than a
    /// numbered receiver can.
    #[must_use]
    pub fn observe(&self) -> ChangesReceiver {
        ChangesReceiver {
            inner: Some(Self::receiver(&self.guard())),
            numbered: None,
            control: None,
            subscription: None,
            coverage: None,
        }
    }

    /// Hand out a numbered receiver on the account's change stream.
    ///
    /// The receiver holds a WEAK reference back here. A strong one would keep
    /// this type - and therefore the broadcast `Sender` it owns - alive for as
    /// long as any consumer held a receiver, so a consumer draining the ring
    /// after `detach` would wait in `recv()` for ever instead of seeing
    /// `Closed`: it would be keeping the last sender alive itself. The engine
    /// closes delivery explicitly at detach, including when a slot Arc survives.
    ///
    /// The receiver's coverage ledger is `control`'s publication ledger, so a
    /// receiver's departure always wakes the control whose ledger it sweeps;
    /// there is no control-less numbered subscription, whose departure could
    /// leave a `pause` or `checkpoint_now` waiter asleep. The control is held
    /// weak (see `ChangesReceiver::control`).
    ///
    /// The first subscription binds the ledger; all later ones must come from
    /// a control over the same Arc. A mismatch is refused with an immediately
    /// closed, unnumbered receiver, leaving the existing ledger and
    /// subscribers intact. A ledger already bound to another delivery gate is
    /// refused the same way; neither refusal binds anything.
    /// Numbered receivers always participate in the bound ledger.
    pub fn subscribe(self: &Arc<Self>, control: crate::control::SyncControl) -> ChangesReceiver {
        let coverage = control.publication_ledger();
        let mut state = self.guard();
        if state.tx.is_none() {
            return ChangesReceiver {
                inner: Some(Self::receiver(&state)),
                numbered: None,
                control: None,
                subscription: None,
                coverage: None,
            };
        }
        // One delivery gate cannot number receivers against different ledgers.
        // Binding under the send/depart lock preserves the existing lock order.
        // `bind_delivery` is permanent, so it runs only once the gate side
        // has been checked.
        let refusal = if let Some(bound) = &state.coverage {
            (!Arc::ptr_eq(bound, &coverage))
                .then_some("refusing change subscription with a different coverage ledger")
        } else if !coverage.bind_delivery(self) {
            Some(
                "refusing change subscription with a coverage ledger bound to another delivery gate",
            )
        } else {
            state.coverage = Some(Arc::clone(&coverage));
            None
        };
        if let Some(reason) = refusal {
            // A substitute ledger or gate would route departure accounting
            // away from the publications actually delivered. Users expect
            // a refused stream, never acknowledgements against another account.
            tracing::error!("{reason}");
            let (tx, inner) = broadcast::channel(1);
            drop(tx);
            return ChangesReceiver {
                inner: Some(inner),
                numbered: None,
                control: None,
                subscription: None,
                coverage: None,
            };
        }
        // Subscribe INSIDE the lock: a receiver created here is numbered against
        // exactly the set of batches already sent, with no window in which a
        // send could slip between the two and be mis-attributed.
        let seq = state.next;
        let (sender, reader) = QueueReader::channel();
        state.numbered.insert(seq, sender);
        state.next.admit();
        coverage.receiver_joined(seq);
        // The receiver's first item, inside the lock that numbers it, so no
        // data is ordered between registration and its bootstrap: the
        // current Topology marker (destructive if no live receiver can act
        // on an outstanding one, else the provenance snapshot).
        if let Some(marker) = state.topology.for_subscriber() {
            state.send_marker(&self.queues, &marker, Some(seq));
        }
        drop(state);
        ChangesReceiver {
            inner: None,
            numbered: Some(reader),
            control: Some(control.downgrade()),
            subscription: Some((Arc::downgrade(self), seq)),
            coverage: Some(coverage),
        }
    }

    /// A receiver is gone: destroy it, unregister it, and retire every published
    /// backfill batch no remaining receiver can reach - all under one lock.
    ///
    /// Drop the transport here, before the sweep decides. This returns any
    /// unread queue permits and prevents a publication from counting a departing
    /// reader. Registration and destruction share the mutex that orders sends.
    ///
    /// Returns how many were retired, for the caller's warning.
    fn depart(&self, seq: ReceiverSequence, numbered: Option<QueueReader>) -> usize {
        let mut state = self.guard();
        state.numbered.remove(&seq);
        drop(numbered);
        let coverage = state.coverage.as_deref();
        // Recompute the charge for the departing sequence first. A page this
        // receiver read is settled by its departure; a page it never read stops
        // being charged to it, so a producer parked behind a slow reader that
        // walked away resumes instead of waiting out the attachment. The sweep
        // then judges, in the same ledger transition, what no
        // remaining receiver can acknowledge at all. Run while still holding
        // this lock, so no concurrent subscribe can make that answer stale and
        // no concurrent publish can stamp a batch against a numbering the sweep
        // has not seen.
        let retired = coverage.map_or(0, |coverage| coverage.receiver_departed(seq));
        // The last holder of an unacknowledged destructive marker left: no
        // receiver can act on it, so it is reissued at the current stream
        // position to those still live.
        if let Some(marker) = state.topology.departed(seq) {
            state.send_marker(&self.queues, &marker, None);
        }
        drop(state);
        retired
    }

    /// A committed discovery (attach or cutover). Every live numbered
    /// receiver gets its marker before anything published after this call.
    /// The caller holds whatever orders this against the incarnation's data
    /// (the cutover's registry critical section).
    pub(crate) fn install_topology(&self, evidence: bifrost_types::TopologyEvidence) {
        let mut state = self.guard();
        if state.tx.is_none() {
            return;
        }
        let marker = state.topology.install(evidence);
        state.send_marker(&self.queues, &marker, None);
    }

    /// The writer's outstanding account demand. A new demand reaches every
    /// live receiver at once as a destructive marker.
    pub(crate) fn set_topology_demand(&self, demand: Option<uuid::Uuid>) {
        let mut state = self.guard();
        if let Some(marker) = state.topology.set_demand(demand)
            && state.tx.is_some()
        {
            state.send_marker(&self.queues, &marker, None);
        }
    }

    /// Open a topology transition: every acknowledgement answers stale until
    /// it ends. Call from a writer turn, so acknowledgements already queued
    /// to the writer are written first.
    pub(crate) fn begin_topology_transition(&self, transition: u64) {
        self.guard().topology.begin_transition(transition);
    }

    /// End a transition that did not commit. A committed one ends at
    /// [`Self::install_topology`].
    pub(crate) fn abort_topology_transition(&self, transition: u64) {
        let mut state = self.guard();
        if let Some(marker) = state.topology.abort_transition(transition)
            && state.tx.is_some()
        {
            state.send_marker(&self.queues, &marker, None);
        }
    }

    /// The account demand and evidence an acknowledgement of `token`
    /// settles against, or `None` when it is stale.
    pub(crate) fn accept_topology_ack(
        &self,
        token: TopologyToken,
    ) -> Option<topology::AcceptedTopologyAck> {
        self.guard().topology.accept(token)
    }

    /// A targeted topology cut on the live incarnation: install `evidence`,
    /// proving absent every scope an earlier discovery bound that it makes
    /// authoritatively absent, in ONE critical section under this lock (the
    /// caller holds the registry write lock: registry, then delivery).
    ///
    /// `admit` runs first, under this lock, with the absent set; it makes
    /// every last check (the caller's transition, generation and deletion
    /// revisions) and retires the scopes that still produce (epoch, fence,
    /// registry), answering `false` to abandon the cut with nothing changed
    /// here. Then: every open non-completing rebaseline terminal is voided
    /// (the consumer discards every staged attempt at a new discovery), each
    /// absent scope is stamped (`cursor::delivery_gap`, "Absence proofs")
    /// and barred, and the marker goes to every live receiver. Fails closed:
    /// a closed gate, an unbound ledger, or a transition that is not
    /// `transition` installs nothing.
    pub(crate) fn cut_topology(
        &self,
        evidence: bifrost_types::TopologyEvidence,
        transition: u64,
        admit: impl FnOnce(&[CursorScope]) -> bool,
    ) -> Option<Vec<CursorScope>> {
        let mut state = self.guard();
        if state.tx.is_none() || !state.topology.transition_is(transition) {
            return None;
        }
        let coverage = state.coverage.clone()?;
        let absent = state.topology.absent_under(&evidence);
        if !admit(&absent) {
            return None;
        }
        coverage.void_open_rebaseline_terminals();
        let stamp = coverage.absence_stamp();
        let proofs: Vec<_> = absent
            .iter()
            .map(|scope| (scope.clone(), Some(stamp)))
            .collect();
        let marker = state.topology.cut(evidence, &proofs);
        state.send_marker(&self.queues, &marker, None);
        Some(absent)
    }

    /// A reattach cutover's install: [`Self::cut_topology`] for a swap that
    /// has already happened and so cannot be refused. The caller holds the
    /// registry write lock (registry, then delivery) inside
    /// `CursorRegistry::replace_topology_committing`.
    ///
    /// Every scope an earlier discovery bound that `evidence` makes
    /// authoritatively absent is handed to `retire` first, under this lock;
    /// it revokes the scope's work (epoch, fence) unconditionally and
    /// answers whether its both-lane retirement was registered. Then every
    /// open non-completing rebaseline terminal is voided (the consumer
    /// discards every staged attempt at a new discovery, so neither End of
    /// those attempts goes out after the marker), each absent scope is
    /// barred - stamped only when its retirement was registered, so a
    /// marker never carries an exposure proof whose purge nobody owns - and
    /// the marker goes out. Answers the absent set and whether it was
    /// retired. A closed gate installs nothing; an unbound ledger installs
    /// with no absences, as before any cut existed.
    pub(crate) fn cutover_topology(
        &self,
        evidence: bifrost_types::TopologyEvidence,
        retire: impl FnOnce(&[CursorScope]) -> bool,
    ) -> (Vec<CursorScope>, bool) {
        let mut state = self.guard();
        if state.tx.is_none() {
            return (Vec::new(), false);
        }
        let Some(coverage) = state.coverage.clone() else {
            let marker = state.topology.install(evidence);
            state.send_marker(&self.queues, &marker, None);
            return (Vec::new(), false);
        };
        let absent = state.topology.absent_under(&evidence);
        let retired = !absent.is_empty() && retire(&absent);
        coverage.void_open_rebaseline_terminals();
        let stamp = retired.then(|| coverage.absence_stamp());
        let proofs: Vec<_> = absent.iter().map(|scope| (scope.clone(), stamp)).collect();
        let marker = state.topology.cut(evidence, &proofs);
        state.send_marker(&self.queues, &marker, None);
        (absent, retired)
    }

    /// Every scope an installed discovery bound that `evidence` would make
    /// authoritatively absent: the set [`Self::cut_topology`] would prove.
    pub(crate) fn absent_under(
        &self,
        evidence: &bifrost_types::TopologyEvidence,
    ) -> Vec<CursorScope> {
        self.guard().topology.absent_under(evidence)
    }

    /// Whether a targeted cut made `scope` absent and no discovery listed it
    /// since: the consumer ignores its edges, so nothing may establish it.
    pub(crate) fn publication_barred(&self, scope: &CursorScope) -> bool {
        self.guard().topology.barred(scope)
    }

    /// Where a barred scope's removal proof stands.
    pub(crate) fn absence(&self, scope: &CursorScope) -> Option<topology::AbsenceState> {
        self.guard().topology.absence(scope)
    }

    /// Whether some installed discovery bound `scope`, so a consumer may hold
    /// a projection of it.
    pub(crate) fn ever_bound(&self, scope: &CursorScope) -> bool {
        self.guard().topology.ever_bound(scope)
    }

    /// The outstanding account demand, as the writer last reported it.
    pub(crate) fn topology_demand(&self) -> Option<uuid::Uuid> {
        self.guard().topology.demand()
    }

    /// The writer's answer for the verdict on `token` it accepted. Any
    /// marker the gate now owes goes to every live receiver.
    pub(crate) fn topology_verdict_resolved(
        &self,
        token: TopologyToken,
        write: topology::VerdictWrite,
    ) {
        let mut state = self.guard();
        if let Some(marker) = state.topology.verdict_resolved(token, write)
            && state.tx.is_some()
        {
            state.send_marker(&self.queues, &marker, None);
        }
    }

    /// The discovery the stream currently describes.
    pub(crate) fn topology_evidence(&self) -> Arc<bifrost_types::TopologyEvidence> {
        self.guard().topology.evidence()
    }

    /// Whether a topology transition is open (a replacement is being staged).
    pub(crate) fn topology_in_transition(&self) -> bool {
        self.guard().topology.in_transition()
    }

    /// Send one rebaseline unit - a Begin, or an End - to `cohort` (every
    /// live numbered receiver when `None`), and to the observer ring when
    /// `ring`, under the scope fence when one is given (a tokenless incomplete
    /// End authorizes nothing and goes unfenced), inside the delivery lock.
    /// Never waits:
    /// each copy takes a forced advisory permit, as a Topology marker does
    /// (one unit per attempt). `mint` runs under the delivery lock before the
    /// fence check, and makes the event (it may mint the End's token, and
    /// answers `None` when it cannot); its token is retired by the caller
    /// when this answers `None` or reaches nobody. An End's terminal is
    /// checked BEFORE `mint` as well as at the send: every terminal
    /// transition is made under this delivery lock, so an End whose attempt
    /// was already abandoned never mints (and never registers a token that
    /// would supersede the scope's pending change boundary). Answers the
    /// receivers the unit was enqueued to, or `None` when delivery is
    /// closed, bound to another ledger, the fence moved, or (for an End) the
    /// attempt's End was already decided
    /// (`PendingCoverage::with_rebaseline_unit`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn send_rebaseline_unit(
        &self,
        mint: impl FnOnce() -> Option<MultiplexerEvent>,
        cohort: Option<&[ReceiverSequence]>,
        ring: bool,
        coverage: &crate::cursor::PendingCoverage,
        scope: &CursorScope,
        fence: Option<crate::cursor::ScopeFence>,
        unit: crate::cursor::coverage::RebaselineUnit,
    ) -> Option<(MultiplexerEvent, Vec<ReceiverSequence>)> {
        let state = self.guard();
        if state.tx.is_none() || state.bound_elsewhere(coverage) {
            return None;
        }
        if !coverage.rebaseline_unit_admitted(scope, unit) {
            return None;
        }
        let event = mint()?;
        // A complete End's token certifies the scope's live sends before it
        // (`cursor::delivery_gap`), including checkpoint-free pages no later
        // checkpoint of their own drive certified. Only an End carries one.
        if let Some(id) = &event.publication {
            coverage.certify_by_rebaseline_end(scope, id);
        }
        let targets: Vec<ReceiverSequence> = match cohort {
            Some(cohort) => cohort
                .iter()
                .copied()
                .filter(|seq| state.numbered.contains_key(seq))
                .collect(),
            None => state.numbered.keys().copied().collect(),
        };
        let send = || {
            let mut reached = Vec::new();
            for seq in targets {
                let Some(sender) = state.numbered.get(&seq) else {
                    continue;
                };
                let Some(permit) = self.queues.force_advisory() else {
                    continue;
                };
                if sender
                    .send(QueuedPublication::new(
                        None,
                        event.clone(),
                        Arc::new(permit),
                    ))
                    .is_ok()
                {
                    reached.push(seq);
                }
            }
            if ring {
                state.broadcast(event.clone());
            }
            reached
        };
        coverage
            .with_rebaseline_unit(scope, fence, unit, send)
            .map(|reached| {
                if !reached.is_empty() {
                    use crate::cursor::coverage::RebaselineUnit;
                    let kind = match unit {
                        RebaselineUnit::Begin(_) => "rebaseline_begin",
                        RebaselineUnit::End { .. } => "rebaseline_end",
                    };
                    crate::telemetry::publication(kind, event.publication.is_some());
                }
                (event, reached)
            })
    }

    /// `PendingCoverage::release_rebaseline_attempt` under this delivery
    /// lock, so it cannot fall between an End's terminal check and its send.
    pub(crate) fn release_rebaseline_attempt(
        &self,
        coverage: &crate::cursor::PendingCoverage,
        scope: &CursorScope,
        attempt: [u8; 16],
    ) -> bool {
        let _state = self.guard();
        coverage.release_rebaseline_attempt(scope, attempt)
    }

    /// Whether any of `cohort` is still a live numbered receiver.
    pub(crate) fn any_live(&self, cohort: &[ReceiverSequence]) -> bool {
        let state = self.guard();
        cohort.iter().any(|seq| state.numbered.contains_key(seq))
    }

    /// Reserve and admit one rebaseline enumeration page: a data unit, so it
    /// waits for space in the whole fan-out like any page, but it is enqueued
    /// to the attempt's cohort only (ruling 13): a receiver that missed the
    /// Begin has no stage to put a tagged sighting in. Refused once the
    /// attempt's terminal is no longer open and non-completing: a topology
    /// cut voids it in the critical section that sends its marker, after
    /// which the consumer has discarded the stage this page would land in.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn admit_rebaseline_page(
        &self,
        reservation: DeliveryReservation,
        event: MultiplexerEvent,
        coverage: &crate::cursor::PendingCoverage,
        scope: &CursorScope,
        fence: crate::cursor::ScopeFence,
        attempt: [u8; 16],
        cohort: &[ReceiverSequence],
    ) -> FencedSend {
        reservation
            .admit(|mut admission| {
                if admission.state.bound_elsewhere(coverage) {
                    return FencedSend::LedgerMismatch;
                }
                if !coverage.rebaseline_attempt_open(scope, attempt) {
                    return FencedSend::Refused;
                }
                let permit = Arc::new(admission.permit.take().expect("one send per admission"));
                let state = &admission.state;
                let result = coverage
                    .with_scope_fence(
                        scope,
                        fence,
                        None,
                        &crate::cursor::coverage::LineageClaim::Current,
                        false,
                        || {
                            let mut reached = false;
                            for seq in cohort {
                                if let Some(sender) = state.numbered.get(seq) {
                                    reached |= sender
                                        .send(QueuedPublication::new(
                                            None,
                                            event.clone(),
                                            Arc::clone(&permit),
                                        ))
                                        .is_ok();
                                }
                            }
                            FencedSend::Sent(reached)
                        },
                    )
                    .unwrap_or(FencedSend::Refused);
                if result == FencedSend::Sent(true) {
                    crate::telemetry::publication("rebaseline_page", event.publication.is_some());
                }
                result
            })
            .unwrap_or(FencedSend::Closed)
    }

    /// Announce, on the account's own stream, that batches were retired because
    /// their only possible reader left.
    ///
    /// A replacement already subscribed can receive the warning. Later
    /// subscribers start with an empty queue, which is why the batches
    /// were retired.
    fn announce_retirement(&self, retired: usize) {
        let warning = bifrost_types::Warning::user_safe(
            bifrost_types::WarningKind::ChangeStreamLagged,
            format!(
                "a change stream was dropped holding {retired} unacknowledged batches; \
                 no live receiver can acknowledge them"
            ),
        )
        .with_next_action(bifrost_types::DiagnosticText::user_safe(
            "their coverage debt is carried forward; re-read from the last durable \
             checkpoint. Boundary waits (pause / checkpoint_now) stay usable, but the \
             checkpoint they report may predate the retired batches.",
        ));
        let _ = self.publish_unacked(MultiplexerEvent::unacked(
            EventScope::Account,
            Arc::new(SyncEvent::Warning(warning)),
        ));
    }

    /// The lowest sequence still holding a receiver. Observability; used by
    /// tests.
    #[must_use]
    pub fn min_live(&self) -> Option<ReceiverSequence> {
        self.guard().min_live()
    }

    /// Mark the attachment as tearing down, ordered against the departure
    /// sweep.
    ///
    /// The flag lives on the ledger, but it is set HERE, under this lock,
    /// because the sweep runs under this lock from start to finish
    /// ([`Self::depart`]: atomically retire and record the
    /// loss and insert the discard request). A bare atomic store raced a
    /// sweep already admitted: it had recorded the watermark, was preempted
    /// before inserting the request, and `detach` then drained an empty
    /// request set and finished the writer - so a loss recorded BEFORE
    /// teardown, which the guarantee still covers, left rows a later attach
    /// could resume past. Taking the lock means every sweep that read `false`
    /// has completed, request included, before this returns.
    pub fn begin_teardown(&self, coverage: &crate::cursor::PendingCoverage) {
        let state = self.guard();
        coverage.begin_teardown();
        drop(state);
    }
}

/// Space reserved for one publication across all eligible numbered readers.
#[derive(Debug)]
pub struct DeliveryReservation {
    delivery: Arc<ChangeDelivery>,
    permit: tokio::sync::OwnedSemaphorePermit,
}

impl DeliveryReservation {
    /// Take the shared send/subscribe/drop/close cut. Call inside the drive
    /// generation guard, before minting. A closed gate skips the callback.
    pub fn admit<R>(self, publish: impl FnOnce(DeliveryAdmission<'_>) -> R) -> Option<R> {
        self.delivery.admit(self.permit).map(publish)
    }
}

/// An open delivery gate held for one synchronous publication.
pub struct DeliveryAdmission<'a> {
    state: std::sync::MutexGuard<'a, SubscriberState>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl DeliveryAdmission<'_> {
    /// Give a backfill publication minted under this admission its delivery
    /// rank when the send will reach a numbered receiver: the same test the
    /// enqueue makes, and membership cannot change while the admission is
    /// held.
    pub(crate) fn rank(
        &self,
        coverage: &crate::cursor::PendingCoverage,
        id: &mut crate::cursor::AckToken,
    ) {
        if !self.state.numbered.is_empty() {
            coverage.rank_numbered_send(id);
        }
    }

    fn send(&mut self, lead: Option<MultiplexerEvent>, event: MultiplexerEvent) {
        let permit = self.permit.take().expect("one send per admission");
        self.state.enqueue(permit, lead.as_ref(), &event);
        if let Some(lead) = lead {
            self.state.broadcast(lead);
        }
        self.state.broadcast(event);
    }

    /// Sends an already minted publication as it is. Its delivery rank
    /// (`PublicationReceipt::page_rank`) is whatever its mint gave it: a
    /// ranked token resent repeats its rank, and a token minted while no
    /// numbered receiver was live stays unranked, so a fresh commit of it
    /// adds nothing to the acknowledged-page count; giving it a rank now could
    /// duplicate a rank a numbered receiver already holds. An observer's copy
    /// carries no token (observer ring copies are stripped), so forwarding one
    /// here republishes it as data nobody can acknowledge.
    pub fn publish_backfill(
        mut self,
        event: MultiplexerEvent,
        coverage: &crate::cursor::PendingCoverage,
    ) -> bool {
        // An unadmitted retirement is refused (answered as reaching nobody).
        if carries_engine_change(&event) {
            return false;
        }
        let publication = event.publication.clone();
        let publication = publication.as_ref();
        if publication.is_some_and(|id| !coverage.minted_here(id)) {
            tracing::error!("refusing a backfill publication not minted by the supplied ledger");
            return false;
        }
        if self.state.bound_elsewhere(coverage) {
            tracing::error!("refusing a publication minted on a different coverage ledger");
            return false;
        }
        // Every receiver that can possibly hold this batch is numbered below
        // `self.state.next`, and no `subscribe` and no departing receiver's sweep can
        // interleave, because both want this same lock. That is what makes the
        // stamp exact rather than an approximation - and it is a STRUCTURAL
        // guarantee, not a tested one: the interleaving it rules out cannot be
        // staged from a test, because any hook placed between the send and the
        // stamp would have to take this lock to subscribe and would simply
        // deadlock. The guarded inventory send uses the same delivery lock
        // around its send and stamp.
        let issued = self.state.next;
        let reached = self.state.min_live().is_some();
        self.send(None, event);
        if let Some(id) = publication {
            coverage.mark_delivered(id, issued);
        }
        reached
    }

    pub fn publish_acknowledgeable(mut self, event: MultiplexerEvent) -> bool {
        // An unadmitted retirement is refused (answered as reaching nobody).
        if carries_engine_change(&event) {
            return false;
        }
        if event.publication.is_some() {
            tracing::error!("refusing a token-bearing publication on a door that names no ledger");
            return false;
        }
        let reached = self.state.min_live().is_some();
        self.send(None, event);
        reached
    }

    pub(crate) fn publish_acknowledgeable_on(
        mut self,
        event: MultiplexerEvent,
        coverage: &crate::cursor::PendingCoverage,
    ) -> LedgerPublish {
        if carries_engine_change(&event) {
            return LedgerPublish::Undelivered;
        }
        if self.state.bound_elsewhere(coverage) {
            tracing::error!("refusing a publication minted on a different coverage ledger");
            return LedgerPublish::LedgerMismatch;
        }
        let reached = self.state.min_live().is_some();
        self.send(None, event);
        if reached {
            LedgerPublish::Delivered
        } else {
            LedgerPublish::Undelivered
        }
    }

    pub(crate) fn publish_inventory_if_fence(
        self,
        event: MultiplexerEvent,
        coverage: &crate::cursor::PendingCoverage,
        scope: &CursorScope,
        fence: crate::cursor::ScopeFence,
        lineage: &crate::cursor::coverage::LineageClaim,
        announcement: Option<bifrost_types::Change>,
    ) -> FencedSend {
        self.publish_fenced(event, coverage, scope, fence, lineage, announcement, None)
    }

    /// [`Self::publish_inventory_if_fence`] for a live drive's publication
    /// (poll or push): an admitted send is also recorded as live exposure
    /// under this delivery lock (`PendingCoverage::record_live_send`), so a
    /// receiver departing with it uncommitted, or a send of changes that
    /// reached no numbered receiver, is a live delivery gap.
    /// `carries_changes` is false for a page that carries only the synthetic
    /// membership announcement or a checkpoint-only `Done`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish_live_if_fence(
        self,
        event: MultiplexerEvent,
        coverage: &crate::cursor::PendingCoverage,
        scope: &CursorScope,
        fence: crate::cursor::ScopeFence,
        lineage: &crate::cursor::coverage::LineageClaim,
        announcement: Option<bifrost_types::Change>,
        carries_changes: bool,
    ) -> FencedSend {
        self.publish_fenced(
            event,
            coverage,
            scope,
            fence,
            lineage,
            announcement,
            Some(carries_changes),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_fenced(
        mut self,
        event: MultiplexerEvent,
        coverage: &crate::cursor::PendingCoverage,
        scope: &CursorScope,
        fence: crate::cursor::ScopeFence,
        lineage: &crate::cursor::coverage::LineageClaim,
        announcement: Option<bifrost_types::Change>,
        live: Option<bool>,
    ) -> FencedSend {
        let lead = announcement.map(|head| {
            MultiplexerEvent::unacked(
                EventScope::Cursor(scope.clone()),
                Arc::new(SyncEvent::Batch(bifrost_types::Batch {
                    items: vec![head],
                    page_boundary: bifrost_types::PageBoundary::Page,
                    server_latency: std::time::Duration::ZERO,
                    bytes_in: 0,
                    checkpoint: None,
                })),
            )
        });
        // Membership always precedes coverage. The callback only sends: it
        // neither re-enters coverage nor calls the writer. A reset that wins
        // first refuses this old page; otherwise the send precedes the reset.
        // Users must not see stale inventory newly published after a reset.
        if self.state.bound_elsewhere(coverage) {
            tracing::error!("refusing a publication minted on a different coverage ledger");
            return FencedSend::LedgerMismatch;
        }
        // min_live reads coverage too, so resolve it before taking the fence
        // guard. Membership cannot change while `state` remains held.
        let reached = self.state.min_live().is_some();
        let publication = event.publication.clone();
        let backfill = matches!(&event.checkpoint, Some(Checkpoint::Backfill(_)));
        // Only a backfill receipt is rechecked for registration. A change-lane
        // entry can be legitimately superseded by a concurrent live publication
        // between registration and this send; its claim is folded into the
        // survivor, so suppressing the page would certify items never sent.
        let receipt = publication.as_ref().filter(|_| backfill);
        let issued = self.state.next;
        // Non-live observations - a backfill page or marker, and a repair
        // hint (a checkpoint-free acknowledgeable batch) - are refused across
        // a rebaseline attempt. Live, fusion and the attempt's own pages are
        // excluded from the attempt by the drive lease and the establishment
        // owner instead.
        let observed = backfill || (event.checkpoint.is_none() && publication.is_some());
        let result = coverage.with_scope_fence(scope, fence, receipt, lineage, observed, || {
            self.send(lead, event);
            FencedSend::Sent(reached)
        });
        // Still under the delivery lock that numbered `issued`.
        if result.is_some()
            && let Some(data) = live
        {
            coverage.record_live_send(scope, issued, publication.as_ref(), data, reached);
        }
        if result == Some(FencedSend::Sent(true))
            && backfill
            && let Some(id) = &publication
        {
            coverage.mark_delivered(id, issued);
        }
        result.unwrap_or(FencedSend::Refused)
    }
}

impl ChangesReceiver {
    pub async fn recv(&mut self) -> Result<MultiplexerEvent, broadcast::error::RecvError> {
        if let Some(numbered) = &mut self.numbered {
            let publication = numbered
                .recv()
                .await
                .ok_or(broadcast::error::RecvError::Closed)?;
            return Ok(self.receive_numbered(publication));
        }
        let Some(inner) = self.inner.as_mut() else {
            return Err(broadcast::error::RecvError::Closed);
        };
        match inner.recv().await {
            Ok(event) => Ok(event),
            Err(broadcast::error::RecvError::Lagged(skipped)) => Ok(observer_lag_warning(skipped)),
            Err(error) => Err(error),
        }
    }

    pub fn try_recv(&mut self) -> Result<MultiplexerEvent, broadcast::error::TryRecvError> {
        if let Some(numbered) = &mut self.numbered {
            let publication = numbered.try_recv()?;
            return Ok(self.receive_numbered(publication));
        }
        let Some(inner) = self.inner.as_mut() else {
            return Err(broadcast::error::TryRecvError::Closed);
        };
        match inner.try_recv() {
            Ok(event) => Ok(event),
            Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                Ok(observer_lag_warning(skipped))
            }
            Err(error) => Err(error),
        }
    }

    fn receive_numbered(&mut self, publication: QueuedPublication) -> MultiplexerEvent {
        // Do not expose an item until the whole fan-out and its ledger stamp
        // are committed. The weak gate also lets a detached receiver drain.
        let delivery = self
            .subscription
            .as_ref()
            .and_then(|(gate, _)| gate.upgrade());
        let _cut = delivery.as_deref().map(ChangeDelivery::guard);
        let event = self
            .numbered
            .as_mut()
            .expect("numbered receiver")
            .read(publication);
        self.note_receipt(&event);
        event
    }

    /// Record this receiver's read of the batch, so its backfill lane capacity
    /// comes back once every reader that could still be holding it has read it.
    ///
    /// This is separate from releasing the numbered queue slot. The ledger
    /// charges a backfill page while any eligible numbered receiver still
    /// needs to read it and its registration remains outstanding.
    fn note_receipt(&self, event: &MultiplexerEvent) {
        let Some((_, seq)) = &self.subscription else {
            return;
        };
        if !matches!(event.checkpoint, Some(Checkpoint::Backfill(_))) {
            return;
        }
        if let (Some(coverage), Some(publication)) = (&self.coverage, &event.publication) {
            coverage.mark_received(publication, *seq);
        }
    }
}

fn observer_lag_warning(skipped: u64) -> MultiplexerEvent {
    let warning = bifrost_types::Warning::user_safe(
        bifrost_types::WarningKind::ChangeStreamLagged,
        format!("observer stream lagged and lost {skipped} batches"),
    )
    .with_next_action(bifrost_types::DiagnosticText::user_safe(
        "an observer never acknowledges, so nothing was abandoned and the acknowledging \
         receiver is unaffected; what this observer missed is gone from its own view only.",
    ));
    MultiplexerEvent::unacked(EventScope::Account, Arc::new(SyncEvent::Warning(warning)))
}

#[cfg(test)]
pub(crate) mod tests;

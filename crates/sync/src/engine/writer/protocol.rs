//! The private request and reply protocol of one account writer.

use super::*;

/// What a backfill discard turn that ran did. Both carry the backfill floor
/// sampled at the end of the turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DiscardReply {
    /// The request was current: the rows are gone and the request settled.
    Deleted(crate::cursor::ScopeFence),
    /// The request was stamped before a reset (or a reattach) replaced the
    /// walk it spoke for. Nothing was deleted and nothing settled; the
    /// replacement's progress and any loss it recorded stand. A later discard
    /// under the same reset fence does not make a request stale.
    Stale(crate::cursor::ScopeFence),
}

impl DiscardReply {
    #[cfg(test)]
    pub(crate) fn floor(self) -> crate::cursor::ScopeFence {
        match self {
            Self::Deleted(floor) | Self::Stale(floor) => floor,
        }
    }
}

/// Ack request: scope + checkpoint the engine should durably persist.
/// Consumers send these through `SyncEngine::ack` after
/// their own item store commits the matching batch.
pub(crate) struct AckRequest {
    pub scope: CursorScope,
    pub checkpoint: Checkpoint,
    /// Which PUBLICATION of `checkpoint` this acknowledges.
    ///
    /// `Checkpoint` equality cannot serve: a backfill page whose content was
    /// entirely unrepresentable increments no item count and produces a
    /// byte-identical checkpoint to its predecessor, and inventory fusion
    /// publishes its final checkpoint twice. Without the identity, one
    /// publication's coverage claim gets applied to another's checkpoint.
    ///
    /// Required, not optional. The publication is what the claim lookup and
    /// every reset fence are checked against, so an acknowledgement without one
    /// would land a change cursor or a backfill resume position past every
    /// fence - after an account reset, a position past windows the replacement
    /// walk never re-mints. No producer ever built one: the only production
    /// constructor is `WriterHandle::ack`, which always carries the token.
    pub publication: crate::cursor::AckToken,
    /// The consumer submitted this acknowledgement while its publication was
    /// not void in the establishment window (`cursor::establishment`), judged
    /// under the coverage guard at `WriterHandle::ack`. A delivery disturbance
    /// landing after that - the sole consumer persisting a walk's `Done`,
    /// acknowledging it and then dropping its receiver during a detach - does
    /// not void what the acknowledger already vouched for: it received the
    /// whole prefix before the departure, and only a successor submitting
    /// after the departure can stand past pages the departed receiver held.
    /// The judgment is per request, so a retry submitted after the departure
    /// is judged again and refused. `false` (a handle with no coverage, every
    /// test double) leaves the judgment at dispatch.
    pub admitted_whole: bool,
    /// Completion channel for consumer-driven acks. `ack`
    /// waits on this so it returns only after the checkpoint store
    /// has accepted or rejected the write.
    pub complete: Option<oneshot::Sender<Result<crate::AckOutcome, Error>>>,
}

/// Authority captured with the change position the walk classified.
#[derive(Debug)]
pub(crate) struct LineageAuthority {
    pub generations: crate::ScopeGenerations,
    pub change_row: Option<crate::ChangeRowIdentity>,
}

pub(crate) type LineageStarted = (
    crate::ScopeLineage,
    crate::cursor::ScopeFence,
    crate::ScopeGenerations,
);

/// Why a change-cursor read failed, as [`WriterRequest::GetChangeCursorClassified`]
/// answers it.
#[derive(Debug)]
pub(crate) enum ChangeRead {
    /// The scope's change lane owes a bare purge mark (no retirement op: a
    /// legacy deletion's or a reset's) and the store refused the delete; the
    /// mark still stands, so the row is never handed out. A fault of this one
    /// scope's rows: the ledger loaded, and it says nothing about the
    /// account's other scopes. Nothing but a caller's retry settles it, so the
    /// caller owes the scope a restart.
    PurgeBlocked(Error),
    /// A change-lane retirement the writer owns refused the read: one
    /// registered and not yet resolved (admission, or the revision check
    /// after the read), or an op the ledger owes whose settlement has not
    /// landed (its store invalidation unconfirmed, refused or stalled, or the
    /// ledger write settling it refused). The writer drives every one of these
    /// to completion on its own (`drain_retirements` and its timed retry), and
    /// every read and write of the lane stays gated until it does, so the
    /// caller waits it out and reads again; it never restarts the scope over
    /// it. A restart requested over a retirement in flight mints a second
    /// retirement of the same lane and turns a resume into a re-download: an
    /// enterprise user whose folder is merely being reset expects it to come
    /// back where the reset leaves it, not twice.
    Pending(Error),
    /// The change lane is settled and admitted, but a backfill-lane
    /// retirement of the scope is pending or owed and not yet settled, so the
    /// read cannot hand out the backfill generation a lineage begin needs.
    /// This is no verdict about the change row: the caller retries the read
    /// later and never condemns the row over it. Condemning it (as a
    /// `PurgeBlocked` once did for this case) parked a restart that later
    /// retired a valid change cursor and forced the folder through a fresh
    /// sync; an enterprise user whose history rows are being rebuilt expects
    /// the folder's mail to resume where it was, not to re-download.
    BackfillDeferred(Error),
    /// Anything else: an unloadable ledger, or the row read itself failing.
    Failed(Error),
}

impl ChangeRead {
    pub(crate) fn into_error(self) -> Error {
        match self {
            Self::PurgeBlocked(error)
            | Self::Pending(error)
            | Self::BackfillDeferred(error)
            | Self::Failed(error) => error,
        }
    }
}

/// A reattach's resume read: the attempt that claims a still-provisional row,
/// and the scope's lifecycle epoch the attempt read before its establishment.
///
/// A provisional row whose own epoch differs is never handed to the claim, and
/// stays with the attempt that owns it: it belongs to a lifecycle a provider
/// deletion or a quarantine retired since it was written. That covers an
/// aborted predecessor's row whose delete failed (within one lifecycle the
/// takeover is intended), and a row a failed quarantine delete left behind
/// with no purge mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReattachClaim {
    pub(crate) attempt: crate::engine::ReattachAttempt,
    pub(crate) epoch: crate::cursor::LifecycleEpoch,
}

#[cfg(test)]
impl ReattachClaim {
    /// A claim on a scope never retired: the registry's initial epoch.
    pub(crate) const fn for_test(attempt: u64) -> Self {
        Self {
            attempt: crate::engine::ReattachAttempt::for_test(attempt),
            epoch: crate::cursor::LifecycleEpoch::for_test(0),
        }
    }
}

/// What a live establishment's `PersistEstablished` was produced under: the
/// walk fence it owned the scope with and the scope's lifecycle epoch, sampled
/// after that fence was confirmed.
///
/// A provider deletion or quarantine retires the scope in memory (epoch bump,
/// then fence raise) before its purge reaches the writer, so a persist queued
/// behind it would otherwise write a row the purge must delete, and a process
/// exit in between would hand the next attachment a deleted folder's cursor.
/// The writer refuses the write `Superseded` when either moved, checking
/// before its purge settle and again at the store write, the epoch read after
/// the fence. A retirement whose epoch bump preceded this sample but whose
/// fence raise lags past the write is caught by the producer instead: it
/// declines while the scope's deletion is marked pending (`run_establish`).
/// Not closed: a retirement landing while the write is in the store (no
/// durable ordering point exists for it), and the lagging-fence case for a
/// deletion that took no pending mark (a consumer-built `ReopenSender`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EstablishedStamp {
    pub(crate) fence: crate::cursor::ScopeFence,
    pub(crate) epoch: crate::cursor::LifecycleEpoch,
}

/// Why a scope's durable rows are being reset, which decides what the reset
/// deletes and what it owes if a delete is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScopeReset {
    /// The change cursor is condemned: owed a change-lane purge mark before
    /// the delete, so a refused delete never leaves it resumable, in this
    /// attachment or the next. Backfill is preserved.
    Restart,
    /// The scope leaves service (quarantine, or a scope that vanished from a
    /// reattach's discovery). Same delete as a restart, but no mark: a
    /// surviving row of a vanished scope is valid to resume if the scope is
    /// rediscovered, and a refused delete is a benign leak.
    Disable,
    /// A provider deletion: both lanes, each owed a purge mark.
    Deletion,
}

impl std::fmt::Debug for AckRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AckRequest")
            .field("scope", &self.scope)
            .field("checkpoint", &self.checkpoint)
            .field("publication", &self.publication)
            .field("admitted_whole", &self.admitted_whole)
            .field("complete", &self.complete.is_some())
            .finish()
    }
}

/// Everything that may mutate durable checkpoint state for one account.
///
/// There is exactly ONE writer per account and every durable mutation goes
/// through this channel, because ordering between them is load-bearing.
/// Reattach used to write and delete cursors directly against the
/// `CheckpointStore` while the ack writer was concurrently persisting
/// acknowledged checkpoints for the same scopes, which is a race: a
/// replacement's inventory pass broadcasts checkpoint-bearing batches BEFORE
/// the cutover (`run_establish` hands `changes_tx` to `InventoryFusion`), a
/// consumer acknowledges one, and an aborted reattach then deleted the row
/// that acknowledgement had just committed.
///
/// Serializing is necessary but NOT sufficient on its own: a FIFO queue would
/// faithfully order the acknowledged write ahead of an unconditional delete and
/// then destroy it. The writer therefore tracks which scopes are still
/// provisional - see `ReattachInsert`.
#[non_exhaustive]
// A short-lived channel message, moved once from producer to writer; boxing
// the largest variant would add an allocation per acknowledgement for no gain.
#[allow(clippy::large_enum_variant)]
pub(crate) enum WriterRequest {
    /// Persist an acknowledged checkpoint. Also DISCHARGES any provisional
    /// mark on its scope: an acknowledgement is real committed consumer
    /// progress, and a later reattach abort must not delete it.
    Ack(AckRequest),
    ArmLiveExposure {
        scope: CursorScope,
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// The bound value form of `SyncControl::record_checkpoint`: announce a
    /// checkpoint the store holds, checked and announced in one writer turn
    /// so no writer row mutation lands between the check and the announce.
    RecordCheckpoint {
        checkpoint: bifrost_types::Checkpoint,
        lane_generation: crate::LaneGeneration,
        done: oneshot::Sender<bool>,
    },
    /// Persist a cursor the reattach freshly created, and mark its scope
    /// provisional until the reattach commits or aborts.
    ///
    /// Provisional means "this row exists only because a replacement that has
    /// not cut over put it there". Only such rows may be rolled back, which is
    /// what lets the abort path compensate by plain deletion without ever
    /// touching preexisting durable state.
    ///
    /// `attempt` is the unique id of the reattach attempt inserting the row.
    /// The provisional mark is owned by that attempt, so a delayed abort or
    /// commit from an EARLIER attempt (a dropped reattach's guard can fall back
    /// to a spawned send with no ordering against the next reattach) cannot
    /// touch this one's rows. A later attempt inserting the same scope takes
    /// ownership of it.
    ///
    /// `epoch` is the scope's lifecycle epoch the cursor was established
    /// under. The row keeps it, and a later attempt's claiming read made under
    /// another epoch never adopts the row (see `ReattachClaim`).
    ReattachInsert {
        generation: crate::LaneGeneration,
        attempt: crate::engine::ReattachAttempt,
        epoch: crate::cursor::LifecycleEpoch,
        cursor: ChangeCursor,
        /// The scope lineage the cursor was established under. Refused
        /// `Superseded` when the scope's lineage has moved on since: a staged
        /// cursor of a retired lineage must not become durable.
        lineage: Option<crate::cursor::LineageId>,
        /// The tag the row is born under when the insert writes it: the
        /// depth-0 position of the chain the staged cursor starts
        /// (`cursor::chain`), so the chain descends from the row it promotes
        /// to. `None` mints one.
        birth_tag: Option<crate::RowTag>,
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// Read the scope's durable lineage, through the writer so the answer is
    /// ordered with begins and mirrored into the coverage ledger.
    LoadLineage {
        scope: CursorScope,
        done: oneshot::Sender<Result<Option<crate::cursor::ScopeLineage>, Error>>,
    },
    /// Begin a new lineage for `scope` at `generation`: see
    /// `crate::cursor::lineage` and `CheckpointStore::begin_scope_lineage`.
    /// Refused `Superseded` unless the scope fence is still `expected_fence`
    /// when the writer opens the begin, or if it moved before the begin
    /// closed. Answers the new lineage and the fence its owner adopts.
    BeginLineage {
        scope: CursorScope,
        generation: bifrost_types::IdentityGeneration,
        delete_change_cursor: bool,
        expected_fence: crate::cursor::ScopeFence,
        authority: Option<LineageAuthority>,
        done: oneshot::Sender<Result<LineageStarted, BeginFailure>>,
    },
    /// The named reattach attempt aborted: delete the rows IT owns that are
    /// STILL provisional. A scope whose checkpoint was acknowledged in the
    /// meantime is no longer provisional and survives, and so does a row now
    /// owned by a different attempt.
    ReattachAbort {
        attempt: crate::engine::ReattachAttempt,
        done: oneshot::Sender<()>,
    },
    /// The named reattach attempt cut over, and `admitted` names the scopes
    /// whose staged cursor its cutover actually installed. The rows it owns in
    /// `admitted` are now ordinary durable state. Every other row it owns -
    /// one whose scope the cutover refused (retired by a provider deletion or
    /// a quarantine after the insert), or one it claimed and then installed
    /// nothing for (a superseded, skipped or cursorless establishment) - is
    /// refused and deleted, exactly as an abort would delete it: the installed
    /// topology does not stand behind it, and nothing acknowledged it. Rows
    /// owned by other attempts stay provisional.
    ReattachCommit {
        attempt: crate::engine::ReattachAttempt,
        admitted: HashSet<CursorScope>,
    },
    /// The named attempt's establishment of `scope` installs, unchanged, the
    /// provisional row its claiming read adopted: a stored cursor classified
    /// `Ready`. Makes that row pardonable again (a claim clears it, see
    /// `ProvisionalRow::pardonable`). A row the attempt no longer owns, or
    /// one a verdict refused, is left alone. Answered once applied; a writer
    /// that cannot apply it drops `done`, which fails the establishment.
    ReattachConfirm {
        attempt: crate::engine::ReattachAttempt,
        scope: CursorScope,
        done: oneshot::Sender<()>,
    },
    /// Read one cursor through the same account-owned boundary used for writes.
    ///
    /// `claim_for` is set only by a reattach's resume read. When the row is
    /// returned and is still provisional, ownership of it moves to that
    /// attempt, ordered with inserts, aborts and commits: the resuming attempt
    /// is about to install a topology that depends on the row, so a delayed
    /// abort from the attempt that inserted it must no longer delete it. A row
    /// that is not provisional is untouched, and a read with `None` (attach,
    /// scope restart, anything outside a reattach) never claims.
    GetChangeCursor {
        scope: CursorScope,
        claim_for: Option<ReattachClaim>,
        done: oneshot::Sender<Result<Option<ChangeCursor>, Error>>,
    },
    /// [`Self::GetChangeCursor`], answering WHY a read failed: attach's
    /// preflight and a reattach's resume read must tell one folder whose owed
    /// purge the store refuses from a store or ledger that is down for the
    /// whole account.
    GetChangeCursorClassified {
        scope: CursorScope,
        claim_for: Option<ReattachClaim>,
        done: oneshot::Sender<Result<crate::ChangeLaneRead, ChangeRead>>,
    },
    /// `attempt` names the reattach staging the demand, if any: its abort
    /// rolls the demand back (`Writer::unwind_staged_demands`).
    EnsureRebaselineDemand {
        scope: CursorScope,
        fence: crate::cursor::ScopeFence,
        reason: crate::RebaselineReason,
        attempt: Option<crate::engine::ReattachAttempt>,
        done: oneshot::Sender<Result<(), Error>>,
    },
    PrepareSelectionResets {
        attempt: crate::engine::ReattachAttempt,
        scopes: Vec<(CursorScope, crate::cursor::ScopeFence)>,
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// Persist namespace-bound keys before a marker lists them. At attach,
    /// return the historical keys the new discovery must keep barred.
    /// For a cut or cutover, open its transition in the same writer turn,
    /// after earlier acknowledgements. The caller arms the transition's
    /// abort before sending.
    PrepareTopology {
        transition: Option<u64>,
        listed: Vec<CursorScope>,
        done: oneshot::Sender<Result<Vec<CursorScope>, Error>>,
    },
    /// Make the current discovery's children durable
    /// (`DebtLedger::activate_topology_evidence`).
    ActivateTopology {
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// A consumer's verdict on a destructive Topology marker.
    AckTopology {
        token: crate::delivery::TopologyToken,
        verdict: bifrost_types::TopologyVerdict,
        done: oneshot::Sender<Result<crate::TopologyAckOutcome, Error>>,
    },
    /// Publish a complete rebaseline End to its cohort, in a writer turn so
    /// its token is recorded before any acknowledgement can be served
    /// (`Writer::deliver_rebaseline_end`).
    DeliverRebaselineEnd {
        end: super::rebaseline::EndRequest,
        done: oneshot::Sender<Result<super::rebaseline::EndDelivery, Error>>,
    },
    /// Re-evaluate the account demand and every End awaiting durability:
    /// level-triggered, sent whenever a continuation certificate lands and on
    /// the rebaseline worker's ticks (`Writer::reevaluate_rebaseline`).
    ReevaluateRebaseline {
        done: oneshot::Sender<Result<(), Error>>,
    },
    RecordRestartIntent {
        scope: CursorScope,
        fence: crate::cursor::ScopeFence,
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// Read the authoritative ledger, including debt retained after a failed write.
    GetLedger {
        done: oneshot::Sender<Result<crate::cursor::DebtLedger, Error>>,
    },
    /// Read resume progress in order with resets and discards.
    GetBackfill {
        scope: CursorScope,
        done: oneshot::Sender<Result<crate::LaneRead<bifrost_types::BackfillCheckpoint>, Error>>,
    },
    /// Make durable the deepest of a consumer's saved change receipts for
    /// `scope` whose position descends from the stored row (`cursor::chain`),
    /// repeatedly, before any producer of this attachment exists. Answers the
    /// receipts it adopted, and whether a change-lane retirement took its
    /// authority (`SavedAdoption`).
    AdoptSaved {
        scope: CursorScope,
        receipts: Vec<crate::cursor::AckToken>,
        done: oneshot::Sender<Result<super::adopt::SavedAdoption, Error>>,
    },
    /// Sort the saved change receipts of a scope this attach did not
    /// establish into those a later attach could adopt and those the stored
    /// row already covers, writing nothing (`Writer::classify_saved`).
    ClassifySaved {
        scope: CursorScope,
        receipts: Vec<crate::cursor::AckToken>,
        done: oneshot::Sender<Result<super::adopt::SavedClassification, Error>>,
    },
    /// Read every listed scope's stored change row for its schema verdict
    /// only, answering whether any is unreadable: no lane admission, no purge
    /// settled, no ledger loaded, and nothing read is ever a position, lineage
    /// input or receipt ancestor (a provisional row included: its birth mark
    /// still decides whether it is resumed). Dispatched ahead of the ledger
    /// load, so it is the first thing a fresh writer does: with no ledger
    /// there are no owed retirements, no timed retry armed and no
    /// invalidation submitted, so every row the attachment claim left is seen
    /// before anything can delete it. Attach preflight's first step; see
    /// `Writer::inspect_change_rows`.
    InspectChangeRows {
        scopes: Vec<CursorScope>,
        done: oneshot::Sender<Result<bool, Error>>,
    },
    /// Persist an established live cursor without making a coverage claim.
    PersistEstablished {
        cursor: ChangeCursor,
        /// The walk the cursor was established under, checked at the write
        /// boundary. `None` only for initial attach, which persists before
        /// any producer that could retire a scope runs.
        stamp: Option<EstablishedStamp>,
        generation: crate::LaneGeneration,
        /// The tag to write the row under (the depth-0 position of the chain
        /// the install starts, `cursor::chain`); `None` mints one.
        row_tag: Option<crate::RowTag>,
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// Issue a permit for one consumer backfill attempt on `scope`, together
    /// with the resume position read in the same writer turn, so the permit
    /// can never be newer than the position the attempt starts from.
    IssueBackfillPermit {
        scope: CursorScope,
        done: oneshot::Sender<
            Result<(BackfillPermit, Option<bifrost_types::BackfillCheckpoint>), Error>,
        >,
    },
    /// Persist a standalone backfill checkpoint while preserving the writer's
    /// authoritative in-memory debt ledger. Refused `Superseded` when the
    /// scope's rows were deleted after `permit` was issued, and withheld
    /// `OpenDebt` for a completion partition the ledger does not permit.
    PersistBackfill {
        permit: BackfillPermit,
        checkpoint: bifrost_types::BackfillCheckpoint,
        done: oneshot::Sender<Result<crate::AckOutcome, Error>>,
    },
    /// Drop a scope's durable BACKFILL progress, leaving its change cursor and
    /// the debt ledger untouched.
    ///
    /// Sent when a walk published pages that reached nobody. The rows that
    /// survive such a walk are the windows a REPLACEMENT consumer received and
    /// acknowledged, and those sit past the hole - so a positional resume
    /// (`BackfillPlan::OpenPages`) would start the retry beyond the pages that
    /// were lost, take its empty end probe, and settle the scope having never
    /// re-offered them. The in-memory "restart this incarnation from scratch"
    /// note cannot answer that on its own: it dies with the attachment, and a
    /// detach before the retry leaves the misleading rows behind.
    ///
    /// Deleting them is safe in the direction that matters. A backfill row is a
    /// resume HINT, never the objects themselves; losing one costs a re-walk,
    /// and re-emitting acknowledged pages is idempotent. There is no completion
    /// marker to lose here either: it was withheld by the same condition that
    /// sends this.
    /// The stamped request is the only carrier of the scope, so the scope and
    /// the stamp checked against it can never disagree.
    ///
    /// A turn that ran answers `Ok` with the backfill floor sampled at its end
    /// (`PendingCoverage::backfill_floor`), so the retry that follows its own
    /// discard is not fenced by it while any later discard still fences that
    /// retry, and says whether it deleted ([`DiscardReply`]): a stale request
    /// deletes nothing and settles nothing. `Err` covers both a turn that never
    /// ran its delete and a delete the store refused; a caller then samples
    /// the floor itself.
    DiscardBackfillProgress {
        request: crate::cursor::coverage::BackfillDiscard,
        done: oneshot::Sender<Result<DiscardReply, Error>>,
    },
    /// Clear every durable row of the account, completion markers included,
    /// retiring and fencing every scoped publication around the clear. The
    /// account's debt ledger survives, with the debt of every retired
    /// publication folded in.
    ResetAccountForSchemaRecovery {
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// Invalidate durable state for a scope as one writer-ordered operation.
    /// Pending publications for the affected lanes are retired before the
    /// rows are deleted, so a late acknowledgement cannot revive them.
    ResetScope {
        scope: CursorScope,
        kind: ScopeReset,
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// Record a walk that stopped at a region the cursor may not cross.
    ///
    /// Has no checkpoint of its own by definition - nothing advanced - so it
    /// cannot ride the acknowledgement path like every other durable mutation.
    /// It still goes through this writer, because it shares the ledger with
    /// everything that does.
    ///
    /// `stamp` is the walk's incarnation; a stale one is refused `Superseded`
    /// with the ledger untouched.
    RecordBarrier {
        incident: crate::cursor::BarrierIncident,
        stamp: crate::cursor::coverage::WalkStamp,
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// Re-check every barrier in a report against the writer's current ledger
    /// and convert an all-waived set into accepted-loss debt before crossing.
    /// Stamped and refused exactly as `RecordBarrier` is.
    CrossWaivedBarriers {
        report: bifrost_types::InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
        stamp: crate::cursor::coverage::WalkStamp,
        done: oneshot::Sender<Result<bool, Error>>,
    },
    /// Read whether operator policy currently parks this scope at a barrier.
    ScopeBarrierBlocked {
        scope: CursorScope,
        done: oneshot::Sender<Result<bool, Error>>,
    },
    /// Record obligations from a report that has no acknowledgeable checkpoint
    /// of its own - a backfill partition's terminal summary, say.
    ///
    /// Debt only, never proof: the report may describe entries the consumer
    /// never persisted, so it may not discharge anything. Over-reporting debt
    /// costs a scope that stays degraded until something re-reads it;
    /// under-reporting it costs objects nobody ever sees again.
    ///
    /// The report keeps its claim identity when it has one (a refused
    /// publication's debt), so the ledger can tell it from a copy another
    /// door admits.
    RecordDebt {
        stamped: crate::cursor::coverage::StampedReport,
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// Publish one scope's recovered ids and apply that scope's resolutions.
    ///
    /// The writer mints the batch's acknowledgement identity, broadcasts it
    /// and parks the resolutions under it in ONE turn, so no acknowledgement
    /// of the batch can reach the writer before its resolutions are parked. A
    /// `Recovered` resolution discharges only once that publication is
    /// acknowledged: the account having re-read the object proves the
    /// representation healed, but until the consumer durably accepts the
    /// existence notification it still does not know the object is there.
    /// With no `publication`, or none a numbered receiver took, the
    /// resolutions apply at once as unacknowledged.
    ApplyRepair {
        resolutions: Vec<crate::repair::RepairResolution>,
        publication: Option<crate::repair::RepairPublication>,
        /// How many requested sightings this turn closed or replaced; a
        /// parked turn closes none (see `apply_repair_resolutions`).
        done: oneshot::Sender<Result<usize, Error>>,
    },
    /// Confirm that the consumer durably accepted a publication with no
    /// checkpoint, such as a repair notification batch.
    AcknowledgePublication {
        publication: crate::cursor::AckToken,
        done: oneshot::Sender<Result<(), Error>>,
    },
    /// Operator action on one obligation or barrier occurrence.
    ///
    /// `Waive` is the only path to accepted loss, and it exists only here:
    /// nothing automatic may reach it, because a retry budget expiring is
    /// evidence that retrying is not working, not a decision about what loss is
    /// acceptable.
    OperatorDecision {
        key: bifrost_types::ObligationKey,
        decision: OperatorDecision,
        done: oneshot::Sender<Result<bool, Error>>,
    },
}

/// Why a lineage begin did not hand its owner a lineage.
///
/// `minted` is the fence the begin raised when it got that far: a store write
/// that failed after the begin opened has still moved the scope's fence, and
/// the owner's retry must continue under it, or its own begin would read as a
/// reset that superseded it and strand the scope with no cursor and no retry.
/// `None` when the begin never opened (a stale owner, an unloaded ledger, a
/// departed writer) or when something else moved the fence while it ran.
///
/// `reread` marks a refusal of the caller's AUTHORITY rather than of its
/// ownership: a lane retirement pending at admission or registered while the
/// begin ran, an owed retirement or purge the begin settled itself (or found
/// still awaiting its store confirmation), or the
/// store refusing the generations or row identity the caller classified. The
/// caller still owns the scope and its classified read is merely stale: a
/// fresh read decides again. Without the mark these answered a plain error or
/// `Superseded`, so attach failed the whole account and a scoped repair
/// either spent an attempt or returned with nothing left to own the folder.
/// A moved fence (another owner) is never `reread`, and outranks it.
#[derive(Debug)]
pub(crate) struct BeginFailure {
    pub(crate) error: Error,
    pub(crate) minted: Option<crate::cursor::ScopeFence>,
    pub(crate) reread: bool,
}

impl From<Error> for BeginFailure {
    fn from(error: Error) -> Self {
        Self {
            error,
            minted: None,
            reread: false,
        }
    }
}

impl BeginFailure {
    pub(super) fn stale(error: Error, minted: Option<crate::cursor::ScopeFence>) -> Self {
        Self {
            error,
            minted,
            reread: true,
        }
    }
}

/// What an operator decided about an obligation.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub(crate) enum OperatorDecision {
    /// Accept the loss. Changes POLICY only: the record goes on saying that
    /// coverage was never proved, because it never was.
    Waive { by: String, at_unix_seconds: i64 },
    /// Stop automatic retries without accepting the loss. Stays visible, stays
    /// blocking, stays manually retryable.
    Block,
    /// Lift an operator block on a barrier incident without accepting the
    /// loss: the incident returns to `Undecided` and automatic walks may look
    /// again. Never touches a waiver or a same-key entry.
    Release,
}

impl From<AckRequest> for WriterRequest {
    fn from(request: AckRequest) -> Self {
        Self::Ack(request)
    }
}

impl std::fmt::Debug for WriterRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ack(request) => f.debug_tuple("Ack").field(request).finish(),
            Self::ReattachInsert {
                attempt, cursor, ..
            } => f
                .debug_struct("ReattachInsert")
                .field("attempt", attempt)
                .field("scope", &cursor.scope)
                .finish(),
            Self::LoadLineage { scope, .. } => {
                f.debug_struct("LoadLineage").field("scope", scope).finish()
            }
            Self::BeginLineage {
                scope,
                delete_change_cursor,
                ..
            } => f
                .debug_struct("BeginLineage")
                .field("scope", scope)
                .field("delete_change_cursor", delete_change_cursor)
                .finish(),
            Self::ReattachAbort { attempt, .. } => f
                .debug_struct("ReattachAbort")
                .field("attempt", attempt)
                .finish(),
            Self::ReattachCommit { attempt, admitted } => f
                .debug_struct("ReattachCommit")
                .field("attempt", attempt)
                .field("admitted", admitted)
                .finish(),
            Self::ReattachConfirm { attempt, scope, .. } => f
                .debug_struct("ReattachConfirm")
                .field("attempt", attempt)
                .field("scope", scope)
                .finish(),
            Self::EnsureRebaselineDemand { scope, .. } => f
                .debug_struct("EnsureRebaselineDemand")
                .field("scope", scope)
                .finish(),
            Self::PrepareSelectionResets { scopes, .. } => f
                .debug_struct("PrepareSelectionResets")
                .field("scopes", scopes)
                .finish(),
            Self::PrepareTopology { .. } => f.debug_struct("PrepareTopology").finish(),
            Self::ActivateTopology { .. } => f.debug_struct("ActivateTopology").finish(),
            Self::AckTopology { token, verdict, .. } => f
                .debug_struct("AckTopology")
                .field("token", token)
                .field("verdict", verdict)
                .finish(),
            Self::ArmLiveExposure { scope, .. } => f
                .debug_struct("ArmLiveExposure")
                .field("scope", scope)
                .finish(),
            Self::RecordCheckpoint {
                lane_generation, ..
            } => f
                .debug_struct("RecordCheckpoint")
                .field("lane_generation", lane_generation)
                .finish(),
            Self::RecordRestartIntent { scope, .. } => f
                .debug_struct("RecordRestartIntent")
                .field("scope", scope)
                .finish(),
            Self::GetLedger { .. } => f.debug_struct("GetLedger").finish(),
            Self::GetBackfill { scope, .. } => {
                f.debug_struct("GetBackfill").field("scope", scope).finish()
            }
            Self::GetChangeCursor {
                scope, claim_for, ..
            } => f
                .debug_struct("GetChangeCursor")
                .field("scope", scope)
                .field("claim_for", claim_for)
                .finish(),
            Self::GetChangeCursorClassified {
                scope, claim_for, ..
            } => f
                .debug_struct("GetChangeCursorClassified")
                .field("scope", scope)
                .field("claim_for", claim_for)
                .finish(),
            Self::PersistEstablished { cursor, .. } => f
                .debug_struct("PersistEstablished")
                .field("scope", &cursor.scope)
                .finish(),
            Self::AdoptSaved {
                scope, receipts, ..
            } => f
                .debug_struct("AdoptSaved")
                .field("scope", scope)
                .field("receipts", &receipts.len())
                .finish(),
            Self::ClassifySaved {
                scope, receipts, ..
            } => f
                .debug_struct("ClassifySaved")
                .field("scope", scope)
                .field("receipts", &receipts.len())
                .finish(),
            Self::InspectChangeRows { scopes, .. } => f
                .debug_struct("InspectChangeRows")
                .field("scopes", &scopes.len())
                .finish(),
            Self::IssueBackfillPermit { scope, .. } => f
                .debug_struct("IssueBackfillPermit")
                .field("scope", scope)
                .finish(),
            Self::PersistBackfill { checkpoint, .. } => f
                .debug_struct("PersistBackfill")
                .field("scope", &checkpoint.scope)
                .finish(),
            Self::DiscardBackfillProgress { request, .. } => f
                .debug_struct("DiscardBackfillProgress")
                .field("scope", &request.scope)
                .finish(),
            Self::ResetAccountForSchemaRecovery { .. } => {
                f.write_str("ResetAccountForSchemaRecovery")
            }
            Self::ResetScope { scope, kind, .. } => f
                .debug_struct("ResetScope")
                .field("scope", scope)
                .field("kind", kind)
                .finish(),
            Self::ApplyRepair { resolutions, .. } => f
                .debug_struct("ApplyRepair")
                .field("resolutions", &resolutions.len())
                .finish(),
            Self::AcknowledgePublication { publication, .. } => f
                .debug_struct("AcknowledgePublication")
                .field("publication", publication)
                .finish(),
            Self::DeliverRebaselineEnd { end, .. } => f
                .debug_struct("DeliverRebaselineEnd")
                .field("scope", &end.scope)
                .finish(),
            Self::ReevaluateRebaseline { .. } => f.write_str("ReevaluateRebaseline"),
            Self::RecordDebt { stamped, .. } => f
                .debug_struct("RecordDebt")
                .field("generation", &stamped.generation)
                .finish(),
            Self::RecordBarrier { incident, .. } => f
                .debug_struct("RecordBarrier")
                .field("key", &incident.key)
                .finish(),
            Self::CrossWaivedBarriers {
                report, generation, ..
            } => f
                .debug_struct("CrossWaivedBarriers")
                .field("domain", &report.domain)
                .field("generation", generation)
                .finish(),
            Self::ScopeBarrierBlocked { scope, .. } => f
                .debug_struct("ScopeBarrierBlocked")
                .field("scope", scope)
                .finish(),
            Self::OperatorDecision { key, decision, .. } => f
                .debug_struct("OperatorDecision")
                .field("key", key)
                .field("decision", decision)
                .finish(),
        }
    }
}

impl WriterRequest {
    /// Refuse work without inventing durable state when the initial ledger read
    /// failed. No provisional rows can exist until that read succeeds. Both
    /// resume reads refuse, since whether the scope owes a deletion purge is
    /// recorded in the ledger, and the boolean policy query conservatively
    /// refuses too.
    pub(super) async fn reject_unloaded(
        self,
        error: Error,
        pending_debt: &mut Vec<crate::cursor::coverage::StampedReport>,
    ) {
        match self {
            // `Writer::dispatch` answers an Ack itself, since a valid one must
            // retire its publication; this arm only keeps the refusal total.
            WriterRequest::Ack(req) => {
                if let Some(done) = req.complete {
                    let _ = done.send(Err(Error::AckStore(Box::new(error))));
                }
            }
            WriterRequest::LoadLineage { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::AdoptSaved { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::ClassifySaved { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::InspectChangeRows { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::BeginLineage { done, .. } => {
                let _ = done.send(Err(error.into()));
            }
            WriterRequest::ReattachInsert { done, .. }
            | WriterRequest::PersistEstablished { done, .. }
            | WriterRequest::ResetScope { done, .. }
            | WriterRequest::EnsureRebaselineDemand { done, .. }
            | WriterRequest::PrepareSelectionResets { done, .. }
            | WriterRequest::ActivateTopology { done }
            | WriterRequest::RecordBarrier { done, .. }
            | WriterRequest::ResetAccountForSchemaRecovery { done } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::ApplyRepair { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::AckTopology { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::DeliverRebaselineEnd { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::ReevaluateRebaseline { done } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::PrepareTopology { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::DiscardBackfillProgress { done, .. } => {
                let _ = done.send(Err(error));
            }
            // A repair acknowledgement retires nothing here, unlike a
            // checkpoint ack: a repair publication holds no boundary
            // registration, so it gates no pause / checkpoint_now, and its
            // claim and parked resolutions must survive for the retry that
            // applies them once the ledger loads.
            WriterRequest::AcknowledgePublication { done, .. } => {
                let _ = done.send(Err(Error::AckStore(Box::new(error))));
            }
            WriterRequest::RecordDebt { stamped, done } => {
                pending_debt.push(stamped);
                let _ = done.send(Err(error));
            }
            WriterRequest::CrossWaivedBarriers { done, .. }
            | WriterRequest::OperatorDecision { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::ArmLiveExposure { done, .. }
            | WriterRequest::RecordRestartIntent { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::ScopeBarrierBlocked { done, .. } => {
                let _ = done.send(Err(error));
            }
            // Whether the lane owes a purge is in the ledger this writer
            // cannot read: refused, an under-report.
            WriterRequest::RecordCheckpoint { done, .. } => {
                let _ = done.send(false);
            }
            WriterRequest::GetLedger { done } => {
                let _ = done.send(Err(error));
            }
            // Both need the ledger: a permit is issued only by a writer that can
            // later judge completion against it.
            WriterRequest::PersistBackfill { done, .. } => {
                let _ = done.send(Err(error));
            }
            WriterRequest::IssueBackfillPermit { done, .. } => {
                let _ = done.send(Err(error));
            }
            // Fails closed: whether the scope owes a deletion purge is recorded
            // in the ledger this writer cannot read, and a resume row of a
            // deleted folder is exactly what must not be handed out. The
            // orchestrator walks from scratch on a read error, and nothing a
            // walk publishes can be acknowledged without the ledger anyway.
            WriterRequest::GetBackfill { done, .. } => {
                let _ = done.send(Err(error));
            }
            // Fails closed for the same reason as `GetBackfill`: a deleted
            // folder's cursor is what must not be handed to a folder recreated
            // under its id. Never as `SchemaIncompatible`, which callers read
            // as a verdict about the cursor row.
            WriterRequest::GetChangeCursor { done, .. } => {
                let _ = done.send(Err(super::purge_read_error(error)));
            }
            // Never `PurgeBlocked`: an unreadable ledger is the whole account's.
            WriterRequest::GetChangeCursorClassified { done, .. } => {
                let _ = done.send(Err(ChangeRead::Failed(super::purge_read_error(error))));
            }
            // An unapplied abort is unanswered. Its caller may repost it,
            // and its durable undo remains recoverable on the next attach.
            WriterRequest::ReattachAbort { .. } => {}
            WriterRequest::ReattachCommit { .. } => {}
            // Dropped unanswered: an unapplied confirmation must fail the
            // establishment, never let it report a pardonable row.
            WriterRequest::ReattachConfirm { .. } => {}
        }
    }
}

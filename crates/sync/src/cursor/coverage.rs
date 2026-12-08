//! Coverage claims awaiting the acknowledgement that makes them durable.
//!
//! Coverage cannot travel with the checkpoint itself: `Checkpoint::Change`
//! carries a `ChangeCursor`, which is protocol-owned opaque bytes plus an
//! envelope tag, and it crosses the broadcast channel to a consumer and back
//! through `ack`. Widening it would push engine-internal concepts
//! through a published type every consumer matches on.
//!
//! So the producer records the claim here when it emits a checkpoint-bearing
//! batch, and the single durable writer reads it back when the matching
//! acknowledgement arrives. The record it then writes is still ONE atomic store
//! operation carrying both cursor and coverage - this map is in-memory engine
//! state on the path to that write, not a second durable stream.
//!
//! Losing it on a crash is consistent by construction: if the process dies
//! before the acknowledgement, the checkpoint never became durable either, so
//! no cursor advanced and there is nothing to remember.
//!
//! # Why publication identity, and not the checkpoint
//!
//! An earlier design keyed claims by `CursorScope`. That is unsound the moment
//! more than one thing per scope is in flight: two backfill partitions of one
//! scope each publish a checkpoint, the second overwrites the first's claim,
//! and acknowledging the FIRST then persists the second's coverage.
//!
//! Keying by `Checkpoint` is better and still not sufficient, because
//! `Checkpoint: Eq` is value equality, not a claim about publication identity:
//!
//! - `BackfillRunner` counts only entries a page MATERIALIZED, so a page whose
//!   content was entirely unrepresentable increments nothing; with no progress
//!   marker the next `BackfillCheckpoint` is byte-identical to its predecessor
//!   while describing a different boundary and a different coverage report.
//! - Inventory fusion publishes the same final checkpoint twice, once on the
//!   final batch and once on `Done`.
//! - A later walk can legitimately produce the same cursor bytes as an earlier
//!   one while proving different coverage.
//!
//! So the engine issues its own monotonic `AckToken` per checkpoint-
//! bearing publication, and the acknowledgement names it.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use bifrost_types::{Checkpoint, CursorScope, InventoryCoverageReport};

mod reports;
pub(crate) use reports::ReportList;

/// Engine-issued identity for one checkpoint publication.
///
/// Monotonic identity plus the immutable receipt needed to acknowledge after
/// the issuing writer has restarted. Consumers persist the whole value beside
/// the batch using `encode_ack_token`, not only its numeric identity.
#[derive(Debug, Clone)]
pub struct PublicationReceipt {
    pub(crate) account: Option<bifrost_types::AccountId>,
    pub(crate) replay: Option<Vec<super::DebtLedger>>,
    /// The exact checkpoint stream this receipt may acknowledge. `None` is the
    /// repair stream, which intentionally has no checkpoint.
    pub(crate) checkpoint: Option<Checkpoint>,
    /// The coverage evidence that must land atomically with the checkpoint.
    pub(crate) claim: CoverageClaim,
    /// For a backfill walk's publications: the scope's undelivered watermark
    /// when the walk began. A completion marker and every runner-minted page
    /// carry it; `None` for every other publication. A page whose walk has
    /// recorded a loss since is acknowledged without its row or its proof
    /// (the ack writer's `walk_whole`), and a marker is refused.
    ///
    /// It rides the RECEIPT rather than the boundary registration because the
    /// question it answers - "is the walk this marker concludes still whole?" -
    /// outlives the registration. A transient store failure retires the entry
    /// and the consumer legitimately retries; a later publication on the same
    /// stream supersedes it. In both cases the entry is gone while the
    /// acknowledgement is still perfectly valid, and a watermark that vanished
    /// with the entry read as "cannot be vouched for", was refused, and DELETED
    /// the scope's rows underneath a consumer that had done nothing wrong.
    ///
    /// It is only meaningful to the `PendingCoverage` that minted it: see
    /// [`PendingCoverage::walk_watermark`].
    pub(crate) walk_watermark: Option<crate::cursor::UndeliveredMark>,
    /// The scope lineage this publication was admitted under, for a scope
    /// whose provider has identity generations. The writer refuses an
    /// acknowledgement whose lineage is not the scope's current one, live or
    /// replayed across a restart, before it reads a claim or the ledger: a
    /// position of a retired lineage describes rows the consumer has swept.
    pub(crate) lineage: Option<crate::cursor::LineageId>,
    /// The random identity of the `PendingCoverage` that minted this receipt,
    /// part of the token's identity. `None` for a token decoded from a codec
    /// version older than 5, which predates the field: such a token was minted
    /// by an earlier process and is foreign to every ledger alive now.
    ///
    /// The publication number alone cannot carry this. Its segment counts
    /// ledgers from zero in each process, so a receipt the consumer saved
    /// before a restart carries the same segment, and can carry the same
    /// number, as a live publication of the new process. Comparing that number
    /// made the old receipt answer for the live claim, skip the foreign
    /// backfill withhold, and retire the live publication on a store failure.
    pub(crate) issuer: Option<u128>,
    /// Where this change publication's position sits in its row ancestry
    /// (`cursor::chain`), bound to this receipt's own checkpoint: a live
    /// acknowledgement writes the row under its tag, and a saved receipt
    /// handed to a later attach may make the position durable when it
    /// descends from the stored row. Folding and debt replay never move it to
    /// another receipt. `None` for every other publication, and for a token
    /// decoded from a codec version older than 7.
    pub(crate) chain: Option<crate::cursor::ChainPosition>,
    /// For a complete rebaseline End (`Change::Rebaseline(Rebaseline::End)`):
    /// the scope demand and repair attempt its acknowledgement may settle.
    /// The writer settles only against the issuance it recorded for this
    /// exact token, so a receipt replayed after a restart settles nothing.
    /// `None` for every other publication, and for a token decoded from a
    /// codec version older than 8.
    pub(crate) settlement: Option<EndSettlement>,
    /// For a backfill publication that went to a numbered receiver: its place
    /// in this ledger's account-wide sequence of backfill DATA pages that
    /// reached numbered fan-out (a completion marker carries the count at its
    /// send and adds none). The ack writer counts durably acknowledged pages
    /// from it: an acknowledgement certifies every data publication before it
    /// in numbered-stream order, so a fresh commit of rank `n` vouches for
    /// every ranked page through `n` (see [`PendingCoverage::rank_numbered_send`]).
    /// `None` for every other publication, for one minted while no numbered
    /// receiver was live (an observer-only send must not carry a position in
    /// the numbered stream), and for a token decoded from a codec version
    /// older than 9. Meaningful only to the ledger that minted it.
    pub(crate) page_rank: Option<u64>,
}

/// What a complete rebaseline End's acknowledgement names: the demand and the
/// attempt, as canonical UUID bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EndSettlement {
    pub(crate) demand: [u8; 16],
    pub(crate) attempt: [u8; 16],
}

/// Which lineage a publication claims, checked under the coverage lock in the
/// same critical section as its fence and its registration or send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LineageClaim {
    /// No lineage check, no lineage on the receipt. Test registrations only.
    #[cfg(test)]
    Unchecked,
    /// The publication announces this generation (`None`: announces nothing).
    /// Admitted only while the scope's lineage names exactly that (see
    /// `LineageGate::admit`); the receipt carries the lineage id.
    Announcing(Option<bifrost_types::IdentityGeneration>),
    /// A backfill completion marker. It announces nothing of its own: the
    /// pages it concludes were admitted under the walk's fence, and a lineage
    /// begin moves that fence, so whatever lineage is present now is the
    /// walk's. Refused while a begin is in flight.
    Current,
}

/// Coverage proof order, issued by the coverage owner, never by repair ids.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct WalkGeneration(u64);

impl WalkGeneration {
    // The durable envelope and fingerprint keep the original eight bytes.
    pub(super) const fn to_le_bytes(self) -> [u8; 8] {
        self.0.to_le_bytes()
    }

    pub(crate) const fn restore(value: u64) -> Self {
        Self(value)
    }

    #[cfg(test)]
    pub(crate) const fn for_test(value: u64) -> Self {
        Self(value)
    }
}

/// Authority carried by a writer of a resumable change row.
pub(crate) enum RebaselineRowEvidence<'a> {
    Receipt(&'a AckToken),
    Establishment(ScopeFence),
}

/// Exclusive publication bound, issued only under the coverage ledger lock.
///
/// The second field is the scope's observation epoch at the moment the fence
/// was READ (`PendingCoverage::scope_fence`, `backfill_walk_start`): the
/// stamp a non-live walk carries so its publication cut can tell whether a
/// rebaseline splice landed since it observed (`ObservationGate`). It takes
/// no part in equality, ordering or hashing: two reads of one bound are the
/// same fence whatever the epoch, so every reset comparison is unchanged.
#[derive(Debug, Clone, Copy)]
pub struct ScopeFence(u64, u64);

impl PartialEq for ScopeFence {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for ScopeFence {}

impl PartialOrd for ScopeFence {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScopeFence {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.cmp(&other.0)
    }
}

impl ScopeFence {
    fn excludes(self, publication: &AckToken) -> bool {
        self.0 > publication.0.0
    }

    fn after_number(publication: PublicationNumber) -> Self {
        Self(publication.0.saturating_add(1), 0)
    }

    fn is_raised(self) -> bool {
        self.0 != 0
    }

    fn observed(self, epoch: u64) -> Self {
        Self(self.0, epoch)
    }

    #[cfg(test)]
    pub(crate) const fn for_test(value: u64) -> Self {
        Self(value, 0)
    }
}

/// One scope's observation gate (ruling 13 of the consumer rebaseline
/// design; `reference/sync/rebaseline.md`, "Rebaseline sweeps"). While a rebaseline
/// attempt is open the gate is closed to every non-live observer of the
/// scope (partition backfill, repair hints), and its epoch moves at the
/// attempt's Begin and again at its splice or abandonment, so an observation
/// stamped before either is refused at its publication cut: the consumer's
/// projection at a complete End must equal the provider's rebased baseline,
/// and a page observed before the sweep and applied after it would make it
/// differ with nothing left to report the difference.
#[derive(Debug, Clone, Copy, Default)]
struct ObservationGate {
    epoch: u64,
    closed: Option<[u8; 16]>,
}

/// Which rebaseline unit a [`PendingCoverage::with_rebaseline_unit`] send is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RebaselineUnit {
    /// The attempt's Begin: once sent, the attempt owes its cohort an End.
    Begin([u8; 16]),
    /// The attempt's End, complete (the writer's splice) or incomplete (the
    /// attempt's abandonment, however it ends).
    End { attempt: [u8; 16], complete: bool },
}

/// One open rebaseline attempt's terminal: who may still send its End.
///
/// Separate from the observation gate on purpose. A reset reopens the gate
/// (it voids the attempt), but the consumer still holds the attempt's stage,
/// so the End stays owed; and a complete End that reached a receiver keeps the
/// gate closed until the writer has installed the rebased cursor.
#[derive(Debug, Clone, Copy)]
struct RebaselineTerminal {
    attempt: [u8; 16],
    /// A complete End reached a receiver: the writer owns the rest (installing
    /// the rebased cursor, then reopening the gate), and no incomplete End
    /// may follow.
    completing: bool,
}

/// Snapshot of a scope's undelivered-page count, issued by its coverage ledger.
/// Equality is the walk-completion operation; it is not a publication bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct UndeliveredMark(pub(super) u64);

impl UndeliveredMark {
    #[cfg(test)]
    pub(crate) fn after_loss(mut self, count: usize) -> Self {
        self.record_loss(count);
        self
    }

    #[cfg(test)]
    pub(crate) const fn for_test(value: u64) -> Self {
        Self(value)
    }

    fn record_loss(&mut self, count: usize) {
        self.0 += count as u64;
    }
}

/// Compact publication sequence, minted only by the coverage ledger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PublicationNumber(pub(super) u64);

impl std::fmt::Display for PublicationNumber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

/// Engine-issued acknowledgement token.
///
/// `number()` exposes the compact identity consumers may log and key on.
/// The receipt is the durable meaning of that identity and must be retained
/// with it across writer restarts.
///
/// This type is `Clone` and NOT `Copy`, which it once was. The ergonomic cost
/// is real and was judged unavoidable: carrying the receipt behind an `Arc` is
/// what lets an acknowledgement replay after the issuing writer restarts, and
/// a bare `u64` cannot. Accepted residual, not a regression to undo.
///
/// The id's high 32 bits are a segment drawn from a process-wide allocator
/// (a fresh one each time a ledger's counter runs out), so the numbers one
/// ledger mints are strictly increasing. Numbers are ordered only against ids
/// of the same ledger: a fence or watermark treats an id another ledger minted
/// as having no position in its order. Segments restart at zero with the process,
/// so identity across restarts comes from the receipt's random issuer instead:
/// equality, hashing and [`PendingCoverage::minted_here`] all include it, which
/// is what tells a replay from a prior attachment or a prior process apart
/// from anything this one issued.
///
/// Account writers bind the receipt to an account before publishing. Replay
/// checks that identity before resolving either live or restored evidence.
///
/// Receipt-based ack replay is otherwise scoped to a single `PendingCoverage`
/// instance per attachment, so across a detach and re-attach a late ack of a
/// PRIOR incarnation's publication replays from its receipt. The ack writer
/// never writes such a replay's position, of either lane (a change receipt
/// still contributes its debt, behind a reset fence or not; a backfill receipt
/// imports nothing): the fresh attachment may already have made a later
/// position of the scope durable, and nothing orders the two. A change cursor
/// written back over it rewinds the scope, and a snapshot-diff provider then
/// never reports the deletion of an object the consumer committed in between;
/// a backfill row is a resume POSITION, so re-persisting one a discard removed
/// hands the next walk a place to start beyond a hole. The replay answers
/// `Withheld(Unvouchable)`.
#[derive(Debug, Clone)]
pub struct AckToken(
    pub(crate) PublicationNumber,
    pub(crate) std::sync::Arc<PublicationReceipt>,
);

impl AckToken {
    /// Exact checkpoint carried by this token; absent for repair publications.
    #[must_use]
    pub fn checkpoint(&self) -> Option<&Checkpoint> {
        self.1.checkpoint.as_ref()
    }

    /// Compact identity for diagnostics, without exposing receipt construction.
    #[must_use]
    pub fn number(&self) -> PublicationNumber {
        self.0
    }
}

impl PartialEq for AckToken {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0 && self.1.account == other.1.account && self.1.issuer == other.1.issuer
    }
}
impl Eq for AckToken {}
impl std::hash::Hash for AckToken {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state);
        self.1.account.hash(state);
        self.1.issuer.hash(state);
    }
}
impl PartialOrd for AckToken {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for AckToken {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0.cmp(&other.0).then_with(|| {
            self.1
                .account
                .as_ref()
                .map(|account| &account.0)
                .cmp(&other.1.account.as_ref().map(|account| &account.0))
                .then_with(|| self.1.issuer.cmp(&other.1.issuer))
        })
    }
}

/// What a publication will make durable once acknowledged.
#[derive(Debug, Clone)]
pub struct CoverageClaim {
    /// Durable authority of the publishing walk. Folding keeps the survivor's authority.
    pub(crate) lane_generation: Option<crate::LaneGeneration>,
    /// The coverage reports this acknowledgement makes safe to persist.
    ///
    /// A `Vec`, not one report, because supersession FOLDS: when a newer
    /// publication supersedes an older outstanding one for acknowledgement
    /// purposes, the survivor has to absorb the superseded claim or the
    /// control path stops waiting for it while its obligations are quietly
    /// discarded. Within one inventory walk a page may name only its own
    /// obligations, so folding is what keeps an earlier page's debt alive when
    /// a later page supersedes it; across backfill partitions it is what keeps
    /// partition A's debt alive when B supersedes it.
    ///
    /// Each report keeps the generation of the walk that produced it. Folded
    /// and carried reports come from other publications, often other walks,
    /// and stamping them all with one generation would let an older walk's
    /// proof discharge debt a newer walk observed, or make older debt read as
    /// newer.
    ///
    /// Stored as a shared-prefix sequence: a fold makes the survivor's list
    /// a new segment over the folded live list, so the receipts of a
    /// partition's superseded pages share their common evidence in memory
    /// (see `reports::ReportList`).
    pub(crate) reports: ReportList,
    /// The newest generation any report carries (or the publishing walk's,
    /// for a claim with none). Only the acknowledgement token's header reads
    /// it; every ingestion reads the per-report stamp.
    pub(crate) generation: crate::cursor::WalkGeneration,
}

/// One coverage report and the walk generation that produced it.
#[derive(Debug, Clone)]
pub(crate) struct StampedReport {
    pub(crate) report: InventoryCoverageReport,
    pub(crate) generation: crate::cursor::WalkGeneration,
    /// Minted when the report first enters a claim and kept by every copy
    /// (fold, carry, receipt, saved token), so the ledger can tell a second
    /// door presenting the same report from fresh evidence. `None` only for
    /// a report built outside a claim. See `ledger::SightingId`.
    pub(crate) origin: Option<super::ledger::ReportOrigin>,
}

impl StampedReport {
    /// A report with no identity: every admission of it is fresh evidence.
    pub(crate) fn unidentified(
        report: InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
    ) -> Self {
        Self {
            report,
            generation,
            origin: None,
        }
    }
}

impl std::ops::Deref for StampedReport {
    type Target = InventoryCoverageReport;

    fn deref(&self) -> &Self::Target {
        &self.report
    }
}

impl CoverageClaim {
    #[cfg(test)]
    pub(crate) fn with_test_generation(mut self, generation: crate::LaneGeneration) -> Self {
        self.lane_generation = Some(generation);
        self
    }

    #[must_use]
    pub(crate) fn new(
        report: InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
    ) -> Self {
        Self {
            lane_generation: None,
            reports: vec![StampedReport {
                report,
                generation,
                origin: Some(super::ledger::ReportOrigin::mint()),
            }]
            .into(),
            generation,
        }
    }

    /// Absorb a superseded claim. Order is preserved so the older proof is
    /// ingested first, and every report keeps its own generation.
    ///
    /// A maximal run of adjacent `Complete` reports over the SAME
    /// `CoverageDomain` (snapshot included) AND the same generation collapses
    /// to one. A clean partition walk stamps every page `Complete(partition)`,
    /// so without this the survivor of n unacknowledged pages carried n copies
    /// of one proof, every retained subsumed receipt its own prefix of them,
    /// and each saved token encoded them all. Ingesting the same proof twice
    /// in a row under one generation changes no debt, barrier, policy,
    /// lineage or discharge: `record_proof` may keep a redundant duplicate in
    /// `proved`, which no coverage decision counts. Two equal domains at
    /// different generations are different proofs (the newer one discharges
    /// debt the older cannot), so both stay. Adjacency is otherwise the whole
    /// condition. Any report between two equal proofs - carried debt, a
    /// degraded page - stays a separator, because `Complete(D); Degraded(a);
    /// Complete(D)` discharges `a` and the shorter sequence would not.
    /// Degraded reports are never merged; they are the debt itself.
    ///
    /// The collapse is an invariant of `ReportList` (every construction
    /// applies it), so a fold checks only the seam and this claim's own
    /// reports. `other`'s list is shared, not copied: this is what keeps a
    /// partition's retained receipts linear rather than quadratic.
    pub fn absorb(&mut self, other: Self) {
        let mut reports = other.reports;
        reports.extend(std::mem::take(&mut self.reports));
        self.reports = reports;
        self.generation = self.generation.max(other.generation);
    }

    /// Keep only what this claim OWES, discarding what it proves clean.
    ///
    /// The carry-forward path for a batch the consumer never received. A
    /// degraded report describes obligations the engine must remember whether
    /// or not anyone saw the batch, so it survives. A `Complete` report is the
    /// opposite: it DISCHARGES debt on the strength of an enumeration the
    /// consumer took delivery of, and folding it into a later publication would
    /// discharge obligations against a batch that was destroyed in the ring.
    /// Under-reporting coverage costs a re-walk; over-reporting it loses
    /// objects nobody sees again.
    #[must_use]
    pub fn debt_only(mut self) -> Self {
        self.reports = self.reports.debt_only();
        self
    }

    #[must_use]
    fn is_empty(&self) -> bool {
        self.reports.is_empty()
    }

    /// Whether acknowledging this claim records any proof: whether it holds a
    /// `Complete` report.
    #[must_use]
    pub fn proves(&self) -> bool {
        self.reports.proves()
    }
}

/// Which stream a publication belongs to.
///
/// Two jobs, and the second is why this is not just a supersession key.
///
/// It is the supersession key: broadcasts within one stream come from a single
/// sequential task, so the newest subsumes its predecessors.
///
/// It is also the ACKNOWLEDGEMENT stream. `ack` derives it from the token
/// checkpoint, selecting `Repair` when the token carries no checkpoint. A repair
/// acknowledgement naming a checkpoint publication therefore
/// finds nothing instead of consuming it - without that check it would consume
/// the claim, the later real acknowledgement would short-circuit as already
/// persisted, and the engine would announce a durable boundary the store never
/// wrote.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum PublicationStream {
    /// One scope's changes stream. Driven by a single sequential task, so the
    /// newest advance subsumes its predecessors.
    Change(CursorScope),
    /// One backfill PARTITION of one scope. The partition belongs in the key:
    /// two partitions of a scope are explicitly in flight together, neither
    /// subsumes the other, and folding them into one stream would make
    /// acknowledging partition A - a batch the consumer really received -
    /// resolve to an unknown publication once B published.
    Backfill(CursorScope, bifrost_types::Partition),
    /// A `Checkpoint` variant this revision does not recognise. Never
    /// supersedes: with no key there is no proof that one publication subsumes
    /// another.
    UnkeyedCheckpoint,
    /// A repair notification. Carries no checkpoint and is acknowledged through
    /// `SyncEngine::ack`.
    Repair,
}

/// Which family a stream belongs to, for the invalidations that are about one
/// family rather than about the whole scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublicationStreamKind {
    Backfill,
    Change,
    Other,
}

impl PublicationStream {
    fn kind(&self) -> PublicationStreamKind {
        match self {
            Self::Backfill(..) => PublicationStreamKind::Backfill,
            Self::Change(_) => PublicationStreamKind::Change,
            Self::UnkeyedCheckpoint | Self::Repair => PublicationStreamKind::Other,
        }
    }

    fn of(checkpoint: &Checkpoint) -> Self {
        match checkpoint {
            Checkpoint::Change(cursor) => Self::Change(cursor.scope.clone()),
            Checkpoint::Backfill(backfill) => {
                Self::Backfill(backfill.scope.clone(), backfill.partition.clone())
            }
            _ => Self::UnkeyedCheckpoint,
        }
    }

    fn supersedes(&self) -> bool {
        matches!(self, Self::Change(_) | Self::Backfill(..))
    }

    /// The cursor scope whose durable rows this stream writes, if any. Repair and
    /// unkeyed streams write no scope-owned row and are therefore never fenced by
    /// a scope reset.
    fn scope(&self) -> Option<&CursorScope> {
        match self {
            Self::Change(scope) | Self::Backfill(scope, _) => Some(scope),
            Self::UnkeyedCheckpoint | Self::Repair => None,
        }
    }

    fn belongs_to(&self, scope: &CursorScope) -> bool {
        self.scope() == Some(scope)
    }
}

/// One live publication.
#[derive(Debug, Clone)]
struct Publication {
    stream: PublicationStream,
    claim: CoverageClaim,
}

/// One page an entry SUPERSEDED, with the three facts the stream needs about it:
/// its identity, its own delivery stamp, and who has read it.
///
/// A tuple carried the first two of these; the receipt bit made the positions
/// stop being self-describing, and every site that folds, sweeps or retires a
/// page has to be right about which of them it is reading.
#[derive(Debug, Clone)]
struct SubsumedPage {
    id: AckToken,
    /// This page's OWN delivery stamp, never the survivor's. See
    /// [`BoundaryEntry::subsumed`].
    delivered_at: Option<crate::delivery::ReceiverSequence>,
    /// Which numbered receivers have READ this page. See
    /// [`BoundaryEntry::readers`].
    readers: Vec<crate::delivery::ReceiverSequence>,
}

/// One outstanding boundary registration: a batch the engine has published and
/// the consumer has not answered for.
///
/// This entry is ALSO the backfill stream's unit of capacity, and that is
/// deliberate rather than convenient. An earlier revision kept a second map of
/// capacity permits beside this one, keyed and released separately, and two
/// consecutive cold reviews found the same class of defect four times over: the
/// two registries disagreed about what was in flight. Every mutation below
/// already had to be right about "is this publication still awaiting the
/// consumer"; making capacity a property of the entry means supersession,
/// acknowledgement, retirement, abandonment and scope invalidation each release
/// capacity because they already remove or fold this record, with nothing extra
/// to remember at the call site.
#[derive(Debug, Clone)]
struct BoundaryEntry {
    id: AckToken,
    stream: PublicationStream,
    checkpoint: Checkpoint,
    /// Which numbered receivers have READ this batch.
    ///
    /// This is the backfill stream's PERMIT, and it is deliberately not the
    /// acknowledgement. What overruns the broadcast ring is pages nobody has
    /// taken out of it; an acknowledgement is a promise about the consumer's own
    /// durability, made on whatever schedule the consumer likes. Binding the
    /// producer to the acknowledgement made a consumer that batches its
    /// acknowledgements deadlock against a producer parked on the bound. Set
    /// from `ChangesReceiver`'s read path, for NUMBERED receivers only - an
    /// unnumbered reader never acknowledges, so its read must not free the
    /// producer to run further ahead of the one that does.
    ///
    /// A page charges the backfill bound while an eligible live numbered
    /// reader has yet to receive it. Settling a registration removes its reader
    /// set and charge. The delivery queue independently tracks any unread copies.
    ///
    /// Read and acknowledged free different things: a read returns stream
    /// capacity, an acknowledgement retires the registration (and with it the
    /// boundary waiter and the coverage claim). A page that was read and never
    /// acknowledged is still an unanswered page, so it is still a recorded loss
    /// if its reader departs - see [`PendingCoverage::receiver_departed`],
    /// which does not consult this list.
    readers: Vec<crate::delivery::ReceiverSequence>,
    /// Publications this entry SUPERSEDED that the consumer has still not
    /// acknowledged.
    ///
    /// The one place the "capacity is the live record" rule needed a correction.
    /// Supersession removes the older entry ON PURPOSE - it is what lets a
    /// consumer persist N batches of one partition, acknowledge only the last,
    /// and still reach a boundary, for any N below the stream capacity - so under
    /// the bare rule a partition could publish unboundedly
    /// many pages while never holding more than one live record, and the flow
    /// control would not bind at all. The survivor therefore inherits the
    /// capacity charge of what it superseded, and an acknowledgement of a
    /// superseded id (which the consumer may legitimately send: it really
    /// received that batch) releases exactly that one page's worth.
    ///
    /// NOT bounded by the stream capacity. It was, while the charge was the
    /// unacknowledged page: the producer parked once the charge reached the
    /// bound, so no partition could fold more than that many pages into one
    /// record. Under the receipt bound a page every eligible reader has READ
    /// carries no charge, so a consumer that reads without acknowledging lets one
    /// partition's history grow with the partition - each retained id holding a
    /// `PublicationReceipt`, and each still needed, because the departure sweep
    /// judges the completion guarantee one page at a time and a read page whose
    /// reader leaves is still a loss. That is the memory face of what the receipt
    /// bound deliberately gives up: it bounds the ring, not the consumer's
    /// unpersisted backlog. `PublicationStream::Change` still inherits nothing at all.
    ///
    /// Say the size plainly, because it is a memory bound a consumer controls:
    /// this list grows with the number of pages ONE PARTITION publishes while the
    /// consumer reads without acknowledging, and nothing caps it. For a `Fixed`
    /// or `OpenPages` plan the partition is a slice of the scope; for the `Full`
    /// plan - which is what JMAP Email uses - there is ONE partition per scope, so
    /// the growth is over the whole scope's backfill. A consumer that never
    /// acknowledges therefore retains one `AckToken`, and with it one
    /// `PublicationReceipt` and its whole coverage claim, per page of the walk.
    /// The cumulative claim is also intentional restart evidence: an application
    /// can save any page token and retry its acknowledgement after a crash. A
    /// number-only receipt would lose both that page's debt and its coverage
    /// proof. In memory those claims share storage (`ReportList`): each
    /// receipt's list extends the one it folded, so the retained evidence is
    /// linear in the partition's pages, not quadratic. Each ENCODED token stays
    /// standalone and cumulative. A hard bound was refused: a durable evidence
    /// row would need a store write before every page is handed out, a
    /// lifetime for rows a consumer's saved tokens may name forever, and a
    /// missing-row outcome that cannot certify past unknown debt; encoding only
    /// a delta would end "acknowledge only the last page".
    /// Filed rather than fixed: dropping a read subsumed page's receipt claim once
    /// every eligible reader has read it would bound this, at the cost of the
    /// departure sweep no longer being able to judge that page's completion
    /// guarantee one page at a time.
    ///
    /// Each carries its OWN `delivered_at`, not the survivor's. A page and the
    /// page that superseded it can have entirely different readers - send P to A,
    /// let B subscribe, then send Q on the same partition - and judging P by Q's
    /// stamp says B could have read P when B joined the ring after it. The sweep
    /// has to ask the question once per page.
    subsumed: Vec<SubsumedPage>,
    /// The subscriber sequence at the moment this batch was broadcast, i.e. the
    /// number of receivers the account had ever handed out by then.
    ///
    /// Only receivers created BEFORE that point can have received this batch: a
    /// numbered receiver starts with an empty queue. If every live
    /// receiver was created at or after this sequence, nothing can ever
    /// acknowledge this publication and its capacity must come back. `None`
    /// until the send has actually happened, which is what stops a receiver that
    /// subscribes between the registration and the send from being judged unable
    /// to acknowledge a batch it is in fact about to receive.
    delivered_at: Option<crate::delivery::ReceiverSequence>,
}

impl BoundaryEntry {
    /// How much stream capacity this entry accounts for: every page it stands
    /// for, itself plus everything folded into it, that some live numbered
    /// receiver could still be holding in the ring.
    ///
    /// Counted per page rather than per entry, because supersession folds a
    /// partition's history into one record and the pages inside it are read at
    /// different moments.
    fn unread_charge(&self, live: &BTreeSet<crate::delivery::ReceiverSequence>) -> usize {
        usize::from(Self::page_unread(self.delivered_at, &self.readers, live))
            + self
                .subsumed
                .iter()
                .filter(|page| Self::page_unread(page.delivered_at, &page.readers, live))
                .count()
    }

    /// Is this page still occupying the ring?
    ///
    /// The bound follows the SLOWEST eligible reader, which is the only safe
    /// direction for a shared ring: a page is out of the ring's way only once
    /// every receiver that could still be holding it has taken it out. Eligible
    /// means numbered BELOW the page's `delivered_at` - a `tokio::broadcast`
    /// receiver joins at the tail, so a later subscriber never held this page and
    /// must not be able to charge it (which is also why a new subscription can
    /// never re-charge an already-read page).
    ///
    /// With no eligible live receiver at all the question falls back to "has
    /// anyone read it": a page broadcast to nobody is still occupying a ring slot
    /// until some other path retires it, while a page whose only reader has since
    /// departed has left the ring for good and must free the producer rather than
    /// park it for the life of the attachment.
    fn page_unread(
        delivered_at: Option<crate::delivery::ReceiverSequence>,
        readers: &[crate::delivery::ReceiverSequence],
        live: &BTreeSet<crate::delivery::ReceiverSequence>,
    ) -> bool {
        // Not sent yet: it will occupy a slot, so it is charged already. Charging
        // it only at the send would let a partition register its whole history
        // between two capacity checks.
        let Some(sent_at) = delivered_at else {
            return true;
        };
        let mut eligible = live.range(..sent_at).peekable();
        if eligible.peek().is_none() {
            return readers.is_empty();
        }
        eligible.any(|seq| !readers.contains(seq))
    }

    /// Whether no live receiver can still acknowledge this publication.
    ///
    /// `min_live` is the lowest subscriber sequence still holding a receiver,
    /// `None` when the account has no real subscriber at all. An entry that has
    /// not been sent yet is never undeliverable - the send may still be about to
    /// reach a receiver that has only just subscribed.
    fn undeliverable(&self, min_live: Option<crate::delivery::ReceiverSequence>) -> bool {
        Self::sent_beyond_reach(self.delivered_at, min_live)
    }

    fn sent_beyond_reach(
        delivered_at: Option<crate::delivery::ReceiverSequence>,
        min_live: Option<crate::delivery::ReceiverSequence>,
    ) -> bool {
        match delivered_at {
            None => false,
            Some(sent_at) => min_live.is_none_or(|min| min >= sent_at),
        }
    }
}

/// Everything the ledger knows, under ONE lock.
///
/// One mutex rather than four, because the interesting operations are
/// transitions across several of these fields at once. `register` looks up a
/// superseded boundary, removes it, folds its claim into the survivor and
/// inserts the survivor; performing that under separate locks leaves a window
/// in which a second backfill partition of the same scope inserts its own entry
/// for the same key, and the one-entry-per-key bound - which is what makes a
/// single acknowledgement discharge the whole stream - silently stops holding.
#[derive(Debug)]
struct Ledger {
    claims: Claims,
    ring: RingCharge,
    fences: Fences,
    mint: PublicationMint,
    /// Highest backfill publication id minted per scope and lane generation.
    ///
    /// Survives the publication itself: the entry is removed on acknowledgement,
    /// retirement or invalidation, so "is anything of a newer attempt still
    /// outstanding" cannot be asked of `boundaries`. What a ceilinged discard
    /// needs to know is whether a NEWER attempt exists at all - an attempt whose
    /// rows a whole-scope `delete_backfill` would take with it - and that
    /// question is about what was minted, not about what is still in flight.
    last_backfill_mint: HashMap<(CursorScope, Option<crate::LaneGeneration>), PublicationNumber>,
    /// Rootless chain restarts a live drive made over its own chain, keyed by
    /// scope and successor chain id, naming the predecessor chain id and the
    /// change-lane generation both live in. See
    /// [`PendingCoverage::record_chain_successor`].
    chain_successors: HashMap<(CursorScope, u64), (u64, crate::LaneGeneration)>,
    /// The writer's lineage of every scope it has loaded or begun, mirrored
    /// here so a publication is admitted against it under this guard. See
    /// `crate::cursor::lineage`.
    lineages: HashMap<CursorScope, crate::cursor::lineage::LineageGate>,
    /// Live data no committing consumer may hold, and the gaps it left. Not a
    /// fence: no reset discharges it. See `cursor::delivery_gap`.
    delivery_gaps: super::delivery_gap::DeliveryGaps,
}

#[derive(Debug, Default)]
struct Claims {
    /// Publications that have not yet been resolved.
    pending: HashMap<AckToken, Publication>,
    /// Debt rescued from publications nobody can acknowledge, waiting for the
    /// next publication that someone can.
    carried: Option<CoverageClaim>,
    /// Highest persisted publication per stream and lane generation. Within
    /// that authority, publications are
    /// sequential and supersession folds older claims into newer ones, so a
    /// persisted id at or above `id` means everything `id` proved is durable.
    /// Full lane retirements drop its watermarks together with its claims.
    persisted: HashMap<(PublicationStream, Option<crate::LaneGeneration>), AckToken>,
    /// Highest publication per stream and lane generation folded into a successor.
    ///
    /// A superseded publication's claim moves to the survivor so coarse acking
    /// ("persist N batches, ack the last") cannot strand it. But the consumer
    /// may still acknowledge the superseded batch - it really received it, and
    /// producers routinely run ahead of consumers - and that acknowledgement
    /// must persist its checkpoint while ingesting nothing, because its
    /// coverage now rides the survivor.
    folded: HashMap<(PublicationStream, Option<crate::LaneGeneration>), AckToken>,
}

impl Claims {
    /// Move each publication's DEBT into the carry-forward slot and drop its
    /// claim. Caller holds the ledger lock and has already dealt with the
    /// boundary entries.
    ///
    /// See [`CoverageClaim::debt_only`] for why only the debt travels: what a
    /// batch nobody received proved CLEAN must not discharge anything.
    ///
    /// Every caller (a disturbance of an establishment window, a departure's
    /// `release_undelivered`) retires an id the
    /// consumer may still acknowledge: `claim_locked` answers a retired id
    /// from its receipt, so that acknowledgement can land and discharge the
    /// entry while this carried copy is later ingested by a same-scope
    /// publication or reset and reopens it (or refreshes its revision,
    /// invalidating an in-flight repair result). Deliberately not undone
    /// here: `carried` is one merged claim with no observation identity, so
    /// subtracting one retired id's share would drop other observations' debt.
    /// The cost is a redundant repair (or an entry held `OperatorBlocked`),
    /// never invented proof, which is the trade every carry path makes; closing
    /// it needs an observation identity carried through absorb, carry-forward
    /// and the token codec.
    fn carry_and_forget(&mut self, ids: impl IntoIterator<Item = AckToken>) {
        for id in ids {
            if let Some(publication) = self.pending.remove(&id) {
                let debt = publication.claim.debt_only();
                carry_forward(&mut self.carried, debt);
            }
        }
    }
}

#[derive(Debug, Default)]
struct RingCharge {
    /// Publications whose checkpoint the control path is still waiting on, in
    /// publication order. Also the backfill stream's capacity ledger - see
    /// [`BoundaryEntry`].
    boundaries: Vec<BoundaryEntry>,
    /// The numbered consumer receivers currently holding a subscription.
    ///
    /// The single membership set, updated under ChangeDelivery's ordering lock.
    /// Delivery queries this ledger rather than maintaining a second copy.
    /// Lock order is delivery -> coverage, never the reverse.
    live: BTreeSet<crate::delivery::ReceiverSequence>,
}

impl RingCharge {
    fn acknowledge(&mut self, id: &AckToken) {
        if let Some(index) = self.boundaries.iter().position(|entry| entry.id == *id) {
            self.boundaries.remove(index);
        } else if let Some(entry) = self
            .boundaries
            .iter_mut()
            .find(|entry| entry.subsumed.iter().any(|page| page.id == *id))
        {
            // The consumer acknowledged a batch a later publication has
            // since superseded. It really received that batch, so its
            // capacity is settled even though its record moved to the
            // survivor; the survivor's own boundary stays until it is
            // acknowledged too.
            entry.subsumed.retain(|page| page.id != *id);
        }
    }
}

#[derive(Debug)]
struct Fences {
    /// Per-scope acknowledgement fence installed by a durable scope reset.
    ///
    /// Holds the mint counter as of the moment the reset closed. Every
    /// publication id below it names a batch published against durable
    /// rows the reset has since deleted, so acknowledging one would re-create
    /// the very cursor the reset dropped to force re-establishment. Ids minted
    /// after the reset closed - i.e. by the re-establish that follows - are
    /// at or above the fence and unaffected, so no unfencing step exists to be
    /// forgotten. One entry per scope, so it stays bounded.
    fenced: HashMap<CursorScope, ScopeFence>,
    /// Account-wide acknowledgement fence, raised by an account reset.
    /// Exclusive bound over this ledger's ids, like `fenced`; once nonzero it
    /// also refuses every scoped id this ledger did not mint. Segments come
    /// from a process-global counter, so a foreign id from an earlier
    /// attachment in THIS process carries a lower segment and is already below
    /// the bound; the `minted_here` clause is for a foreign id with an equal
    /// or HIGHER segment - a receipt persisted by a previous process (segments
    /// restart at 0) - which the bound alone would admit. Any foreign id was minted by
    /// an attachment that ended before this reset, so none may land after it.
    /// Repair receipts carry no scope and stay acknowledgeable.
    fenced_account: ScopeFence,
    /// The same fence, narrowed to the BACKFILL stream.
    ///
    /// Raised by the discard that follows a walk which lost pages: that walk's
    /// pages must stop being acknowledgeable, or a late one rebuilds the resume
    /// position the discard removed - while the scope's LIVE publications are
    /// untouched by any of it and stay acknowledgeable. One entry per scope, so
    /// it stays bounded exactly as `fenced` does.
    fenced_backfill: HashMap<CursorScope, ScopeFence>,
    fenced_change: HashMap<CursorScope, ScopeFence>,
    /// Live proof for a durable undo record. A staging write registers the
    /// scope, and only its replacement's cutover can supply the fence.
    rebaseline_cutovers: HashMap<(uuid::Uuid, CursorScope), Option<ScopeFence>>,
    /// Reattach attempts whose cutover committed in this attachment, while
    /// the ledger still holds one of their undo records. Their staged
    /// demands belong to the installed view: sweepable, and never inherited
    /// as undo by a later attempt. A staged demand of an attempt not listed
    /// here is not swept at all (see `staged_demand_sweepable`).
    rebaseline_cut: HashSet<uuid::Uuid>,
    fenced_backfill_generations: HashMap<(CursorScope, crate::LaneGeneration), ScopeFence>,
    /// Inventory-fusion establishment windows: which change publications a
    /// delivery disturbance has voided. See `cursor::establishment`. Kept with
    /// the fences because it is one: a reset or lineage begin that raises a
    /// scope's fence clears the scope's state, and an account fence clears all.
    establishments: super::establishment::Establishments,
    /// Rebaseline observation gates (`ObservationGate`). A reset of the scope
    /// (or of the account) reopens its gate under a fresh epoch: the reset
    /// itself revokes every producer and voids the attempt.
    observations: HashMap<CursorScope, ObservationGate>,
    /// Rebaseline attempts that published a Begin and have not yet had their
    /// End decided (`RebaselineTerminal`). Untouched by resets.
    terminals: HashMap<CursorScope, RebaselineTerminal>,
    /// Scopes taken out of service (quarantined, or dropped by a reattach
    /// swap into a tail disable) whose change row is condemned but owes no
    /// purge mark: a disable deliberately leaves a surviving row resumable
    /// on rediscovery. While a scope is listed, no change row of it is
    /// announced to the pause snapshot by any door. Set in the cut, under
    /// the registry write lock and this guard; lifted only when an
    /// establishment installs the scope into the live registry again. Not
    /// touched by resets, scope or account: a reset that deletes the row
    /// does not put the folder back in service, and one that fails leaves
    /// the row condemned. See [`PendingCoverage::condemn_change_exposure`].
    change_embargoes: HashSet<CursorScope>,
}

impl Fences {
    /// A Begin always; an End only while its attempt's terminal is open and
    /// not completing.
    fn admits_rebaseline_unit(&self, scope: &CursorScope, unit: RebaselineUnit) -> bool {
        match unit {
            RebaselineUnit::Begin(_) => true,
            RebaselineUnit::End { attempt, .. } => self
                .terminals
                .get(scope)
                .is_some_and(|open| open.attempt == attempt && !open.completing),
        }
    }

    fn observation(&self, scope: &CursorScope) -> ObservationGate {
        self.observations.get(scope).copied().unwrap_or_default()
    }

    /// Whether a non-live observation stamped `expected` may publish into
    /// `scope`: the gate is open and no Begin, splice or abandonment moved
    /// its epoch since the stamp.
    fn admits_observation(&self, scope: &CursorScope, expected: ScopeFence) -> bool {
        let gate = self.observation(scope);
        gate.closed.is_none() && gate.epoch == expected.1
    }

    fn reset_observation(&mut self, scope: &CursorScope) {
        if let Some(gate) = self.observations.get_mut(scope) {
            gate.closed = None;
            gate.epoch += 1;
        }
    }

    fn scope_fence(&self, scope: &CursorScope) -> ScopeFence {
        self.fenced
            .get(scope)
            .copied()
            .unwrap_or_else(PendingCoverage::initial_fence)
            .max(self.fenced_account)
    }

    fn raise_scope(&mut self, scope: &CursorScope, watermark: ScopeFence) {
        let entry = self.fenced.entry(scope.clone()).or_insert(watermark);
        *entry = (*entry).max(watermark);
        self.establishments.clear(scope);
        self.reset_observation(scope);
    }

    fn raise_account(&mut self, watermark: ScopeFence) {
        self.fenced_account = watermark;
        self.establishments.clear_all();
        let scopes: Vec<CursorScope> = self.observations.keys().cloned().collect();
        for scope in &scopes {
            self.reset_observation(scope);
        }
    }

    fn excludes_backfill_generation(&self, scope: &CursorScope, id: &AckToken) -> bool {
        id.1.claim.lane_generation.is_some_and(|generation| {
            self.fenced_backfill_generations
                .get(&(scope.clone(), generation))
                .is_some_and(|fence| fence.excludes(id))
        })
    }

    fn raise_backfill(&mut self, scope: &CursorScope, watermark: ScopeFence) {
        let entry = self
            .fenced_backfill
            .entry(scope.clone())
            .or_insert(watermark);
        *entry = (*entry).max(watermark);
    }
}

impl Default for Fences {
    fn default() -> Self {
        Self {
            fenced: HashMap::new(),
            fenced_account: PendingCoverage::initial_fence(),
            fenced_backfill: HashMap::new(),
            fenced_change: HashMap::new(),
            rebaseline_cutovers: HashMap::new(),
            rebaseline_cut: HashSet::new(),
            fenced_backfill_generations: HashMap::new(),
            establishments: super::establishment::Establishments::default(),
            observations: HashMap::new(),
            terminals: HashMap::new(),
            change_embargoes: HashSet::new(),
        }
    }
}

impl Ledger {
    fn new(segment: u64) -> Self {
        Self {
            claims: Claims::default(),
            ring: RingCharge::default(),
            fences: Fences::default(),
            mint: PublicationMint {
                next: segment << PendingCoverage::SEGMENT_SHIFT,
            },
            last_backfill_mint: HashMap::new(),
            chain_successors: HashMap::new(),
            lineages: HashMap::new(),
            delivery_gaps: super::delivery_gap::DeliveryGaps::default(),
        }
    }

    /// Admit `claim` for `scope` against the mirrored lineage.
    fn admit_lineage(
        &self,
        scope: &CursorScope,
        claim: &LineageClaim,
    ) -> Result<Option<crate::cursor::LineageId>, ()> {
        use crate::cursor::lineage::LineageGate;
        let gate = self.lineages.get(scope);
        match claim {
            #[cfg(test)]
            LineageClaim::Unchecked => Ok(None),
            LineageClaim::Announcing(generation) => LineageGate::admit(gate, generation.as_ref()),
            LineageClaim::Current => match gate {
                None | Some(LineageGate::Absent) => Ok(None),
                Some(LineageGate::Present(lineage)) => Ok(Some(lineage.id)),
                Some(LineageGate::Unknown) => Err(()),
            },
        }
    }
}

/// Publication identities and reset fences consume the same sequence, always
/// under the primary ledger guard. Proof generations have a separate lifetime.
///
/// A number packs a segment in its high bits over a per-segment counter in its
/// low bits. When the counter is exhausted the mint does not carry into the
/// segment bits - that is where the NEXT ledger of the process mints, so the
/// spill would break the in-process order of fences and snapshots - but takes a
/// fresh segment from the process allocator. Allocation is monotonic, so the
/// fresh segment sits above this ledger's own and every earlier ledger's, and
/// the numbers this ledger mints stay strictly increasing. The old segment's
/// last id plus one remains a valid exclusive fence: it may sit below the
/// first id of the fresh segment, and that gap holds nothing.
#[derive(Debug)]
struct PublicationMint {
    next: u64,
}

impl PublicationMint {
    const COUNTER_MASK: u64 = (1 << PendingCoverage::SEGMENT_SHIFT) - 1;

    fn issue(&mut self) -> PublicationNumber {
        let number = PublicationNumber(self.next);
        self.next = if self.next & Self::COUNTER_MASK == Self::COUNTER_MASK {
            PendingCoverage::allocate_segment() << PendingCoverage::SEGMENT_SHIFT
        } else {
            self.next + 1
        };
        number
    }

    fn burn_fence(&mut self) -> ScopeFence {
        // Cannot overflow: `allocate_segment` reserves the final segment, so no
        // issued id is `u64::MAX`.
        ScopeFence(self.issue().0 + 1, 0)
    }
}

/// Hard ceiling on outstanding boundary registrations. Reachable only through a
/// `Checkpoint` variant this revision does not key; keyed streams are already
/// bounded by the account's scope count.
pub(crate) const PENDING_BOUNDARY_CAP: usize = 1024;

/// Per-account publication registry.
///
/// Delivery ordering and durable acknowledgement transitions are crate-private;
/// use `ChangeDelivery`, `PagePublisher` and `WriterHandle::ack` for those.
/// Inspection and standalone live-claim operations remain available.

#[derive(Debug)]
pub struct PendingCoverage {
    pub(crate) account: Option<bifrost_types::AccountId>,
    ledger: Mutex<Ledger>,
    delivery_owner: Mutex<Option<std::sync::Weak<crate::delivery::ChangeDelivery>>>,
    /// This instance's in-process identity, stamped into backfill discard
    /// requests. It is the segment its first ids carry; a mint that exhausts
    /// its counter moves on to a fresh segment, so ids are not compared
    /// against it. Prior attachments are recognised by `issuer`.
    segment: u64,
    /// This instance's random identity, stamped into every receipt it mints.
    /// Unlike `segment` it does not restart with the process. See
    /// [`PublicationReceipt::issuer`].
    issuer: u128,
    next_generation: AtomicU64,
    /// How many backfill data pages of this ledger reached numbered fan-out,
    /// account-wide. One counter, never reset: see
    /// [`PendingCoverage::rank_numbered_send`]. Atomic rather than under the
    /// ledger guard because the enqueue that advances it runs inside a fenced
    /// send that already holds that guard; every read and write happens under
    /// the delivery lock, which is what orders them.
    backfill_rank: AtomicU64,
    loss: LossLedger,
    /// Pulsed whenever backfill capacity is freed, so a producer parked on the
    /// bound wakes without polling. Every path that removes or lightens a
    /// boundary entry pulses it, which is one more thing that comes for free
    /// from capacity being a property of the record.
    capacity: tokio::sync::Notify,
    /// A wake for boundary waiters when a departure retires publications.
    departure_progress: tokio::sync::watch::Sender<()>,
    /// One establishment owner per scope, shared by every registry that
    /// publishes through this ledger (the live one and a reattach's staged
    /// one). See [`PendingCoverage::establishment_owner`].
    owners: Mutex<HashMap<CursorScope, std::sync::Arc<crate::cursor::lineage::EstablishmentOwner>>>,
    /// Bumped whenever a delivery disturbance voids an establishment window.
    /// A wake only: a live drive watching it re-asks
    /// [`PendingCoverage::establishment_disturbed`] for its own scope, which is
    /// the authority. See [`PendingCoverage::disturbances`].
    disturbances: tokio::sync::watch::Sender<u64>,
    /// Fired when a live delivery gap is raised, so the repair worker asks the
    /// writer to make it durable at once. A wake only; the gap set is the
    /// authority. See [`PendingCoverage::delivery_gap_raised`].
    gap_raised: tokio::sync::Notify,
    active_backfill: Mutex<Option<(CursorScope, tokio::time::Instant)>>,
}

/// A publication proven minted by one specific ledger
/// ([`PendingCoverage::own_publication`]): the only thing a bounded backfill
/// discard accepts as its ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OwnPublication {
    number: PublicationNumber,
    issuer: u128,
    generation: Option<crate::LaneGeneration>,
}

/// A recorded loss's standing request, as the request map holds it: the
/// attachment segment and scope fence it was recorded under, and the scope's
/// loss watermark it raised. The revision tells two losses under one fence
/// apart, so a copy of the first is refused once a second replaced it, or once
/// the first was settled and a later loss recorded an otherwise equal entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LossStamp {
    segment: u64,
    fence: ScopeFence,
    revision: UndeliveredMark,
}

/// A request to delete one scope's durable backfill rows, with the authority
/// the writer checks before it deletes anything: this attachment's segment and
/// the scope fence the decision was made under, which must still be current.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BackfillDiscard {
    pub(crate) scope: CursorScope,
    segment: u64,
    fence: ScopeFence,
    /// The request-map entry this delete answers for, if it answers for one.
    /// Current only while the map still holds exactly that entry: once a
    /// successful discard or a committed replay settled it, a reset took it,
    /// or a newer loss replaced it, the decision behind this delete has
    /// nothing left to answer for, and acting on it would delete progress made
    /// since under the same scope fence. `None` is a walk's own unbound
    /// decision, accepted on the fence alone (tests and helpers only; every
    /// orchestrator delete is bound).
    expects: Option<LossStamp>,
}

impl BackfillDiscard {
    /// A copy of a standing request, on that request's own authority.
    fn copy_of(scope: &CursorScope, stamp: LossStamp) -> Self {
        Self {
            scope: scope.clone(),
            segment: stamp.segment,
            fence: stamp.fence,
            expects: Some(stamp),
        }
    }
}

/// What a backfill walk may do about a scope's loss evidence, read by
/// [`PendingCoverage::backfill_loss_authority`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LossAuthority {
    /// No request stands for the scope at all. Every way one leaves the map
    /// leaves the stored rows trustworthy: a successful unbounded delete
    /// removed the rows past the hole, a committed replay compacted them, a
    /// row-preserving reset that took it owes a purge every lane read settles
    /// first, and the account clear takes it with its rows or owes the mark.
    /// The walk resumes from the stored lane and deletes nothing.
    Clear,
    /// A request stands. Delete through this bound request and walk from
    /// scratch.
    Condemned(BackfillDiscard),
    /// The walk's fence is no longer the scope's: a reset replaced the walk
    /// the decision was for. Replan under the current fence.
    Replaced,
}

/// The incarnation an inventory walk started under: its scope and the scope
/// fence it snapshotted before its first await.
///
/// Carried by the ledger-only writer requests a walk sends (`RecordBarrier`,
/// `CrossWaivedBarriers`), which ride no publication and so would otherwise
/// pass no fence at all. A barrier recorded by a walk that a scope or account
/// reset has since replaced is an incident about rows that no longer exist:
/// accepting it parks the replacement walk and asks an operator to rule on
/// it. An Outlook user who reset an account expects the reset to stick, so
/// the writer refuses such a request before it touches the ledger.
///
/// A backfill walk also carries its `backfill_floor`: the publication mint
/// position when its attempt began. A lost-page discard moves only the backfill
/// receipt fence, never the scope fence, so the scope fence alone accepted a
/// barrier from an attempt a discard had already replaced. That is reachable at
/// detach, which aborts the backfill worker without joining it and then drains
/// outstanding discards: a poll already past its last await can enqueue its
/// `RecordBarrier` behind the drained discard. The floor is compared by order,
/// not equality: an unbounded discard burns a fence above every id minted
/// before it, so it excludes every attempt that began before it, while a
/// ceilinged ack-path discard fences only one past an older walk's marker and
/// leaves a later attempt current. Fusion carries no floor: it publishes
/// nothing a backfill discard retires.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WalkStamp {
    pub(crate) scope: CursorScope,
    pub(crate) fence: ScopeFence,
    pub(crate) backfill_floor: Option<ScopeFence>,
    pub(crate) lane_generation: Option<crate::LaneGeneration>,
}

/// Loss recording takes the primary ledger lock before these locks, so reset
/// fences and loss attribution share one ordering. Delivery locks come first.
#[derive(Debug, Default)]
struct LossLedger {
    /// Scopes whose durable backfill rows a recorded loss has asked to drop.
    /// See [`PendingCoverage::note_undelivered_publication`].
    discard_requests: Mutex<HashMap<CursorScope, LossStamp>>,
    /// Published backfill pages that reached nobody who could acknowledge them,
    /// ever, PER SCOPE. See [`PendingCoverage::note_undelivered_publication`].
    ///
    /// Keyed by scope rather than counted per account because the reading is
    /// consumed as a walk-wide verdict: an account-wide counter lets a page of
    /// scope X that reached nobody make scope Y's in-flight walk look holed and
    /// cost it a re-walk it did not earn. One entry per scope, so it stays
    /// bounded exactly as `fenced` does. Its own mutex rather than a field of
    /// the ledger so readers of the watermark need no primary ledger lock.
    /// Writers hold the primary ledger lock through recording and retirement.
    undelivered: Mutex<HashMap<CursorScope, UndeliveredMark>>,
    /// Set by `detach` the moment teardown begins, and never cleared: the
    /// ledger dies with the attachment. Read by the departure sweep
    /// ([`PendingCoverage::receiver_departed`]), which is inert once this is
    /// set - see the ruling recorded there.
    tearing_down: AtomicBool,
    /// The pause snapshot of the control this ledger serves, bound by the
    /// account writer (see [`PendingCoverage::bind_backfill_snapshot`]).
    snapshot: BackfillSnapshotHook,
}

/// What a backfill announcement can show about the row it announces, for
/// [`PendingCoverage::admit_backfill_announce`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum BackfillAnnounce<'a> {
    /// A row this writer just committed: by the publication it acknowledged,
    /// refused if a scope fence raised since excludes it; `None` for a row
    /// the writer wrote with no publication of this ledger (a fusion marker,
    /// an adopted saved receipt).
    Earned(Option<&'a AckToken>),
    /// The value form, which holds no publication and cannot tell an old
    /// walk's surviving row from a replacement's: any request refuses, since
    /// a fence raise alone (a lineage begin the store refused) stales a
    /// request without deleting the rows it condemned.
    Unproven,
}

pub(crate) type BackfillSnapshotForget = Box<dyn Fn(&CursorScope) + Send + Sync>;

/// Drops a scope's backfill lanes from the bound control's pause snapshot.
#[derive(Default)]
struct BackfillSnapshotHook(std::sync::OnceLock<BackfillSnapshotForget>);

impl std::fmt::Debug for BackfillSnapshotHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("BackfillSnapshotHook")
            .field(&self.0.get().is_some())
            .finish()
    }
}

impl LossLedger {
    /// Record a loss and the discard request it makes, under the primary
    /// ledger guard the caller holds.
    ///
    /// The request condemns the scope's durable backfill rows to a later
    /// delete, so they leave the pause snapshot first: `pause` promises a
    /// subset of the rows the store still holds, and a row the engine has
    /// already decided to delete is progress the consumer would be handed just
    /// before it goes. Forgotten (and the forgotten set published) BEFORE the
    /// request is inserted, and both under the guard, which every backfill
    /// announcement also holds through its check of the request map
    /// ([`PendingCoverage::admit_backfill_announce`]): any announcement either
    /// lands before this and is forgotten here, or sees the request and is
    /// refused.
    fn record(&self, scope: &CursorScope, count: usize, segment: u64, fence: ScopeFence) {
        if let Some(forget) = self.snapshot.0.get() {
            forget(scope);
        }
        let revision = {
            let mut undelivered = self
                .undelivered
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mark = undelivered
                .entry(scope.clone())
                .or_insert_with(PendingCoverage::initial_undelivered_mark);
            mark.record_loss(count);
            *mark
        };
        self.discard_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                scope.clone(),
                LossStamp {
                    segment,
                    fence,
                    revision,
                },
            );
    }
}

static NEXT_LEDGER_ID: AtomicU64 = AtomicU64::new(0);

const BACKFILL_SIGHTING_IDLE: std::time::Duration = std::time::Duration::from_secs(30);

/// The orchestrator runs one scope walk at a time. Release its own
/// sighting demand when the walk finishes, parks, or is cancelled.
pub(crate) struct ActiveBackfill<'a>(&'a PendingCoverage);

impl Drop for ActiveBackfill<'_> {
    fn drop(&mut self) {
        *self.0.active_backfill.lock().expect("poisoned") = None;
        self.0.gap_raised.notify_one();
    }
}

impl PendingCoverage {
    /// How far a ledger's instance segment is shifted inside a publication id.
    /// The low bits are the per-instance counter; the high bits identify the
    /// `PendingCoverage` that minted it.
    const SEGMENT_SHIFT: u32 = 32;

    /// The one allocator of segments, for a new ledger and for a mint whose
    /// counter ran out alike. Refuses rather than wraps, and reserves the final
    /// segment so no publication id can be `u64::MAX`, which no exclusive fence
    /// could exclude.
    fn allocate_segment() -> u64 {
        let segment = NEXT_LEDGER_ID.fetch_add(1, Ordering::Relaxed);
        assert!(
            segment < u64::from(u32::MAX),
            "publication segments exhausted"
        );
        segment
    }
}

impl Default for PendingCoverage {
    fn default() -> Self {
        let segment = Self::allocate_segment();
        Self {
            account: None,
            ledger: Mutex::new(Ledger::new(segment)),
            delivery_owner: Mutex::new(None),
            segment,
            issuer: uuid::Uuid::new_v4().as_u128(),
            // Standalone registries start at zero. The account writer restores
            // durable proof order before installing any producers.
            next_generation: AtomicU64::new(0),
            backfill_rank: AtomicU64::new(0),
            loss: LossLedger::default(),
            capacity: tokio::sync::Notify::new(),
            departure_progress: tokio::sync::watch::Sender::new(()),
            owners: Mutex::new(HashMap::new()),
            disturbances: tokio::sync::watch::Sender::new(0),
            gap_raised: tokio::sync::Notify::new(),
            active_backfill: Mutex::new(None),
        }
    }
}

/// How a claim lookup treats a publication a delivery disturbance voided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VoidCheck {
    /// Not asked (the kind-agnostic and repair lookups).
    Ignore,
    /// A void publication is refused.
    Refuse,
    /// The acknowledgement was submitted before the publication went void.
    Admitted,
}

/// What the writer should do with an acknowledgement.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ClaimLookup {
    /// First acknowledgement: ingest these reports, then persist.
    Apply(CoverageClaim),
    /// Codec-restored reports, normalized to the durable evidence the writer ingests.
    Replay(Vec<super::DebtLedger>),
    /// A publication superseded by a still-outstanding successor on its
    /// stream: persist the checkpoint and admit only the debt of the prefix it
    /// certifies ([`super::DebtLedger::admit_folded_debt`]), never its proof,
    /// which the successor carries.
    Folded(Vec<super::DebtLedger>),
    /// Already persisted. Report success, change nothing.
    AlreadyPersisted,
    /// No such publication. NEVER treat this as complete coverage - an unknown
    /// acknowledgement is a bug or a stale caller, and inventing a completeness
    /// claim for it is exactly the lying record this whole mechanism exists to
    /// prevent.
    Unknown,
}

impl PendingCoverage {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn active_backfill(&self, scope: &CursorScope) -> ActiveBackfill<'_> {
        self.note_backfill_sighting(scope);
        ActiveBackfill(self)
    }

    pub(crate) fn note_backfill_sighting(&self, scope: &CursorScope) {
        let mut active = self.active_backfill.lock().expect("poisoned");
        *active = Some((scope.clone(), tokio::time::Instant::now()));
    }

    pub(crate) fn backfill_has_recent_progress(&self, scope: &CursorScope) -> bool {
        self.active_backfill
            .lock()
            .expect("poisoned")
            .as_ref()
            .is_some_and(|(walking, last)| {
                walking == scope && last.elapsed() < BACKFILL_SIGHTING_IDLE
            })
    }

    // Membership numbers are local to one delivery gate. Keep its weak identity
    // even after departure so a second gate cannot reuse numbers in this ledger.
    // This lock never reaches back into delivery; lock order stays delivery first.
    #[must_use]
    /// The delivery gate this ledger is bound to, while it is alive. The
    /// writer reaches the gate's topology issuance through it.
    pub(crate) fn bound_delivery(&self) -> Option<std::sync::Arc<crate::delivery::ChangeDelivery>> {
        self.delivery_owner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
    }

    pub(crate) fn bind_delivery(
        &self,
        delivery: &std::sync::Arc<crate::delivery::ChangeDelivery>,
    ) -> bool {
        let mut owner = self
            .delivery_owner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let candidate = std::sync::Arc::downgrade(delivery);
        if let Some(bound) = owner.as_ref() {
            // Refuse even if the original gate has departed: its receiver
            // numbers and outstanding publications still belong to this ledger.
            // Rebinding could let another gate's reads or departures settle them.
            // Users expect a refused stream rather than misrouted acknowledgements.
            bound.ptr_eq(&candidate)
        } else {
            *owner = Some(candidate);
            true
        }
    }

    /// Issue a generation for one enumeration walk.
    ///
    /// Orders proof events. Two walks can produce identical cursor bytes while
    /// proving different coverage, so the ledger needs something other than the
    /// checkpoint to tell "newer" from "older" - but note that generation alone
    /// never PROVES coverage: a newer partial walk is still partial, which is
    /// why discharge requires a covering domain as well.
    pub fn next_generation(&self) -> WalkGeneration {
        let generation = self
            .next_generation
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(1)
            })
            .expect("coverage proof generation exhausted");
        WalkGeneration(generation)
    }

    /// Restore proof order before any producer can observe this coverage owner.
    /// The account lifecycle guard excludes an old writer during this load.
    /// A mail user expects the first covering walk after restart to settle old
    /// debt, regardless of how many walks the previous attachment performed.
    ///
    /// Seeded from durable rows only, so a receipt the previous attachment
    /// minted can carry a generation at or above one this allocator issues.
    /// That needs no durable high-water mark, because no such receipt's PROOF
    /// reaches a persisted ledger: every receipt minted before this owner
    /// existed fails `minted_here` (the issuer is random per owner), a foreign
    /// backfill receipt is withheld before its claim is looked up, and a
    /// foreign change receipt contributes only debt - its proof is staged on
    /// the candidate the writer's foreign withhold drops. Imported debt above
    /// this allocator raises it through `raise_generation_floor`. A path that
    /// ever let a foreign receipt's proof persist would reopen this, and
    /// would need every generation a receipt carries covered by a durable
    /// mark before the receipt escapes.
    pub(crate) fn from_durable_ledger(ledger: &super::DebtLedger) -> Self {
        let coverage = Self::new();
        coverage.next_generation.store(
            ledger
                .latest_generation()
                .0
                .checked_add(1)
                .expect("coverage proof generation exhausted"),
            Ordering::Relaxed,
        );
        coverage
    }

    /// Keep the next walk's generation above `floor`. A prior attachment's
    /// receipt can import debt stamped with a generation this attachment's
    /// allocator, seeded from the durable ledger at attach, never reached; a
    /// walk numbered below it could never discharge that debt, so the scope
    /// would stay owed until a restart reseeded the allocator.
    ///
    /// No range guard here, deliberately: `floor` is always a ledger's latest
    /// generation (or a repair binding the engine minted), and what reaches a
    /// ledger is bounded before it merges. A codec-restored receipt report is
    /// refused at decode past the ledger codec's generation ceiling (a token's
    /// own header generation stamps nothing), and an unencoded receipt
    /// (`Apply`, or `receipt_debt` on the folded and fenced paths) carries
    /// stamps a real allocator issued. A report exactly at the ceiling is
    /// accepted and can push one walk past it; that costs the next load one
    /// discard, the trade the ceiling documents, never this `expect`.
    /// Saturating instead would only move the panic to `next_generation`.
    pub(crate) fn raise_generation_floor(&self, floor: WalkGeneration) {
        let next = floor
            .0
            .checked_add(1)
            .expect("coverage proof generation exhausted");
        self.next_generation.fetch_max(next, Ordering::Relaxed);
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, Ledger> {
        self.ledger
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Mint and register under ONE ledger guard. Minting under one guard and
    /// registering under another lets an id minted before invalidation escape
    /// both retirement passes, stranding the debt in a fenced registration.
    fn mint(&self, held: &mut Ledger, receipt: PublicationReceipt) -> AckToken {
        AckToken(held.mint.issue(), std::sync::Arc::new(receipt))
    }

    /// Issue an identity for a REPAIR publication that carries no coverage
    /// claim.
    ///
    /// A repair proves things about specific obligations, not about a region of
    /// an enumeration, so it must not touch the coverage lattice - hence the
    /// explicit empty claim rather than an absent entry, which is a different
    /// fact ("the report went missing").
    pub(crate) fn publish_without_report(
        &self,
        generation: crate::cursor::WalkGeneration,
    ) -> AckToken {
        self.publish(CoverageClaim {
            lane_generation: None,
            reports: Default::default(),
            generation,
        })
    }

    /// Register a REPAIR-stream claim and issue its publication identity.
    ///
    /// Repair publications carry no checkpoint, gate no boundary waiter, and
    /// are acknowledged through `SyncEngine::ack`. Checkpoint
    /// publications go through [`PendingCoverage::register`] instead, which is
    /// what keeps the two halves of a checkpoint publication - the claim and
    /// the boundary registration - from ever existing separately.
    pub(crate) fn publish(&self, claim: CoverageClaim) -> AckToken {
        self.publish_settling(claim, None)
    }

    /// [`Self::publish`] for a complete rebaseline End, whose receipt names
    /// the demand and attempt its acknowledgement may settle.
    pub(crate) fn publish_settling(
        &self,
        claim: CoverageClaim,
        settlement: Option<EndSettlement>,
    ) -> AckToken {
        let receipt = PublicationReceipt {
            account: self.account.clone(),
            replay: None,
            checkpoint: None,
            claim: claim.clone(),
            walk_watermark: None,
            lineage: None,
            issuer: Some(self.issuer),
            chain: None,
            settlement,
            page_rank: None,
        };
        let mut ledger = self.guard();
        let id = self.mint(&mut ledger, receipt);
        ledger.claims.pending.insert(
            id.clone(),
            Publication {
                stream: PublicationStream::Repair,
                claim,
            },
        );
        id
    }

    /// Register one checkpoint, its coverage claim and its boundary
    /// registration as a SINGLE publication.
    ///
    /// The whole transition - carry-forward, supersession lookup, removal,
    /// folding, insertion of the survivor and its boundary - happens under one
    /// lock. Two backfill partitions of one scope are in flight together by
    /// design, and any gap here lets both leave a live entry for the same stream,
    /// after which one acknowledgement discharges only one of them.
    #[cfg(test)]
    pub(crate) fn register(&self, checkpoint: Checkpoint, claim: CoverageClaim) -> AckToken {
        self.register_in(
            checkpoint,
            claim,
            None,
            None,
            &LineageClaim::Unchecked,
            false,
            None,
        )
        .expect("unconditional registration")
    }

    /// Register a backfill COMPLETION marker, stamping the walk's undelivered
    /// watermark into its receipt so the ack writer can ask again, at
    /// acknowledgement time, whether that walk is still whole.
    #[cfg(test)]
    pub(crate) fn register_walk_marker(
        &self,
        checkpoint: Checkpoint,
        claim: CoverageClaim,
        walk_watermark: crate::cursor::UndeliveredMark,
    ) -> AckToken {
        self.register_in(
            checkpoint,
            claim,
            Some(walk_watermark),
            None,
            &LineageClaim::Unchecked,
            false,
            None,
        )
        .expect("unconditional registration")
    }

    #[allow(clippy::too_many_arguments)]
    fn register_in(
        &self,
        checkpoint: Checkpoint,
        claim: CoverageClaim,
        walk_watermark: Option<crate::cursor::UndeliveredMark>,
        expected_fence: Option<crate::cursor::ScopeFence>,
        lineage: &LineageClaim,
        terminal: bool,
        chain: Option<crate::cursor::ChainPosition>,
    ) -> Result<AckToken, CoverageClaim> {
        let stream = PublicationStream::of(&checkpoint);
        self.register_stream_in(
            checkpoint,
            claim,
            walk_watermark,
            expected_fence,
            stream,
            lineage,
            terminal,
            chain,
            None,
        )
    }

    /// Register a rebaseline End's splice: a change-lane publication of the
    /// rebased cursor at `chain`, whose receipt also names the demand and
    /// attempt its acknowledgement settles (ruling 13 of the consumer
    /// rebaseline design). Admitted like a live publication.
    pub(crate) fn register_end_splice(
        &self,
        checkpoint: Checkpoint,
        claim: CoverageClaim,
        expected_fence: crate::cursor::ScopeFence,
        lineage: &LineageClaim,
        chain: crate::cursor::ChainPosition,
        settlement: EndSettlement,
    ) -> Result<AckToken, CoverageClaim> {
        let stream = PublicationStream::of(&checkpoint);
        self.register_stream_in(
            checkpoint,
            claim,
            None,
            Some(expected_fence),
            stream,
            lineage,
            false,
            Some(chain),
            Some(settlement),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn register_stream_in(
        &self,
        checkpoint: Checkpoint,
        claim: CoverageClaim,
        walk_watermark: Option<crate::cursor::UndeliveredMark>,
        expected_fence: Option<crate::cursor::ScopeFence>,
        stream: PublicationStream,
        lineage: &LineageClaim,
        terminal: bool,
        chain: Option<crate::cursor::ChainPosition>,
        settlement: Option<EndSettlement>,
    ) -> Result<AckToken, CoverageClaim> {
        let mut ledger = self.guard();
        // The fence comparison is the first step under the SAME guard as the
        // mint and the registration, so no reset can close between a producer
        // passing it and its publication becoming visible to the invalidation.
        if let Some(expected) = expected_fence {
            // An unknown checkpoint cannot prove which scope's fence guards it.
            // Refuse before minting, returning its debt to the producer.
            let Some(scope) = stream.scope() else {
                return Err(claim);
            };
            if ledger.fences.scope_fence(scope) != expected {
                return Err(claim);
            }
            // A backfill page is a non-live observation: refused while a
            // rebaseline attempt holds the scope, or when one began or ended
            // since the walk read its fence.
            if matches!(stream, PublicationStream::Backfill(..))
                && !ledger.fences.admits_observation(scope, expected)
            {
                return Err(claim);
            }
        }
        // The lineage check shares the guard too, so a lineage begin (which
        // marks the scope unknown under this guard) cannot interleave with an
        // admission. A refusal mints nothing.
        let admitted = match (lineage, stream.scope()) {
            #[cfg(test)]
            (LineageClaim::Unchecked, _) => None,
            (_, None) => return Err(claim),
            (claim_kind, Some(scope)) => match ledger.admit_lineage(scope, claim_kind) {
                Ok(admitted) => admitted,
                Err(()) => return Err(claim),
            },
        };
        // A change publication of a scope whose establishment window a delivery
        // disturbance voided depends on a prefix some acknowledger may never
        // have persisted. Refused before the mint, so it cannot fold anything:
        // the fusion walk answers `Undelivered` and a live drive restarts the
        // scope, which is the fresh walk the lost prefix needs.
        if let PublicationStream::Change(scope) = &stream
            && ledger.fences.establishments.disturbed(scope)
        {
            return Err(claim);
        }
        let receipt = PublicationReceipt {
            account: self.account.clone(),
            replay: None,
            checkpoint: Some(checkpoint.clone()),
            claim: claim.clone(),
            walk_watermark,
            lineage: admitted,
            issuer: Some(self.issuer),
            chain: chain.filter(|_| matches!(stream, PublicationStream::Change(_))),
            settlement: settlement.filter(|_| matches!(stream, PublicationStream::Change(_))),
            page_rank: None,
        };
        let mut id = self.mint(&mut ledger, receipt);
        let mut claim = claim;
        if let PublicationStream::Change(scope) = &stream {
            // A reset must never let an old Done arm the replacement window.
            // Mark this publication while the registration fence still holds.
            if terminal {
                ledger.fences.establishments.arm_terminal(scope);
            }
            ledger.fences.establishments.registered(scope, id.0);
        }
        if let PublicationStream::Backfill(scope, _) = &stream {
            let mint = ledger
                .last_backfill_mint
                .entry((scope.clone(), claim.lane_generation))
                .or_insert(id.0);
            if *mint < id.0 {
                *mint = id.0;
            }
        }

        // Absorb only THIS SCOPE'S share of the carry-forward slot.
        //
        // Rescued debt has a scope - the domain of the report it came from - and
        // a publication on some other scope taking it hides it from the only
        // durable transition that will ever look for it. Sweep scope A's debt,
        // publish on scope B, reset A: A's obligation is sitting inside B's claim
        // and both of the reset's passes walk straight past it. A publication
        // absorbs what it can actually make durable and leaves the rest carried.
        if let Some(carried) = ledger.claims.carried.take() {
            let (mine, theirs) = carried
                .reports
                .partition(|report| stream.scope() == Some(&report.domain.scope));
            if !mine.is_empty() {
                claim.absorb(CoverageClaim {
                    lane_generation: None,
                    reports: mine,
                    generation: carried.generation,
                });
            }
            if !theirs.is_empty() {
                ledger.claims.carried = Some(CoverageClaim {
                    lane_generation: None,
                    reports: theirs,
                    generation: carried.generation,
                });
            }
        }

        // Inherit the superseded entry's capacity charge - ON THE BACKFILL LANE
        // ONLY. Supersession removes the older record deliberately, so under a
        // bare "capacity is the live record" rule the bound would stop binding at
        // all: one partition could publish unboundedly many pages while never
        // holding more than one live entry. The survivor carries what it
        // displaced instead.
        //
        // The stream restriction is not tidiness. `PublicationStream::Change` also supersedes,
        // and live changes never consult the capacity gate, so inheriting there
        // would make a subscriber that drains without acknowledging grow one
        // entry's `subsumed` without bound - each retained id holding its
        // `PublicationReceipt`, which carries a whole coverage claim. Only
        // backfill has a bound to keep honest, so only backfill keeps the
        // history.
        let mut subsumed = Vec::new();
        let charged = matches!(stream, PublicationStream::Backfill(..));
        if stream.supersedes()
            && let Some(index) = ledger.ring.boundaries.iter().position(|entry| {
                entry.stream == stream && entry.id.1.claim.lane_generation == claim.lane_generation
            })
        {
            let previous = ledger.ring.boundaries.remove(index);
            let superseded = previous.id.clone();
            if charged {
                subsumed = previous.subsumed;
                // Its own stamp and its own receipt travel with it. The
                // survivor's say nothing about who could read, or did read, the
                // page it displaced.
                subsumed.push(SubsumedPage {
                    id: superseded.clone(),
                    delivered_at: previous.delivered_at,
                    readers: previous.readers,
                });
            }
            // Only mark it folded if there was something to fold. A publication
            // whose claim an acknowledgement already consumed is answered by
            // the persisted watermark, or by nothing - it must not be handed a
            // second, empty acknowledgement on the strength of this fold.
            if let Some(old) = ledger.claims.pending.remove(&superseded) {
                // On the backfill lane the absorbed proof is judged, at
                // acknowledgement, against THIS receipt's walk watermark. A
                // predecessor minted under a different reading belongs to a
                // walk with a different loss history, so keeping its proof
                // would let a later walk vouch for pages an earlier one lost.
                // Its debt is kept; its proof costs only a re-walk.
                if charged && superseded.1.walk_watermark != walk_watermark {
                    claim.absorb(old.claim.debt_only());
                } else {
                    claim.absorb(old.claim);
                }
                let mark = ledger
                    .claims
                    .folded
                    .entry((stream.clone(), claim.lane_generation))
                    .or_insert(superseded.clone());
                if *mark < superseded {
                    *mark = superseded;
                }
            }
        }

        // Backstop for more outstanding lanes than the cap: an unkeyed
        // `Checkpoint` variant, which never supersedes, or enough distinct
        // scopes and partitions publishing unacknowledged at once. The debt
        // still carries forward; only the boundary registration goes.
        let mut freed_capacity = false;
        if ledger.ring.boundaries.len() >= PENDING_BOUNDARY_CAP {
            let evicted = ledger.ring.boundaries.remove(0);
            // Evicting a charged entry FREES backfill capacity, and anything
            // parked on the bound has to be told. Every other path that lightens
            // the ledger pulses the notify; this one is a rarely-walked arm,
            // exactly where a missing wake sits undiscovered.
            freed_capacity = matches!(evicted.stream, PublicationStream::Backfill(..));
            // An evicted backfill page, and every page it subsumed, leaves the
            // ledger before anyone can say whether a consumer persisted it:
            // the departure sweep that would have counted it as lost can no
            // longer see it. Count it lost now, so its walk's later pages are
            // not acknowledged as a whole walk (row and proof) over it. The
            // fence check mirrors `note_undelivered_publication`: a page a
            // reset already revoked is not the current walk's loss.
            if let PublicationStream::Backfill(scope, _) = &evicted.stream {
                let fence = ledger.fences.scope_fence(scope);
                if !fence.excludes(&evicted.id) {
                    self.loss
                        .record(scope, 1 + evicted.subsumed.len(), self.segment, fence);
                }
            }
            tracing::warn!(
                target: "bifrost.sync.control",
                cap = PENDING_BOUNDARY_CAP,
                dropped = ?evicted.checkpoint,
                "boundary registrations at capacity; dropping the oldest outstanding broadcast"
            );
            for dropped in
                std::iter::once(evicted.id).chain(evicted.subsumed.into_iter().map(|page| page.id))
            {
                if let Some(old) = ledger.claims.pending.remove(&dropped) {
                    carry_forward(&mut ledger.claims.carried, old.claim.debt_only());
                }
            }
        }

        // The restart receipt must include carried and superseded evidence,
        // exactly like the live claim. Freeze it only after folding, before
        // any consumer can receive this publication.
        std::sync::Arc::make_mut(&mut id.1).claim = claim.clone();
        ledger.claims.pending.insert(
            id.clone(),
            Publication {
                stream: stream.clone(),
                claim,
            },
        );
        ledger.ring.boundaries.push(BoundaryEntry {
            id: id.clone(),
            stream,
            checkpoint,
            subsumed,
            delivered_at: None,
            readers: Vec::new(),
        });
        drop(ledger);
        if freed_capacity {
            self.wake_capacity();
        }
        Ok(id)
    }

    /// Mint and register only if `scope_fence(scope) == expected_fence`,
    /// compared under the same lock. A refusal registers nothing, mints
    /// nothing, and hands the claim back so its debt can be preserved.
    ///
    /// The scope comes from the checkpoint's stream; every caller passes a change
    /// or backfill checkpoint, and a scope-less stream is refused like a stale
    /// fence: nothing registers and the claim comes back.
    ///
    /// Deliberately excludes `fenced_backfill`: that is a receipt bound, not a
    /// producer generation. An unbounded discard runs after the orchestrator
    /// stops the failed walk (or during teardown), awaits both retirement passes
    /// around the row delete, then permits a retry to mint. A bounded discard
    /// comes from a completion marker, the last publication of its walk, and
    /// must leave an already running retry alone. Comparing either receipt bound
    /// to the retry's scope-fence snapshot would refuse valid replacement pages
    /// forever. Late receipts are checked against that bound by `claim_in`;
    /// scope and account resets still revoke producers through this comparison.
    /// Users get missing inventory replayed without interrupting live changes.
    pub(crate) fn register_if_fence(
        &self,
        checkpoint: Checkpoint,
        claim: CoverageClaim,
        expected_fence: crate::cursor::ScopeFence,
        walk_watermark: Option<crate::cursor::UndeliveredMark>,
        lineage: &LineageClaim,
        terminal: bool,
    ) -> Result<AckToken, CoverageClaim> {
        self.register_if_fence_at(
            checkpoint,
            claim,
            expected_fence,
            walk_watermark,
            lineage,
            terminal,
            None,
        )
    }

    /// [`Self::register_if_fence`] for a change publication whose position has
    /// a place in its row ancestry (`cursor::chain`), carried on its receipt.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn register_if_fence_at(
        &self,
        checkpoint: Checkpoint,
        claim: CoverageClaim,
        expected_fence: crate::cursor::ScopeFence,
        walk_watermark: Option<crate::cursor::UndeliveredMark>,
        lineage: &LineageClaim,
        terminal: bool,
        chain: Option<crate::cursor::ChainPosition>,
    ) -> Result<AckToken, CoverageClaim> {
        self.register_in(
            checkpoint,
            claim,
            walk_watermark,
            Some(expected_fence),
            lineage,
            terminal,
            chain,
        )
    }

    /// The exclusive establishment owner of `scope`.
    ///
    /// Every establishment of a scope - scoped restart, establish-if-absent,
    /// a reattach's staged walk and the deferred-attach worker - holds it from
    /// before its provider stream opens through its cursor install, so two
    /// walks of one scope never publish concurrently and the lineage a walk
    /// begins is never interleaved with another walk's. Without it, a walk
    /// numbered first could select after a later one and announce an older
    /// generation over a newer one.
    ///
    /// Lock order: the owner before scheduler admission, everywhere. A holder
    /// may take admission; nothing holding admission waits for an owner, and
    /// an owner is released before any wait on the reopen lock or the
    /// supervisor queue. Recovery paths, which wait for it under the reopen
    /// lock, preempt the deferred-attach worker rather than wait out its walk
    /// (see `EstablishmentOwner`).
    pub(crate) fn establishment_owner(
        &self,
        scope: &CursorScope,
    ) -> std::sync::Arc<crate::cursor::lineage::EstablishmentOwner> {
        std::sync::Arc::clone(
            self.owners
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(scope.clone())
                .or_default(),
        )
    }

    /// The scope's mirrored lineage, if the writer has loaded or begun one.
    pub(crate) fn lineage(
        &self,
        scope: &CursorScope,
    ) -> Option<crate::cursor::lineage::LineageGate> {
        self.guard().lineages.get(scope).cloned()
    }

    /// Mirror the writer's lineage of `scope`. Writer only.
    pub(crate) fn set_lineage(
        &self,
        scope: &CursorScope,
        gate: crate::cursor::lineage::LineageGate,
    ) {
        self.guard().lineages.insert(scope.clone(), gate);
    }

    /// An account clear deleted every durable lineage: nothing mirrored is
    /// true any more. Every entry goes, which admits only publications that
    /// announce nothing until the writer reads a scope again - an announcing
    /// producer needs a present lineage, so it waits for that read, while a
    /// scope of a provider without identity generations keeps publishing.
    /// Marking the entries unknown instead stalled those scopes for good: no
    /// path of theirs ever reads a lineage. Writer only.
    pub(crate) fn forget_lineages(&self) {
        self.guard().lineages.clear();
    }

    /// Open a lineage begin for `scope`, in ONE critical section: refuse
    /// unless the scope fence is still `expected` (the owner's walk fence), mark
    /// the lineage unknown so nothing announcing can register or send, retire
    /// every publication of the scope and raise its fence exactly as a scope
    /// reset does. Returns the debt the retired publications carried, which
    /// the begin's store write must persist, and the fence this transition
    /// minted, which the owner adopts.
    ///
    /// The fence check and the raise share the guard: a deletion raising the
    /// fence directly cannot land between them and let a stale owner burn a
    /// newer fence and adopt it.
    pub(crate) fn open_lineage_begin(
        &self,
        scope: &CursorScope,
        expected: ScopeFence,
    ) -> Option<(CoverageClaim, ScopeFence)> {
        let mut ledger = self.guard();
        if ledger.fences.scope_fence(scope) != expected {
            return None;
        }
        ledger
            .lineages
            .insert(scope.clone(), crate::cursor::lineage::LineageGate::Unknown);
        let debt = self.invalidate_held(&mut ledger, scope, None, None, false);
        let minted = ledger.fences.scope_fence(scope);
        drop(ledger);
        self.wake_capacity();
        Some((debt, minted))
    }

    /// A committed lineage begin retired every lane of `scope` in the store,
    /// the backfill rows a loss recorded before the begin condemned with them.
    /// Settle that request, so it is not left standing stale to condemn, and
    /// delete, the progress the new lineage earns. A request recorded under
    /// `minted` or a later fence belongs to a walk after the begin and stays.
    /// Writer only, after the begin's store write committed.
    pub(crate) fn settle_backfill_discard_by_lineage(
        &self,
        scope: &CursorScope,
        minted: ScopeFence,
    ) {
        let ledger = self.guard();
        let mut requests = self
            .loss
            .discard_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if requests
            .get(scope)
            .is_some_and(|stamp| stamp.fence < minted)
        {
            requests.remove(scope);
        }
        drop(requests);
        drop(ledger);
    }

    /// Close a lineage begin opened at `minted`: mirror what the store now
    /// holds, and answer whether the owner may still publish under `minted`.
    /// `false` when anything moved the fence during the store write; the gate
    /// is set either way, because it describes the store, not the owner.
    pub(crate) fn close_lineage_begin(
        &self,
        scope: &CursorScope,
        gate: crate::cursor::lineage::LineageGate,
        minted: ScopeFence,
    ) -> bool {
        let mut ledger = self.guard();
        ledger.lineages.insert(scope.clone(), gate);
        ledger.fences.scope_fence(scope) == minted
    }

    /// Empty-claim proof order before a walk has supplied evidence.
    #[must_use]
    pub const fn initial_generation() -> WalkGeneration {
        WalkGeneration(0)
    }

    /// Attach-time fence before any reset has revoked a producer.
    #[must_use]
    pub const fn initial_fence() -> ScopeFence {
        ScopeFence(0, 0)
    }

    /// Baseline before any page has been lost.
    #[must_use]
    pub const fn initial_undelivered_mark() -> UndeliveredMark {
        UndeliveredMark(0)
    }

    /// Consume one id so the returned exclusive bound is strictly greater than
    /// every id minted before it and every fence burnt before it. A fence read
    /// from the counter instead would not move across two resets with nothing
    /// minted between them, and a walk that snapshotted the first would not see
    /// the second. Called only under the ledger lock.
    fn burn_fence(&self, held: &mut Ledger) -> ScopeFence {
        held.mint.burn_fence()
    }

    /// Revoke every fence-guarded producer of one scope, now. Retires nothing:
    /// the writer's reset that follows does the retirement and carries the
    /// debt. Used by provider deletion, ahead of its registry delete.
    pub(crate) fn raise_scope_fence(&self, scope: &CursorScope) {
        let mut ledger = self.guard();
        let fence = self.burn_fence(&mut ledger);
        ledger.fences.raise_scope(scope, fence);
        drop(ledger);
        self.wake_capacity();
    }

    /// [`Self::raise_scope_fence`] for a scope taken out of service whose
    /// change row owes no purge mark: raise the fence, embargo the scope's
    /// change-row announcements, and run `forget` (the pause snapshot's
    /// withdrawal of that lane), all under one guard. An announcement that
    /// won the guard first is withdrawn by `forget`; one after it is refused
    /// by [`Self::admit_change_announce`]. The caller holds the registry write
    /// lock across this and the registry delete, so no establishment can
    /// install, and lift, between the two.
    pub(crate) fn condemn_change_exposure(&self, scope: &CursorScope, forget: impl FnOnce()) {
        let mut ledger = self.guard();
        let fence = self.burn_fence(&mut ledger);
        ledger.fences.raise_scope(scope, fence);
        ledger.fences.change_embargoes.insert(scope.clone());
        forget();
        drop(ledger);
        self.wake_capacity();
    }

    /// End a change-row embargo: an establishment has installed `scope` into
    /// the live registry, so the folder is back in service and a position it
    /// accepted may be announced again. Called under the registry write lock.
    pub(crate) fn lift_change_embargo(&self, scope: &CursorScope) {
        self.guard().fences.change_embargoes.remove(scope);
    }

    /// Run `announce` for a change row of `scope` unless the scope is under a
    /// change-row embargo, holding the primary ledger guard throughout so the
    /// cut cannot interleave. `None` when refused.
    pub(crate) fn admit_change_announce<R>(
        &self,
        scope: &CursorScope,
        announce: impl FnOnce() -> R,
    ) -> Option<R> {
        let ledger = self.guard();
        if ledger.fences.change_embargoes.contains(scope) {
            return None;
        }
        let announced = announce();
        drop(ledger);
        Some(announced)
    }

    pub(crate) fn track_staged_rebaseline(&self, attempt: uuid::Uuid, scope: CursorScope) {
        self.guard()
            .fences
            .rebaseline_cutovers
            .entry((attempt, scope))
            .or_default();
    }

    pub(crate) fn retain_rebaseline_cutovers(&self, debt: &super::DebtLedger) {
        let mut ledger = self.guard();
        ledger
            .fences
            .rebaseline_cutovers
            .retain(|(attempt, scope), _| {
                debt.staged_rebaselines
                    .iter()
                    .any(|entry| entry.attempt == *attempt && entry.scope == *scope)
            });
        ledger.fences.rebaseline_cut.retain(|attempt| {
            debt.staged_rebaselines
                .iter()
                .any(|entry| entry.attempt == *attempt)
        });
    }

    /// Record that `attempt`'s cutover committed: called in the registry
    /// critical section that swaps the account, so no End is issued for one
    /// of its staged demands against the view it replaced.
    pub(crate) fn mark_rebaseline_cut(&self, attempt: uuid::Uuid) {
        self.guard().fences.rebaseline_cut.insert(attempt);
    }

    /// Every attempt whose cutover committed in this attachment and still
    /// has an undo record.
    pub(crate) fn rebaseline_cut_attempts(&self) -> Vec<uuid::Uuid> {
        self.guard().fences.rebaseline_cut.iter().copied().collect()
    }

    /// Whether `demand` may be swept and settled. A scope demand a reattach
    /// attempt staged belongs to that attempt's replacement until its cutover
    /// commits: before it, the only cursor to sweep is the retiring view's,
    /// and an End settled there would consume the id the attempt's abort
    /// needs to restore what it replaced. A demand with no undo record (never
    /// staged, or confirmed) is always sweepable.
    pub(crate) fn staged_demand_sweepable(
        &self,
        debt: &super::DebtLedger,
        demand: uuid::Uuid,
    ) -> bool {
        let ledger = self.guard();
        debt.staged_rebaselines
            .iter()
            .filter(|entry| entry.staged == demand)
            .all(|entry| ledger.fences.rebaseline_cut.contains(&entry.attempt))
    }

    /// Called in the registry cut before replacement producers can publish.
    /// Even if its commit is lost, only a row past this attempt's fence can
    /// keep the demand. A queued acknowledgement can have passed its claim
    /// check before the cut, so the row write checks its receipt separately.
    pub(crate) fn fence_staged_rebaseline_cutover(
        &self,
        attempt: uuid::Uuid,
        scope: &CursorScope,
        already_fenced: bool,
    ) -> Option<ScopeFence> {
        let mut ledger = self.guard();
        let key = (attempt, scope.clone());
        if !ledger.fences.rebaseline_cutovers.contains_key(&key) {
            return None;
        }
        let fence = if already_fenced {
            ledger.fences.scope_fence(scope)
        } else {
            let fence = self.burn_fence(&mut ledger);
            ledger.fences.raise_scope(scope, fence);
            fence
        };
        ledger.fences.rebaseline_cutovers.insert(key, Some(fence));
        let observed = fence.observed(ledger.fences.observation(scope).epoch);
        drop(ledger);
        self.wake_capacity();
        Some(observed)
    }

    pub(crate) fn confirm_rebaseline_row(
        &self,
        debt: &mut super::DebtLedger,
        scope: &CursorScope,
        evidence: RebaselineRowEvidence<'_>,
    ) {
        let ledger = self.guard();
        debt.staged_rebaselines.retain(|entry| {
            if entry.scope != *scope {
                return true;
            }
            let cut = ledger
                .fences
                .rebaseline_cutovers
                .get(&(entry.attempt, scope.clone()))
                .copied()
                .flatten();
            !cut.is_some_and(|fence| match evidence {
                RebaselineRowEvidence::Receipt(receipt) => {
                    self.minted_here(receipt) && !fence.excludes(receipt)
                }
                RebaselineRowEvidence::Establishment(stamp) => stamp >= fence,
            })
        });
    }

    /// Revoke every fence-guarded producer of every scope, now. Retires
    /// nothing. The schema reset raises it before it touches the registry or
    /// the store.
    pub(crate) fn raise_account_fence(&self) {
        let mut ledger = self.guard();
        let fence = self.burn_fence(&mut ledger);
        ledger.fences.raise_account(fence);
        ledger
            .claims
            .persisted
            .retain(|(stream, _), _| stream.scope().is_none());
        ledger
            .claims
            .folded
            .retain(|(stream, _), _| stream.scope().is_none());
        ledger.last_backfill_mint.clear();
        ledger.chain_successors.clear();
        ledger.fences.fenced_backfill_generations.clear();
        drop(ledger);
        self.wake_capacity();
    }

    /// Open the establishment window of an inventory-fusion walk of `scope`,
    /// before the walk's first send of any kind and after any fence its own
    /// lineage begin moved (a begin raises the scope fence, which clears the
    /// window). See `cursor::establishment`.
    ///
    /// Only an establishment of a scope with no installed cursor opens one:
    /// the engine's walks hold the scope's establishment owner and run only
    /// when the registry holds no cursor for it. A live drive of an older
    /// install still running beside the walk would have its publications
    /// judged by this window too, which only ever withholds; it never admits.
    pub(crate) fn open_establishment(&self, scope: &CursorScope) {
        let mut ledger = self.guard();
        let next = PublicationNumber(ledger.mint.next);
        ledger.fences.establishments.open(scope, next);
    }

    /// The fusion walk of `scope` is about to publish a terminal `Done` that
    /// proves an exhaustive, complete inventory of the whole scope, read under
    /// backfill lane `generation`. The durable write that confirms the window
    /// then also authorizes the scope's backfill completion marker. A disturbed
    /// window, or one a later walk reopens, authorizes nothing.
    pub(crate) fn authorize_establishment_completion(
        &self,
        scope: &CursorScope,
        generation: crate::LaneGeneration,
    ) {
        self.guard()
            .fences
            .establishments
            .authorize_completion(scope, generation);
    }

    /// The fusion walk is about to register its terminal publication: the next
    /// change registration of `scope` is the one whose durable write confirms
    /// the window.
    #[cfg(test)]
    pub(crate) fn arm_establishment_terminal(&self, scope: &CursorScope) {
        self.guard().fences.establishments.arm_terminal(scope);
    }

    /// A wake that fires whenever a delivery disturbance voids any
    /// establishment window of this ledger. Subscribe BEFORE asking
    /// [`Self::establishment_disturbed`], so a disturbance landing between the
    /// two is still seen; on every wake ask again, because the wake is
    /// account-wide and a fresh walk or a reset may already have cleared the
    /// scope's window.
    pub(crate) fn disturbances(&self) -> tokio::sync::watch::Receiver<u64> {
        self.disturbances.subscribe()
    }

    /// Whether a delivery disturbance voided `scope`'s establishment window.
    #[must_use]
    pub(crate) fn establishment_disturbed(&self, scope: &CursorScope) -> bool {
        self.guard().fences.establishments.disturbed(scope)
    }

    pub(crate) fn establishment_covers(&self, scope: &CursorScope, id: &AckToken) -> bool {
        self.guard().fences.establishments.covers(scope, id.0)
    }

    /// Whether `id` is a change publication of this ledger that a delivery
    /// disturbance voided: its acknowledgement writes no row and proves nothing.
    /// `WriterHandle::ack` asks this when the consumer submits, and the writer
    /// asks it again inside [`Self::claim_checkpoint_unless_void`].
    #[must_use]
    pub(crate) fn establishment_void(&self, id: &AckToken) -> bool {
        if !self.minted_here(id) {
            return false;
        }
        let Some(Checkpoint::Change(cursor)) = id.1.checkpoint.as_ref() else {
            return false;
        };
        self.guard().fences.establishments.void(&cursor.scope, id.0)
    }

    /// A numbered receiver departed while an establishment was in flight.
    /// The ledger cannot tell which pages the receiver was holding (its checkpoint-free pages are never registered). Every
    /// open window is voided, and each voided scope's outstanding change
    /// registrations from the window's opening on are retired with their debt
    /// carried, so none can fold into a later token. Returns how many were
    /// retired. Caller holds the ledger guard and wakes capacity after.
    fn disturb_establishments(&self, ledger: &mut Ledger) -> usize {
        let next = PublicationNumber(ledger.mint.next);
        let disturbed = ledger.fences.establishments.disturb(next);
        if disturbed.is_empty() {
            return 0;
        }
        // Wake every live drive watching: a scope whose installed drive
        // publishes nothing more would otherwise keep the voided cursor until
        // its next publication was refused. Non-blocking, and the receivers
        // re-enter nothing under this guard.
        self.disturbances
            .send_modify(|count| *count = count.wrapping_add(1));
        let mut ids = Vec::new();
        ledger.ring.boundaries.retain(|entry| {
            let void = disturbed.iter().any(|(scope, from)| {
                entry.stream == PublicationStream::Change(scope.clone()) && entry.id.0 >= *from
            });
            if void {
                ids.push(entry.id.clone());
            }
            !void
        });
        let count = ids.len();
        ledger.claims.carry_and_forget(ids);
        count
    }

    /// The account-wide form of [`PendingCoverage::invalidate_scope`]: retire
    /// every boundary entry and claim whose stream has a scope (every stream, every
    /// scope; the scope-less repair stream is untouched, since obligations survive
    /// resets and stay acknowledgeable), take the debt of their claims and the
    /// WHOLE carry-forward slot, and raise the account fence with a burnt id.
    /// One critical section. Retiring the entries frees their backfill
    /// capacity, so parked producers are woken.
    #[cfg(test)]
    pub(crate) fn invalidate_account(&self) -> CoverageClaim {
        self.invalidate_account_cut(false).0
    }

    /// [`Self::invalidate_account`] for the account clear, which also takes
    /// every outstanding discard request in the same critical section as the
    /// fence raise.
    ///
    /// Same cut, not a later take: loss recording holds the primary ledger
    /// lock across its watermark bump and request insert, so every request in
    /// the map at the raise is one the raise outdated (the account fence
    /// dominates every fence a request could carry), and every request
    /// recorded after it is current and stays. A take in a later critical
    /// section would carry away a current request recorded in between - the
    /// clear awaits between its second raise and anything after it - and drop
    /// it with a committed clear, though it is about a walk the clear did not
    /// outdate. Not a staleness filter in a later section either: the map has
    /// one slot per scope, so a current loss could overwrite the stale entry
    /// first, and a failed clear would then owe no purge for the older loss.
    pub(crate) fn invalidate_account_taking_discards(
        &self,
    ) -> (CoverageClaim, Vec<BackfillDiscard>) {
        self.invalidate_account_cut(true)
    }

    fn invalidate_account_cut(&self, take_discards: bool) -> (CoverageClaim, Vec<BackfillDiscard>) {
        let mut ledger = self.guard();
        ledger
            .ring
            .boundaries
            .retain(|entry| entry.stream.scope().is_none());
        let mut debt = ledger.claims.carried.take().unwrap_or(CoverageClaim {
            lane_generation: None,
            reports: Default::default(),
            generation: crate::cursor::PendingCoverage::initial_generation(),
        });
        let ids: Vec<_> = ledger
            .claims
            .pending
            .iter()
            .filter(|(_, publication)| publication.stream.scope().is_some())
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            if let Some(publication) = ledger.claims.pending.remove(&id) {
                debt.absorb(publication.claim.debt_only());
            }
        }
        let fence = self.burn_fence(&mut ledger);
        ledger.fences.raise_account(fence);
        let taken = if take_discards {
            self.take_backfill_discards()
        } else {
            Vec::new()
        };
        drop(ledger);
        self.wake_capacity();
        (debt.debt_only(), taken)
    }

    /// The watermark the walk that published this was running under, if this
    /// publication is one of THIS ledger's backfill walk publications (a
    /// completion marker or a runner-minted page).
    ///
    /// Scoped to the issuing ledger on purpose. The receipt travels with the id
    /// the consumer holds, so an acknowledgement replayed after a detach and
    /// re-attach still carries a reading - taken against a per-scope counter
    /// that no longer exists, in a `PendingCoverage` that starts every scope at
    /// zero. Comparing it there would refuse a marker that is legitimately
    /// durable and delete the scope's rows with it. The receipt names its
    /// issuing instance (see [`AckToken`]), so "another attachment
    /// minted this" is answerable without keeping any state about the old one,
    /// and the answer is `None`: not a marker this attachment can judge, which
    /// refuses NOTHING rather than assuming the worst.
    #[must_use]
    pub(crate) fn walk_watermark(&self, id: &AckToken) -> Option<UndeliveredMark> {
        if !self.minted_here(id) {
            return None;
        }
        id.1.walk_watermark
    }

    /// Whether THIS ledger issued the publication.
    ///
    /// The receipt carries the issuing instance's random identity, so an
    /// acknowledgement replayed across a detach or a process restart is
    /// recognisable without keeping any state about the attachment that minted
    /// it. The segment is not the test: it restarts at zero with the process,
    /// so a receipt saved before a restart can carry this ledger's segment.
    /// Record that a live drive of `scope` stepped from its own chain
    /// `predecessor` onto the rootless chain `successor` (a position past
    /// changes no numbered receiver took), both in change-lane `generation`.
    ///
    /// Recorded BEFORE the successor's first receipt can be minted, so no
    /// acknowledgement of the successor can be written while the edge is
    /// still missing. The edge orders resume positions only: every position
    /// of `successor` was published after every position of `predecessor`,
    /// so a stored row of the successor is newer than any receipt of the
    /// predecessor. It is NOT evidence that the page the restart stepped
    /// past was delivered, and it is never descent: a successor's saved
    /// receipt is still not adoptable across the gap (`cursor::chain`).
    /// Only this transition adds an edge; seeds, external replacements,
    /// fusion terminals and splices keep their own authority. Edges of an
    /// older lane generation of the scope are dropped here, so the map holds
    /// one entry per restart of the current generation.
    pub(crate) fn record_chain_successor(
        &self,
        scope: &CursorScope,
        generation: crate::LaneGeneration,
        predecessor: u64,
        successor: u64,
    ) {
        let mut ledger = self.guard();
        ledger
            .chain_successors
            .retain(|(key, _), (_, kept)| key != scope || *kept == generation);
        ledger
            .chain_successors
            .insert((scope.clone(), successor), (predecessor, generation));
    }

    /// Whether the chain `stored` was reached from the chain `receipt` by
    /// rootless restarts this ledger recorded for `scope` in `generation`
    /// (see [`Self::record_chain_successor`]): then every position of
    /// `stored` is newer than every position of `receipt`.
    #[must_use]
    pub(crate) fn chain_succeeds(
        &self,
        scope: &CursorScope,
        generation: crate::LaneGeneration,
        receipt: u64,
        stored: u64,
    ) -> bool {
        let ledger = self.guard();
        let mut current = stored;
        // Each step moves to a chain started strictly earlier, so the walk
        // ends; the bound only guards a corrupted map.
        for _ in 0..=ledger.chain_successors.len() {
            match ledger.chain_successors.get(&(scope.clone(), current)) {
                Some(&(predecessor, kept)) if kept == generation => {
                    if predecessor == receipt {
                        return true;
                    }
                    current = predecessor;
                }
                _ => return false,
            }
        }
        false
    }

    #[must_use]
    pub(crate) fn minted_here(&self, id: &AckToken) -> bool {
        id.1.account == self.account && id.1.issuer == Some(self.issuer)
    }

    /// Prove `id` was minted by this ledger, for use as a discard ceiling.
    ///
    /// A ceiling is compared by publication NUMBER, and a foreign id's number
    /// has no order against this ledger's ids, so only an id that passes
    /// [`Self::minted_here`] may bound a discard. `None` here is a refusal, not
    /// the unbounded discard a `None` ceiling means downstream.
    #[must_use]
    pub(crate) fn own_publication(&self, id: &AckToken) -> Option<OwnPublication> {
        self.minted_here(id).then_some(OwnPublication {
            number: id.0,
            issuer: self.issuer,
            generation: id.1.claim.lane_generation,
        })
    }

    /// The number of a ceiling proven against THIS ledger. A ceiling proven
    /// against another ledger is a caller bug, refused loudly rather than
    /// compared by a number that means nothing here.
    fn own_number(&self, ceiling: OwnPublication) -> PublicationNumber {
        assert_eq!(
            ceiling.issuer, self.issuer,
            "a discard ceiling was proven against another coverage ledger"
        );
        ceiling.number
    }

    /// Record that a publication's batch has actually been BROADCAST, and how
    /// many receivers the account had ever handed out by then.
    ///
    /// Only receivers created before that point can hold the batch, so this is
    /// what lets [`PendingCoverage::receiver_departed`] tell a page whose
    /// readers have all gone from one a newly-arrived reader is about to
    /// acknowledge. Recorded AFTER the send rather than at registration for
    /// exactly that reason: a receiver that subscribes between the two really
    /// does receive the batch, and judging it beforehand would retire the
    /// capacity of a page that is about to be delivered.
    pub(crate) fn mark_delivered(
        &self,
        id: &AckToken,
        subscriber_seq: crate::delivery::ReceiverSequence,
    ) {
        let mut ledger = self.guard();
        if let Some(entry) = ledger
            .ring
            .boundaries
            .iter_mut()
            .find(|entry| entry.id == *id)
        {
            entry.delivered_at = Some(subscriber_seq);
        }
    }

    /// Record that the numbered receiver `receiver_seq` has READ the
    /// publication's batch.
    ///
    /// This returns backfill stream capacity while the publication remains
    /// registered, following the slowest eligible numbered consumer's reads.
    /// Removing the registration also removes any remaining reader charge.
    /// Idempotent per receiver, and per receiver rather than per page because a
    /// page is out of the ring's way only once everyone who could still be
    /// holding it has taken it out - see [`BoundaryEntry::readers`].
    ///
    /// Called for numbered receivers only. An unnumbered reader (one that never
    /// acknowledges) marking pages received would let the producer outrun the
    /// acknowledger by the whole ring, which is the overrun this bound exists to
    /// prevent.
    ///
    /// Searches the subsumed pages too, and searches them in REVERSE: a page the
    /// consumer is only now reading may already have been folded into a later
    /// publication of its partition, and the page just read is almost always
    /// either the survivor or the most recently folded element.
    pub(crate) fn mark_received(
        &self,
        id: &AckToken,
        receiver_seq: crate::delivery::ReceiverSequence,
    ) {
        let freed = {
            let mut ledger = self.guard();
            let mut freed = false;
            for entry in &mut ledger.ring.boundaries {
                // Only the backfill stream has a bound to keep honest, and only it
                // inherits a charge on supersession. Marking a live-stream entry
                // would leave state nothing ever reads, which is the sort of
                // thing a later reader has to prove is dead.
                if !matches!(entry.stream, PublicationStream::Backfill(..)) {
                    continue;
                }
                if entry.id == *id {
                    freed = record_reader(&mut entry.readers, receiver_seq);
                    break;
                }
                if let Some(page) = entry.subsumed.iter_mut().rev().find(|page| page.id == *id) {
                    freed = record_reader(&mut page.readers, receiver_seq);
                    break;
                }
            }
            freed
        };
        if freed {
            self.wake_capacity();
        }
    }

    /// Lowest numbered receiver still subscribed, from the authoritative set.
    pub(crate) fn min_live_receiver(&self) -> Option<crate::delivery::ReceiverSequence> {
        self.guard().ring.live.iter().next().copied()
    }

    /// A numbered consumer receiver has subscribed.
    ///
    /// It can never re-charge a page that is already out of the ring: it is
    /// numbered at or above every existing page's `delivered_at`, and only
    /// receivers numbered strictly below one hold it. So this never needs a wake.
    pub(crate) fn receiver_joined(&self, receiver_seq: crate::delivery::ReceiverSequence) {
        self.guard().ring.live.insert(receiver_seq);
    }

    /// A numbered consumer receiver has gone.
    ///
    /// This is the recompute the departure sweep needs. A slow reader that walks
    /// away while holding pages in the ring must stop charging them the instant it
    /// is no longer live, or a producer parked behind it stays parked for the life
    /// of the attachment - the same failure the sweep that follows (documented
    /// on `sweep_undelivered`, with the teardown ruling) exists to prevent, one
    /// step earlier.
    ///
    /// Departure and the sweep are ONE transition under one ledger guard, and
    /// the sweep judges reachability against this ledger's own live set rather
    /// than a caller-supplied minimum, so it cannot be run against a membership
    /// other than the authoritative one. Called under the live delivery gate's
    /// lock, or after the gate is gone and can no longer send or subscribe.
    /// Membership is removed even once teardown has begun. The capacity wake
    /// fires when the departing receiver was live or something was retired: an older
    /// receiver may keep every page charged while the departing one's removal
    /// still frees capacity.
    ///
    /// Returns how many publications were retired, for the caller's warning.
    pub(crate) fn receiver_departed(
        &self,
        receiver_seq: crate::delivery::ReceiverSequence,
    ) -> usize {
        let mut ledger = self.guard();
        let was_live = ledger.ring.live.remove(&receiver_seq);
        // Before the sweep, and whatever the teardown state: a departing
        // receiver may hold unpersisted pages of an establishment in flight,
        // which the sweep cannot see because they were never registered.
        //
        // Ordinary live change data it held uncommitted is not voided here:
        // voiding the scope would route it to the window's scope restart, and
        // for a provider whose fresh establishment is `Ready` that restart
        // samples a head past the lost data and past anything newer. It is a
        // live delivery gap instead (below, `cursor::delivery_gap`), answered
        // by a rebaseline sweep of the scope.
        let voided = if was_live {
            self.disturb_establishments(&mut ledger)
        } else {
            0
        };
        let tearing_down = self.loss.tearing_down.load(Ordering::Acquire);
        let min_live = ledger.ring.live.iter().next().copied();
        // Inert during teardown, like the sweep and for the same ruling: a
        // consumer that ends the attachment holding uncommitted data forfeits
        // it by contract.
        let gap = was_live && !tearing_down && ledger.delivery_gaps.departed(min_live);
        let retired = voided
            + if tearing_down {
                0
            } else {
                self.sweep_undelivered(&mut ledger, min_live)
            };
        drop(ledger);
        if gap {
            self.gap_raised.notify_one();
        }
        if was_live || retired > 0 {
            self.wake_capacity();
        }
        if retired > 0 {
            self.departure_progress.send_modify(|()| {});
        }
        retired
    }

    /// Subscribe before testing quiescence. Every control over this ledger
    /// must recheck its own boundary when a departure retires publications.
    pub(crate) fn departure_progress(&self) -> tokio::sync::watch::Receiver<()> {
        self.departure_progress.subscribe()
    }

    /// A live drive's fenced send of `scope` went out (see
    /// `cursor::delivery_gap`). Called under the delivery lock that numbered
    /// `issued`, after the send, so no departure or subscription falls between
    /// the two. `data` is whether it carries changes, `reached` whether a
    /// numbered receiver was live.
    pub(crate) fn record_live_send(
        &self,
        scope: &CursorScope,
        issued: crate::delivery::ReceiverSequence,
        publication: Option<&AckToken>,
        data: bool,
        reached: bool,
    ) {
        let number = publication
            .filter(|id| self.minted_here(id))
            .map(|id| id.0.0);
        let gap = self
            .guard()
            .delivery_gaps
            .sent(scope, issued, number, data, reached);
        if gap {
            self.gap_raised.notify_one();
        }
    }

    /// The consumer submitted an acknowledgement of `id`: if it is one of this
    /// ledger's change publications, the shared consumer store holds the
    /// scope's live data through it. Judged at submission, as the
    /// establishment window is: the commit it certifies already happened.
    pub(crate) fn certify_live_submission(&self, id: &AckToken) {
        if !self.minted_here(id) {
            return;
        }
        let Some(Checkpoint::Change(cursor)) = id.1.checkpoint.as_ref() else {
            return;
        };
        self.guard().delivery_gaps.certified(&cursor.scope, id.0.0);
    }

    /// A complete rebaseline End of `scope` was minted as `id`: it reconciles
    /// every live send before it (the attempt's lease kept them out of the
    /// attempt), so it certifies the scope's uncertified suffix.
    pub(crate) fn certify_by_rebaseline_end(&self, scope: &CursorScope, id: &AckToken) {
        if self.minted_here(id) {
            self.guard().delivery_gaps.certify_suffix(scope, id.0.0);
        }
    }

    pub(crate) fn live_exposure_armed(&self, scope: &CursorScope) -> bool {
        self.guard().delivery_gaps.armed.contains(scope)
    }

    pub(crate) fn mark_live_exposure_armed(&self, scope: CursorScope) {
        self.guard().delivery_gaps.armed.insert(scope);
    }

    pub(crate) fn live_exposure_unresolved(&self, scope: &CursorScope) -> bool {
        self.guard().delivery_gaps.unresolved(scope)
    }

    /// Live delivery gaps not yet made durable, `(scope, revision)`, oldest
    /// first.
    pub(crate) fn delivery_gaps(&self) -> Vec<(CursorScope, u64)> {
        self.guard().delivery_gaps.pending()
    }

    /// The revision of `scope`'s pending live delivery gap, if any.
    pub(crate) fn delivery_gap(&self, scope: &CursorScope) -> Option<u64> {
        self.guard().delivery_gaps.pending_for(scope)
    }

    /// Whether any live delivery gap waits to be made durable.
    pub(crate) fn has_delivery_gaps(&self) -> bool {
        self.guard().delivery_gaps.any_pending()
    }

    /// [`Self::has_delivery_gaps`], ignoring every gap `proofs` (scope,
    /// absence stamp) would retire once their acknowledgement lands
    /// (`cursor::delivery_gap`, "Absence proofs").
    pub(crate) fn has_delivery_gaps_beyond(&self, proofs: &[(CursorScope, u64)]) -> bool {
        self.guard().delivery_gaps.any_pending_beyond(proofs)
    }

    /// A stamp for a topology cut's absence proof. The caller holds the
    /// delivery lock that orders it against every live send.
    pub(crate) fn absence_stamp(&self) -> u64 {
        self.guard().delivery_gaps.stamp()
    }

    /// An acknowledgement of a marker carrying `proofs` landed: the consumer
    /// committed each scope's removal, so its live data below the stamp is
    /// retired with any gap covering only that data.
    pub(crate) fn absence_proved(&self, proofs: &[(CursorScope, u64)]) {
        let mut ledger = self.guard();
        for (scope, stamp) in proofs {
            ledger.delivery_gaps.absence_proved(scope, *stamp);
        }
    }

    /// The writer made `revision` of `scope`'s gap durable as a demand (or
    /// found one that covers it); a newer revision stays.
    pub(crate) fn delivery_gap_recorded(&self, scope: &CursorScope, revision: u64) {
        self.guard().delivery_gaps.recorded(scope, revision);
    }

    /// Resolves when a live delivery gap is raised after this call. Create it
    /// BEFORE reading [`Self::has_delivery_gaps`]; a raise with no waiter
    /// leaves a permit.
    pub(crate) fn delivery_gap_raised(&self) -> tokio::sync::futures::Notified<'_> {
        self.gap_raised.notified()
    }

    /// Backfill capacity currently in flight: published pages some live numbered
    /// receiver could still be holding in the ring, counting the pages each
    /// surviving entry subsumed.
    ///
    /// Unread rather than unacknowledged. The ring is what the bound protects,
    /// and a page leaves the ring's pressure when every eligible reader has read
    /// it; holding the producer until the consumer's durable write instead made a
    /// consumer that batches acknowledgements deadlock against the parked
    /// producer.
    #[must_use]
    pub fn backfill_in_flight(&self) -> usize {
        let ledger = self.guard();
        ledger
            .ring
            .boundaries
            .iter()
            .filter(|entry| matches!(entry.stream, PublicationStream::Backfill(..)))
            .map(|entry| entry.unread_charge(&ledger.ring.live))
            .sum()
    }

    /// Who is holding the backfill charge right now: the live numbered receivers
    /// that could have taken delivery of an outstanding page and have not read
    /// it, and the scopes those pages belong to.
    ///
    /// Diagnostics only, and the only reason it exists: every receiver
    /// `account_changes_stream` hands out is numbered, so a consumer that opens a
    /// second receiver for a UI and then stops polling it holds
    /// `BackfillConfig::lane_capacity`
    /// pages unread for the life of the attachment. The park warning names the
    /// sequences so the consumer can identify the stalled streams.
    ///
    /// Both lists are deduplicated and ordered; an entry not yet sent has no
    /// eligible reader and contributes only its scope.
    pub(crate) fn backfill_charge_holders(
        &self,
    ) -> (Vec<crate::delivery::ReceiverSequence>, Vec<CursorScope>) {
        let ledger = self.guard();
        let mut holders = BTreeSet::new();
        let mut scopes: Vec<CursorScope> = Vec::new();
        for entry in ledger
            .ring
            .boundaries
            .iter()
            .filter(|entry| matches!(entry.stream, PublicationStream::Backfill(..)))
        {
            let mut charged = false;
            let pages = std::iter::once((entry.delivered_at, &entry.readers)).chain(
                entry
                    .subsumed
                    .iter()
                    .map(|page| (page.delivered_at, &page.readers)),
            );
            for (delivered_at, readers) in pages {
                if !BoundaryEntry::page_unread(delivered_at, readers, &ledger.ring.live) {
                    continue;
                }
                charged = true;
                if let Some(sent_at) = delivered_at {
                    holders.extend(
                        ledger
                            .ring
                            .live
                            .range(..sent_at)
                            .filter(|seq| !readers.contains(seq)),
                    );
                }
            }
            if charged
                && let Some(scope) = entry.stream.scope()
                && !scopes.contains(scope)
            {
                scopes.push(scope.clone());
            }
        }
        (holders.into_iter().collect(), scopes)
    }

    /// Park until backfill capacity drops below `capacity`.
    ///
    /// The wake is driven by the ledger's own mutations - every path that
    /// removes or lightens a boundary entry pulses the notify - so there is no
    /// polling and no second source of truth to fall out of step with.
    pub async fn await_backfill_capacity(&self, capacity: usize) {
        let capacity = capacity.max(1);
        loop {
            // Register interest BEFORE reading, so a release landing between the
            // read and the await is not missed.
            let woken = self.capacity.notified();
            if self.backfill_in_flight() < capacity {
                return;
            }
            woken.await;
        }
    }

    /// Mark the attachment as tearing down. Called by `detach` before it awaits
    /// anything, and never undone; from here on the departure sweep is inert.
    ///
    /// Production reaches this through `ChangeDelivery::begin_teardown`, under
    /// the delivery lock the sweep itself holds, so a sweep that was admitted
    /// before the flag finishes recording its loss and its discard request
    /// before `detach` drains the requests. A bare store here is not ordered
    /// against that; tests that call it directly have no concurrent sweep.
    pub(crate) fn begin_teardown(&self) {
        self.loss.tearing_down.store(true, Ordering::Release);
    }

    /// Test door to the departure sweep with an injected minimum, so fixtures
    /// can judge reachability without staging membership. Production reaches
    /// the sweep only through [`PendingCoverage::receiver_departed`], which
    /// reads the minimum from the ledger's own live set.
    #[cfg(test)]
    pub(crate) fn release_undelivered(
        &self,
        min_live: Option<crate::delivery::ReceiverSequence>,
    ) -> usize {
        if self.loss.tearing_down.load(Ordering::Acquire) {
            return 0;
        }
        let count = {
            let mut ledger = self.guard();
            self.sweep_undelivered(&mut ledger, min_live)
        };
        if count > 0 {
            self.wake_capacity();
        }
        count
    }

    /// Retire every published backfill boundary that no live receiver can still
    /// acknowledge, carrying its debt forward.
    ///
    /// `min_live` is the lowest subscriber sequence still holding a receiver, or
    /// `None` when the account has no numbered subscriber. A new queue starts
    /// empty, so a batch published before every
    /// living receiver existed can never reach one - and therefore can never be
    /// acknowledged. Subscriber COUNT cannot answer this: a consumer replaced by
    /// an OVERLAPPING successor never lets the count reach zero while leaving
    /// exactly this state behind.
    ///
    /// Returns how many were retired, for the caller's log.
    ///
    /// # Inert once teardown has begun - a ruling, not a gap
    ///
    /// The completion guarantee repairs holes the engine's OWN mechanics create:
    /// a receiver replaced INSIDE an attachment strands pages its successor
    /// cannot see, and this sweep records that loss so the walk is not settled
    /// over it. A receiver that departs while `detach` is running is a different
    /// case, and it has a window with two halves and one outcome. Dropped after
    /// `detach`'s drain of the outstanding discard requests, the sweep records a
    /// request nobody can act on, because the writer is gone; dropped after
    /// `detach` returns, no sweep runs at all, because the receiver's weak handle
    /// to the delivery gate no longer upgrades. Either way nothing durable
    /// changes. The only thing the sweep could do in that window is bite when
    /// the consumer ends the attachment holding a page it received and never
    /// acknowledged while the completion marker is already durable - which is
    /// exactly the case of a consumer that crashes with pages in hand, and that
    /// case is the consumer's by contract: a page delivered but unacknowledged
    /// at detach is the consumer's to have persisted or to forfeit.
    ///
    /// RULED 2026-09-06: close by contract, no durable record. The full closure
    /// would be a durable "scope lost pages" row, a new method on the
    /// `CheckpointStore` trait every downstream store implements, bought for a
    /// consumer already outside the persist-then-acknowledge contract. So the
    /// sweep goes inert the moment teardown begins, which makes a drop in the
    /// window behave exactly like a drop after it, and `reference/sync/backfill.md`
    /// states the contract. Do not re-file the window as a defect; what would
    /// reopen it is a downstream store willing to pay for the row. The inert
    /// check lives in the callers, `receiver_departed` and the test door.
    ///
    /// Run under the caller's ledger guard. Does not wake; the caller wakes
    /// after dropping the guard.
    fn sweep_undelivered(
        &self,
        ledger: &mut Ledger,
        min_live: Option<crate::delivery::ReceiverSequence>,
    ) -> usize {
        // Which scope each retirement belongs to, so the record lands on the
        // walk it is evidence about and on no other.
        let mut by_scope: HashMap<CursorScope, usize> = HashMap::new();
        {
            let mut retired = Vec::new();
            // First, PER PAGE within each surviving entry. A page and the page
            // that superseded it can have different readers, so a survivor whose
            // own stamp is still reachable may be carrying pages that are not.
            let mut demote = Vec::new();
            for entry in &mut ledger.ring.boundaries {
                if !matches!(entry.stream, PublicationStream::Backfill(..)) {
                    continue;
                }
                let before = entry.subsumed.len();
                let scope = entry.stream.scope().cloned();
                entry.subsumed.retain(|page| {
                    if BoundaryEntry::sent_beyond_reach(page.delivered_at, min_live) {
                        retired.push(page.id.clone());
                        if let Some(scope) = &scope {
                            *by_scope.entry(scope.clone()).or_insert(0) += 1;
                        }
                        false
                    } else {
                        true
                    }
                });
                if entry.subsumed.len() != before {
                    demote.push(entry.id.clone());
                }
            }
            // Those pages' coverage was folded into their survivor and can no
            // longer be told apart from its own. What a batch nobody received
            // proved CLEAN must not discharge anything, so the whole folded claim
            // drops to debt only. Conservative about the survivor's own proof as
            // well, which is the documented safe direction: under-reporting
            // coverage costs a re-walk, over-reporting it loses objects nobody
            // sees again.
            for id in demote {
                if let Some(publication) = ledger.claims.pending.get_mut(&id) {
                    publication.claim = publication.claim.clone().debt_only();
                }
            }
            // Then whole entries whose own send is beyond every live reader.
            ledger.ring.boundaries.retain(|entry| {
                if matches!(entry.stream, PublicationStream::Backfill(..))
                    && entry.undeliverable(min_live)
                {
                    retired.push(entry.id.clone());
                    retired.extend(entry.subsumed.iter().map(|page| page.id.clone()));
                    if let Some(scope) = entry.stream.scope() {
                        // Count only pages sent to the departing readers. A
                        // folded page without a stamp can still reach the next
                        // subscriber if its producer publishes it.
                        let sent = 1 + entry
                            .subsumed
                            .iter()
                            .filter(|page| page.delivered_at.is_some())
                            .count();
                        *by_scope.entry(scope.clone()).or_insert(0) += sent;
                    }
                    false
                } else {
                    true
                }
            });
            // ONE transition, under the lock that removed the boundaries. An
            // earlier revision removed them, released the lock, and then called
            // `abandon` to carry their debt: a `ResetScope` landing in that gap
            // ran both of its invalidation passes, discovered publications
            // through `boundaries`, saw neither the page nor its debt, and
            // fenced the id anyway - so the obligation reached only the volatile
            // `carried` slot and was lost at detach. Retirement and debt
            // extraction are the same decision and must not be two.
            ledger.claims.carry_and_forget(retired.iter().cloned());
            for (scope, retired) in &by_scope {
                self.loss.record(
                    scope,
                    *retired,
                    self.segment,
                    ledger.fences.scope_fence(scope),
                );
            }
            retired.len()
        }
    }

    /// Record that this backfill publication reached nobody who could
    /// acknowledge it, unless a reset or discard has already fenced it.
    ///
    /// A monotonic per-scope counter, and monotonic on purpose: a backfill walk
    /// snapshots its scope's reading before it starts and compares afterwards,
    /// because "is somebody subscribed NOW" is a different and much weaker
    /// question than "did every page of this walk reach somebody". A consumer
    /// that leaves mid-walk and is replaced before the completion marker
    /// satisfies the first and fails the second, and settling such a walk
    /// retires the scope for the life of the attachment with a hole in the
    /// middle of it.
    ///
    /// Per scope because the verdict is per walk: a shared counter would let one
    /// scope's undelivered page withhold another scope's completion marker and
    /// send a walk that delivered everything round again.
    /// Recording a loss also REQUESTS the durable discard of that scope's
    /// backfill rows, and requests it here rather than only at the end of the
    /// walk. The three triggers that ran at walk end all live in the attachment
    /// that observed the loss, and the orchestrator returns on shutdown from
    /// inside its partition loop - so a detach between the loss and the walk's
    /// end left the rows that point PAST the hole in the store with no marker
    /// above them. A `Fixed` plan re-walks everything and survives that; an
    /// `OpenPages` plan resumes from those rows and never replays the hole.
    /// The request is stamped with this attachment's segment and the scope's
    /// fence at recording time. The writer alone settles it, two ways: a
    /// successful unbounded discard of a CURRENT request
    /// (`finish_backfill_discard`), or a committed completion marker of a
    /// replay that began with the request standing
    /// (`settle_backfill_discard_by_proof`). Whatever is left at teardown is copied by
    /// `detach` (`outstanding_backfill_discards`) and sent before the writer
    /// goes, and the writer looks again once its channel closes
    /// (`Writer::settle_final_discards`), which catches one recorded after
    /// the copy; the map keeps each entry until the writer settles or takes it.
    /// A reset or account clear that outdates a request does not leave it
    /// behind: a row-preserving reset takes it after each fence raise and owes
    /// a durable backfill purge mark in its place (`carry_backfill_loss`), a
    /// deletion settles it in the same cut as each fence raise (it owes its
    /// own backfill purge), and the account clear takes every request in the
    /// same cut as each of its fence raises and owes
    /// the mark only while its clear failed. A detach copy that reaches the
    /// writer after such a reset is refused, the reset having taken the entry.
    pub(crate) fn note_undelivered_publication(&self, id: &AckToken) {
        let Some(Checkpoint::Backfill(checkpoint)) = id.1.checkpoint.as_ref() else {
            return;
        };
        let scope = &checkpoint.scope;
        let ledger = self.guard();
        // A reset can land after the send guard releases but before its caller
        // reports refusal. Users expect that old loss to leave the replacement
        // walk alone. Registration is not required: retirement or supersession
        // may already have removed it, without making a current loss harmless.
        if !self.minted_here(id)
            || ledger.fences.scope_fence(scope).excludes(id)
            || ledger.fences.excludes_backfill_generation(scope, id)
            || ledger
                .fences
                .fenced_backfill
                .get(scope)
                .is_some_and(|fence| fence.excludes(id))
        {
            return;
        }
        self.loss
            .record(scope, 1, self.segment, ledger.fences.scope_fence(scope));
        drop(ledger);
    }

    /// Imported debt invalidates a walk's coverage and resume position just
    /// like an undelivered page. Use the same fence and replay request so an
    /// in-flight or settled walk cannot certify the old coverage.
    pub(crate) fn reopen_backfill_for_debt(&self, scope: &CursorScope) {
        let ledger = self.guard();
        self.loss
            .record(scope, 1, self.segment, ledger.fences.scope_fence(scope));
    }

    /// Inject a current loss in tests that do not model publication delivery.
    #[cfg(test)]
    pub(crate) fn note_undelivered(&self, scope: &CursorScope, count: usize) {
        let ledger = self.guard();
        self.loss
            .record(scope, count, self.segment, ledger.fences.scope_fence(scope));
    }

    /// Take ONE scope's outstanding discard request, reporting whether there was
    /// one.
    ///
    /// Per scope, because a walk may only answer for itself. A walk-end drain
    /// that took every scope's request would carry away a request belonging to a
    /// scope whose own loss the ack-time refusal and the pre-retry discard have
    /// already repaired - and act on it arbitrarily later, deleting a durable
    /// marker that scope had since re-earned and refusing the consumer's
    /// acknowledgement of it. Every producer of a request has a scope; so does
    /// every consumer of one.
    pub(crate) fn take_backfill_discard(&self, scope: &CursorScope) -> bool {
        self.loss
            .discard_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(scope)
            .is_some()
    }

    /// Does this scope hold a CURRENT outstanding discard request - a recorded
    /// loss whose rows no successful unbounded discard has yet removed?
    ///
    /// Asked by a backfill walk after it takes its loss baseline and before it
    /// adopts a stored row as its resume position. The per-scope watermark
    /// poisons a walk for every loss recorded after its baseline, but a loss
    /// recorded BEFORE it is invisible to the walk: the scan's lost-page note
    /// is per incarnation, so a scope omitted by one topology replacement and
    /// rediscovered by the next starts with no history, reads the old walk's
    /// row past the hole and resumes there, and a `Fixed` plan reads the old
    /// durable marker and skips. The old marker's late ceilinged discard can
    /// not repair that: it may delete the row after the read, or never run.
    ///
    /// Read under the primary ledger lock, because loss recording holds it
    /// across both of its steps but bumps the watermark before inserting the
    /// request: a walk whose baseline already counts a loss must not miss that
    /// loss's request. A request a reset outdated is not current (the writer
    /// would refuse it), and needs no answer here: the reset that outdated it
    /// took it and owes a backfill purge mark instead, which every read of the
    /// lane settles before anything resumes. Asked by a consumer backfill
    /// permit's issue too, which is refused while a current request stands.
    /// Bind the pause snapshot loss recording keeps honest. Once per ledger,
    /// by the account writer; a second writer over the same ledger (a
    /// standalone helper reusing an attachment's control) keeps the first.
    pub(crate) fn bind_backfill_snapshot(&self, forget: BackfillSnapshotForget) {
        let _ = self.loss.snapshot.0.set(forget);
    }

    /// Run `announce` for a backfill row of `scope` unless a discard request
    /// condemns the scope's rows, holding the primary ledger guard throughout,
    /// so loss recording (which forgets the lanes before inserting its request,
    /// under the same guard) cannot interleave. `None` when refused.
    ///
    /// A current request always refuses. A stale one (a fence raised since it
    /// was recorded) refuses per `rule`: its rows were forgotten when it was
    /// recorded, and a row a replacement walk earned after the raise is not
    /// condemned by it, but a row of the walk the raise outdated still is,
    /// until the reset that raised it takes the request and owes a purge.
    pub(crate) fn admit_backfill_announce<R>(
        &self,
        scope: &CursorScope,
        rule: BackfillAnnounce<'_>,
        announce: impl FnOnce() -> R,
    ) -> Option<R> {
        let ledger = self.guard();
        let fence = ledger.fences.scope_fence(scope);
        let condemned = self
            .loss
            .discard_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(scope)
            .is_some_and(|request| {
                (request.segment == self.segment && request.fence == fence)
                    || match rule {
                        BackfillAnnounce::Earned(None) => false,
                        BackfillAnnounce::Earned(Some(publication)) => fence.excludes(publication),
                        BackfillAnnounce::Unproven => true,
                    }
            });
        if condemned {
            return None;
        }
        let announced = announce();
        drop(ledger);
        Some(announced)
    }

    pub(crate) fn backfill_loss_outstanding(&self, scope: &CursorScope) -> bool {
        let ledger = self.guard();
        let fence = ledger.fences.scope_fence(scope);
        let outstanding = self
            .loss
            .discard_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(scope)
            .is_some_and(|request| request.segment == self.segment && request.fence == fence);
        drop(ledger);
        outstanding
    }

    /// Settle the scope's current request on a committed replay: the writer has
    /// just made durable a proven completion marker published by `marker`.
    /// Answers whether a request was taken.
    ///
    /// The second settlement rule beside the unbounded delete. A proven
    /// completion compacts every backfill row of its scope in the same store
    /// write (`backfill_checkpoint_compacts`), so the rows past the hole the
    /// request condemned are gone once it commits. And the walk that published
    /// it was a replay: the marker's receipt carries the scope watermark its
    /// walk began under, and while that still equals the current watermark
    /// every loss behind the standing request is counted in that baseline, so
    /// the request already stood when `BackfillScan::begin_walk` asked
    /// `backfill_loss_outstanding` (after its watermark read) and the walk
    /// started from scratch. Keeping the request past this point only made
    /// consumer permits answer `Superseded` and let `detach` delete the
    /// completion the replay earned. This is what closes the case where the
    /// pre-retry delete failed and the from-scratch retry walked anyway.
    ///
    /// Everything is judged under the primary ledger lock, the lock loss
    /// recording holds across its watermark bump and request insert: a loss
    /// recorded during the store write moves the watermark and the request
    /// stays; one recorded after this take is a new request. A publication a
    /// reset or discard fenced proves nothing, and a request a reset outdated
    /// belongs to that reset. A marker another attachment minted carries no
    /// reading here (`walk_watermark`), so it settles nothing; neither does a
    /// consumer's own persist nor a fusion completion, which carry no receipt.
    pub(crate) fn settle_backfill_discard_by_proof(&self, marker: &AckToken) -> bool {
        let Some(Checkpoint::Backfill(checkpoint)) = marker.1.checkpoint.as_ref() else {
            return false;
        };
        let scope = &checkpoint.scope;
        let Some(baseline) = self.walk_watermark(marker) else {
            return false;
        };
        let ledger = self.guard();
        let fence = ledger.fences.scope_fence(scope);
        if fence.excludes(marker)
            || ledger.fences.excludes_backfill_generation(scope, marker)
            || ledger
                .fences
                .fenced_backfill
                .get(scope)
                .is_some_and(|fenced| fenced.excludes(marker))
            || self.undelivered_watermark(scope) != baseline
        {
            return false;
        }
        let mut requests = self
            .loss
            .discard_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let current = requests
            .get(scope)
            .is_some_and(|request| request.segment == self.segment && request.fence == fence);
        if current {
            requests.remove(scope);
        }
        drop(requests);
        drop(ledger);
        current
    }

    /// Copy every outstanding request, leaving the map as it is. For teardown:
    /// `detach` sends these while no walk is left to answer for its own scope.
    ///
    /// A copy, not a drain, because `detach` runs outside writer order. A
    /// reset or account clear queued ahead of the copy must still find the
    /// request in its own turn and carry the loss as a durable purge mark; a
    /// drained request was invisible to it, reached the writer stale after it
    /// and was refused, and the next attachment resumed past the lost page. A
    /// consumer permit issued in that window likewise must still see the loss.
    /// The writer accepts a copy only while an equal entry stands
    /// (`backfill_discard_is_current`), so a copy whose request was settled or
    /// taken first is refused rather than deleting again.
    #[must_use]
    pub(crate) fn outstanding_backfill_discards(&self) -> Vec<BackfillDiscard> {
        self.loss
            .discard_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(scope, stamp)| BackfillDiscard::copy_of(scope, *stamp))
            .collect()
    }

    /// Copies of the requests that are CURRENT (this attachment, the scope's
    /// present fence), for the orchestrator's discard service while it waits
    /// for a stream subscriber. Read under the primary ledger guard, the order
    /// loss recording takes the two locks in. A stale request is left to the
    /// reset or clear that outdated it.
    #[must_use]
    pub(crate) fn current_backfill_discards(&self) -> Vec<BackfillDiscard> {
        let ledger = self.guard();
        let copies = self
            .loss
            .discard_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .filter(|(scope, stamp)| {
                stamp.segment == self.segment && stamp.fence == ledger.fences.scope_fence(scope)
            })
            .map(|(scope, stamp)| BackfillDiscard::copy_of(scope, *stamp))
            .collect();
        drop(ledger);
        copies
    }

    /// What a backfill walk that started under `walk_fence` may do about the
    /// scope's loss evidence: resume from the stored lane, delete through a
    /// request bound to the exact entry it observed, or replan.
    ///
    /// Read under the primary ledger guard. A request recorded under an older
    /// fence (a lineage begin the store refused raises the fence without
    /// deleting the rows the request condemned) is not `Clear`: its rows may
    /// still be there, so the walk keeps the conservative scratch replay, and
    /// its delete is bound to that observed entry under the walk's current
    /// fence, so a newer loss replacing it before the writer turn refuses it.
    pub(crate) fn backfill_loss_authority(
        &self,
        scope: &CursorScope,
        walk_fence: ScopeFence,
    ) -> LossAuthority {
        let ledger = self.guard();
        if ledger.fences.scope_fence(scope) != walk_fence {
            return LossAuthority::Replaced;
        }
        let stamp = self
            .loss
            .discard_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(scope)
            .copied();
        drop(ledger);
        match stamp {
            None => LossAuthority::Clear,
            Some(stamp) => LossAuthority::Condemned(BackfillDiscard {
                scope: scope.clone(),
                segment: self.segment,
                fence: walk_fence,
                expects: Some(stamp),
            }),
        }
    }

    /// Take every outstanding request. Production takes them only in the
    /// account clear's fence cut (`invalidate_account_taking_discards`), which
    /// calls this under the primary ledger guard.
    #[must_use]
    pub(crate) fn take_backfill_discards(&self) -> Vec<BackfillDiscard> {
        self.loss
            .discard_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain()
            .map(|(scope, stamp)| BackfillDiscard::copy_of(&scope, stamp))
            .collect()
    }

    /// Bind an orchestrator decision to the walk that observed the loss. Never
    /// resnapshot here: a reset may already have replaced that walk.
    /// Test-only: every production delete is bound to the request it answers
    /// for (`backfill_loss_authority`, `current_backfill_discards`).
    #[cfg(test)]
    pub(crate) fn backfill_discard_for_walk(
        &self,
        scope: &CursorScope,
        fence: ScopeFence,
    ) -> BackfillDiscard {
        BackfillDiscard {
            scope: scope.clone(),
            segment: self.segment,
            fence,
            expects: None,
        }
    }

    /// Check before any writer mutation or await. The writer serializes resets
    /// with deletion, and the segment also rejects a different attachment.
    ///
    /// A recorded copy must also still be in the request map. The fence and
    /// the entry are read under the primary ledger lock, the order loss
    /// recording takes them in, so a fence raised outside the writer turn
    /// cannot fall between the two reads.
    pub(crate) fn backfill_discard_is_current(&self, request: &BackfillDiscard) -> bool {
        if self.segment != request.segment {
            return false;
        }
        let ledger = self.guard();
        if ledger.fences.scope_fence(&request.scope) != request.fence {
            return false;
        }
        let current = request.expects.is_none_or(|expected| {
            self.loss
                .discard_requests
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .get(&request.scope)
                == Some(&expected)
        });
        drop(ledger);
        current
    }

    /// Whether no scope or account reset has closed since the walk stamped
    /// `stamp` started, and, for a backfill walk, no lost-page discard that
    /// replaced its attempt.
    pub(crate) fn walk_is_current(&self, stamp: &WalkStamp) -> bool {
        let ledger = self.guard();
        ledger.fences.scope_fence(&stamp.scope) == stamp.fence
            && stamp.backfill_floor.is_none_or(|floor| {
                ledger
                    .fences
                    .fenced_backfill
                    .get(&stamp.scope)
                    .is_none_or(|fence| *fence <= floor)
                    && stamp.lane_generation.is_none_or(|generation| {
                        ledger
                            .fences
                            .fenced_backfill_generations
                            .get(&(stamp.scope.clone(), generation))
                            .is_none_or(|fence| *fence <= floor)
                    })
            })
    }

    /// The scope fence and backfill floor a backfill walk starts under, read
    /// under ONE lock so no writer turn can fall between them.
    pub(crate) fn backfill_walk_start(&self, scope: &CursorScope) -> (ScopeFence, ScopeFence) {
        let ledger = self.guard();
        (
            ledger
                .fences
                .scope_fence(scope)
                .observed(ledger.fences.observation(scope).epoch),
            ScopeFence(ledger.mint.next, 0),
        )
    }

    /// The backfill floor as of now. The writer samples it at the end of a
    /// discard turn so a retry's own discard does not fence the retry, while
    /// any later discard still does.
    pub(crate) fn backfill_floor(&self) -> ScopeFence {
        ScopeFence(self.guard().mint.next, 0)
    }

    /// Close `scope`'s observation gate for rebaseline `attempt` and move its
    /// epoch, in the cut that publishes the attempt's Begin. Refused (false)
    /// when another attempt holds it.
    pub(crate) fn close_observation(&self, scope: &CursorScope, attempt: [u8; 16]) -> bool {
        let mut ledger = self.guard();
        let gate = ledger.fences.observations.entry(scope.clone()).or_default();
        if gate.closed.is_some_and(|held| held != attempt) {
            return false;
        }
        gate.closed = Some(attempt);
        gate.epoch += 1;
        true
    }

    /// Reopen `scope`'s gate under a fresh epoch, if `attempt` still holds it.
    /// Production reopens through `finish_rebaseline_complete` and
    /// `release_rebaseline_attempt`, which also settle the attempt's terminal.
    #[cfg(test)]
    pub(crate) fn reopen_observation(&self, scope: &CursorScope, attempt: [u8; 16]) {
        let mut ledger = self.guard();
        if let Some(gate) = ledger.fences.observations.get_mut(scope)
            && gate.closed == Some(attempt)
        {
            gate.closed = None;
            gate.epoch += 1;
        }
    }

    /// Send one rebaseline unit under the coverage guard, so who sends an
    /// attempt's End is decided in the same critical section as the fan-out
    /// (`RebaselineTerminal`). With `fence`, the scope fence and the current
    /// lineage must hold, as for any fenced send. A Begin that is sent opens
    /// the attempt's terminal. An End is refused unless that terminal is
    /// still open for its attempt: so the writer's complete End and the
    /// attempt's incomplete End can never both go out, whichever of a lost
    /// reply, a cancellation or a panic decides the order. An incomplete End
    /// closes the terminal; a complete End marks it completing only once it
    /// reached a receiver, so a complete End that reached nobody leaves the
    /// incomplete one available.
    ///
    /// The caller holds the delivery lock (delivery, then coverage) and `send`
    /// must not take delivery, coverage or writer locks. A panic inside `send`
    /// between two receivers' channel sends is not recovered: that part of the
    /// cohort may hold the unit and the terminal is left as it was.
    pub(crate) fn with_rebaseline_unit<R>(
        &self,
        scope: &CursorScope,
        fence: Option<ScopeFence>,
        unit: RebaselineUnit,
        send: impl FnOnce() -> Vec<R>,
    ) -> Option<Vec<R>> {
        let mut ledger = self.guard();
        if let Some(expected) = fence {
            if ledger.fences.scope_fence(scope) != expected {
                return None;
            }
            if ledger.admit_lineage(scope, &LineageClaim::Current).is_err() {
                return None;
            }
        }
        if !ledger.fences.admits_rebaseline_unit(scope, unit) {
            return None;
        }
        let reached = send();
        match unit {
            RebaselineUnit::Begin(attempt) => {
                // The ring took it even when no numbered receiver did.
                ledger.fences.terminals.insert(
                    scope.clone(),
                    RebaselineTerminal {
                        attempt,
                        completing: false,
                    },
                );
            }
            RebaselineUnit::End {
                complete: false, ..
            } => {
                ledger.fences.terminals.remove(scope);
            }
            RebaselineUnit::End { complete: true, .. } => {
                if !reached.is_empty()
                    && let Some(open) = ledger.fences.terminals.get_mut(scope)
                {
                    open.completing = true;
                }
            }
        }
        Some(reached)
    }

    /// Whether `unit` would be admitted now (`with_rebaseline_unit`'s
    /// terminal check, without the fence). The caller holds the delivery
    /// lock, under which every transition out of an open terminal is made,
    /// so the answer holds until its send.
    pub(crate) fn rebaseline_unit_admitted(
        &self,
        scope: &CursorScope,
        unit: RebaselineUnit,
    ) -> bool {
        self.guard().fences.admits_rebaseline_unit(scope, unit)
    }

    /// Whether `attempt` still holds `scope`'s open, non-completing terminal:
    /// its tagged pages may still go out. The caller holds the delivery lock.
    pub(crate) fn rebaseline_attempt_open(&self, scope: &CursorScope, attempt: [u8; 16]) -> bool {
        self.guard().fences.admits_rebaseline_unit(
            scope,
            RebaselineUnit::End {
                attempt,
                complete: false,
            },
        )
    }

    /// A topology cut installs a new discovery, and a consumer discards
    /// every staged rebaseline attempt at a marker of a new discovery: close
    /// every open terminal that is not completing, so neither End of those
    /// attempts (nor another tagged page) is sent after the marker. Each
    /// attempt's gate stays closed until the attempt releases it, as for any
    /// abandonment. A completing terminal is an End that reached a receiver
    /// before the marker and is left to the writer. The caller holds the
    /// delivery lock, under which every terminal transition is made.
    pub(crate) fn void_open_rebaseline_terminals(&self) {
        self.guard()
            .fences
            .terminals
            .retain(|_, open| open.completing);
    }

    /// The writer installed the rebased cursor of `attempt`'s complete End:
    /// close its terminal and reopen the scope's gate under a fresh epoch.
    pub(crate) fn finish_rebaseline_complete(&self, scope: &CursorScope, attempt: [u8; 16]) {
        let mut ledger = self.guard();
        if ledger
            .fences
            .terminals
            .get(scope)
            .is_some_and(|open| open.attempt == attempt)
        {
            ledger.fences.terminals.remove(scope);
        }
        if let Some(gate) = ledger.fences.observations.get_mut(scope)
            && gate.closed == Some(attempt)
        {
            gate.closed = None;
            gate.epoch += 1;
        }
    }

    /// The attempt is over on its side: close its terminal (if no End
    /// closed it) and reopen its gate (if it still holds it). Refused, and
    /// nothing changes, while its complete End is completing: the writer then
    /// owns the gate until the rebased cursor is installed. Answers whether
    /// it released. Called under the delivery lock
    /// (`ChangeDelivery::release_rebaseline_attempt`), as every transition
    /// out of an open terminal is.
    pub(crate) fn release_rebaseline_attempt(
        &self,
        scope: &CursorScope,
        attempt: [u8; 16],
    ) -> bool {
        let mut ledger = self.guard();
        match ledger.fences.terminals.get(scope) {
            Some(open) if open.attempt == attempt && open.completing => return false,
            Some(open) if open.attempt == attempt => {
                ledger.fences.terminals.remove(scope);
            }
            _ => {}
        }
        if let Some(gate) = ledger.fences.observations.get_mut(scope)
            && gate.closed == Some(attempt)
        {
            gate.closed = None;
            gate.epoch += 1;
        }
        true
    }

    /// Rank a freshly minted backfill publication for a send that WILL reach
    /// a numbered receiver. The caller holds the delivery lock under which it
    /// minted `id` and will send it, and calls this only when a numbered
    /// receiver is live under that lock, before the token is visible to
    /// anyone.
    ///
    /// The durably acknowledged backfill page count rests on this order, and
    /// the shape was settled against two alternatives that each need state the
    /// ledger cannot bound. A per-walk ordinal with a per-walk acknowledged
    /// watermark loses its basis when a saved receipt of an older walk commits
    /// after its live claim is gone, and keeping every walk's watermark grows
    /// without bound. Inferring missing pages from the loss ledger fails
    /// because that ledger counts disturbances (markers, unstamped folds,
    /// evictions), not pages. The rank instead reads the acknowledgement
    /// contract directly: an acknowledgement certifies every data publication
    /// before it in numbered-stream order, so a fresh commit of rank `n`
    /// vouches for every ranked page through `n`, whichever walk, scope or
    /// partition published it, and an older rank committing later vouches
    /// for nothing new. Support reading the counter sees what consumers have
    /// certified, which is what an Outlook-style deployment asks of it.
    ///
    /// A data page takes the next rank; a completion marker takes the current
    /// count and adds none. The counter advances only once the numbered
    /// enqueue happened ([`Self::numbered_send_reached`]), so a ranked mint
    /// whose fenced send is refused (nothing sent to anyone) leaves its rank
    /// to the next page. An observer-only send is minted unranked: it holds no
    /// place in the numbered stream.
    pub(crate) fn rank_numbered_send(&self, id: &mut AckToken) {
        if !self.minted_here(id) {
            return;
        }
        let Some(Checkpoint::Backfill(checkpoint)) = id.1.checkpoint.as_ref() else {
            return;
        };
        let completion =
            crate::backfill::marker::BackfillKey::decode(&checkpoint.partition).is_completion();
        let current = self.backfill_rank.load(Ordering::Relaxed);
        let rank = if completion { current } else { current + 1 };
        std::sync::Arc::make_mut(&mut id.1).page_rank = Some(rank);
    }

    /// A ranked backfill data page was enqueued to the numbered receivers:
    /// the count of pages in the numbered stream now includes it. Called
    /// under the same delivery lock, immediately after the enqueue and before
    /// any observer or telemetry sees the event, so no later mint can reuse a
    /// rank a receiver holds. A resend of an already ranked publication
    /// repeats its rank and moves nothing.
    pub(crate) fn numbered_send_reached(&self, id: &AckToken) {
        let Some(rank) = id.1.page_rank.filter(|_| self.minted_here(id)) else {
            return;
        };
        self.backfill_rank.fetch_max(rank, Ordering::Relaxed);
    }

    /// The delivery rank a backfill acknowledgement vouches through, for a
    /// receipt this ledger minted.
    pub(crate) fn page_rank(&self, id: &AckToken) -> Option<u64> {
        if !self.minted_here(id) || !matches!(id.1.checkpoint, Some(Checkpoint::Backfill(_))) {
            return None;
        }
        id.1.page_rank
    }

    /// Snapshot of one scope's undelivered counter. A walk compares two
    /// readings.
    #[must_use]
    pub fn undelivered_watermark(&self, scope: &CursorScope) -> UndeliveredMark {
        self.loss
            .undelivered
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(scope)
            .copied()
            .unwrap_or_else(Self::initial_undelivered_mark)
    }

    pub(crate) async fn fence_moved(&self, scope: &CursorScope, fence: ScopeFence) {
        loop {
            let wake = self.capacity.notified();
            if self.scope_fence(scope) != fence {
                return;
            }
            wake.await;
        }
    }

    /// Wake anything parked on backfill capacity.
    pub(crate) fn wake_capacity(&self) {
        self.capacity.notify_waiters();
    }

    /// Release the boundary registration of an acknowledged publication.
    ///
    /// Identified by PUBLICATION, never by checkpoint value: equal checkpoint
    /// values legitimately describe different publications (a backfill page
    /// that materialised nothing repeats its predecessor's bytes; fusion emits
    /// the final checkpoint on both the last batch and `Done`), so a
    /// value search can release a boundary belonging to a different, still
    /// in-flight publication.
    pub(crate) fn acknowledge_publication(&self, id: AckToken) {
        {
            let mut ledger = self.guard();
            ledger.ring.acknowledge(&id);
        }
        self.wake_capacity();
    }

    /// Release the boundary registration of a publication that will never
    /// produce a durable checkpoint, and carry its DEBT forward.
    ///
    /// What it proved CLEAN does not travel - `debt_only` sees to that - but the
    /// obligations must, and an earlier revision deleted the claim outright on
    /// the reasoning that the batch reached nobody so nothing it proved was
    /// consumed. That reasoning missed where the claim's contents come from: a
    /// registration ABSORBS whatever debt earlier abandonments left carried, so
    /// deleting this claim destroys obligations rescued from publications that
    /// have nothing to do with this one. A later reset then finds neither a
    /// boundary nor carried debt, and the obligation is simply gone. Re-raising
    /// an obligation is idempotent; losing one is not.
    pub(crate) fn retire_publication(&self, id: AckToken) {
        self.abandon(std::iter::once(id));
    }

    /// The acknowledgement fence this scope's last durable reset installed, or
    /// `0` if it has never been reset.
    ///
    /// A producer that parks - on the bound, or waiting for a subscriber - and
    /// then resumes has to be able to ask whether the incarnation it read its
    /// page from is still the live one. Scope resets, provider deletion and
    /// account resets all move it when they revoke the producer's ownership.
    #[must_use]
    pub fn scope_fence(&self, scope: &CursorScope) -> ScopeFence {
        let ledger = self.guard();
        ledger
            .fences
            .scope_fence(scope)
            .observed(ledger.fences.observation(scope).epoch)
    }

    pub(crate) fn observation_is_current(&self, scope: &CursorScope, fence: ScopeFence) -> bool {
        let ledger = self.guard();
        ledger.fences.scope_fence(scope) == fence && ledger.fences.admits_observation(scope, fence)
    }

    /// Run a synchronous send while the expected producer fence still holds.
    /// A supplied backfill receipt must also remain registered and survive
    /// discard. Change-lane receipts are not supplied: supersession may fold them.
    /// The caller must already hold delivery membership and must not acquire
    /// delivery, coverage or writer locks inside `send`.
    pub(crate) fn with_scope_fence<T>(
        &self,
        scope: &CursorScope,
        expected: ScopeFence,
        publication: Option<&AckToken>,
        lineage: &LineageClaim,
        observed: bool,
        send: impl FnOnce() -> T,
    ) -> Option<T> {
        let ledger = self.guard();
        if ledger.fences.scope_fence(scope) != expected {
            return None;
        }
        // A non-live observation (a backfill page or marker, a repair hint)
        // is also refused across a rebaseline attempt (`ObservationGate`).
        if observed && !ledger.fences.admits_observation(scope, expected) {
            return None;
        }
        // A checkpoint-free announcing page has no registration to have been
        // refused at, so the send itself is admitted against the lineage. A
        // registered page is admitted twice; the second answer is the same
        // unless a begin closed in between, which is exactly when it must stop.
        if ledger.admit_lineage(scope, lineage).is_err() {
            return None;
        }
        if let Some(id) = publication {
            let entry = ledger
                .ring
                .boundaries
                .iter()
                .find(|entry| entry.id == *id)?;
            if matches!(entry.stream, PublicationStream::Backfill(..))
                && (ledger.fences.excludes_backfill_generation(scope, id)
                    || ledger
                        .fences
                        .fenced_backfill
                        .get(scope)
                        .is_some_and(|fence| fence.excludes(id)))
            {
                return None;
            }
        }
        let result = send();
        drop(ledger);
        Some(result)
    }

    /// Best-effort boundary release for a caller that holds only a checkpoint
    /// value - the public [`crate::SyncControl::record_checkpoint`] hook. Every
    /// engine-internal path uses [`PendingCoverage::acknowledge_publication`],
    /// which cannot mistake one publication for another.
    pub(crate) fn acknowledge_checkpoint(&self, checkpoint: &Checkpoint) {
        let mut ledger = self.guard();
        if let Some(index) = ledger
            .ring
            .boundaries
            .iter()
            .position(|entry| entry.checkpoint == *checkpoint)
        {
            ledger.ring.boundaries.remove(index);
        }
        drop(ledger);
        self.wake_capacity();
    }

    /// Retire one lane while the writer holds its retirement admission closed.
    pub(crate) fn retire_lane_publications(
        &self,
        scope: &CursorScope,
        lane: crate::PurgeLane,
    ) -> CoverageClaim {
        let kind = match lane {
            crate::PurgeLane::Backfill => PublicationStreamKind::Backfill,
            crate::PurgeLane::Change => PublicationStreamKind::Change,
        };
        self.invalidate_in(scope, Some(kind), None, lane == crate::PurgeLane::Backfill)
    }

    /// Retire every checkpoint publication for one scope, fence late
    /// acknowledgements of them, and return the debt that must survive the
    /// invalidation - as ONE operation under the ledger lock.
    ///
    /// Atomicity is the point. Snapshotting the debt, awaiting the store
    /// deletes, and retiring afterwards leaves a window in which a still-running
    /// scope registers a further publication: the later retirement drops it, but
    /// its debt was never in the snapshot the writer persisted, so the coverage
    /// obligation is lost silently. The writer therefore calls this BEFORE its
    /// first await and persists what it returns.
    ///
    /// Retiring the entries is also what returns their BACKFILL CAPACITY, the
    /// pages each one subsumed included - so a reset frees the stream wherever it
    /// runs, on both of its passes, with nothing to remember at the call site
    /// and no window between retiring a publication and releasing its capacity.
    pub(crate) fn invalidate_scope(&self, scope: &CursorScope) -> CoverageClaim {
        self.invalidate_in(scope, None, None, false)
    }

    /// [`Self::invalidate_scope`] for a scope deletion, which also settles the
    /// scope's discard request under the same lock that raises the fence. The
    /// deletion owes its own backfill purge, so the request has nothing left
    /// to ask; left in the map it would be stale but still taken, by scope, by
    /// a later restart or failed account clear, which would then owe a purge
    /// against the replacement walk's rows. A loss recorded after the raise is
    /// current and stays.
    pub(crate) fn invalidate_scope_deleting(&self, scope: &CursorScope) -> CoverageClaim {
        self.invalidate_in(scope, None, None, true)
    }

    /// The BACKFILL half of the same operation: retire and fence only this
    /// scope's backfill publications, leaving its live-stream ones acknowledgeable.
    ///
    /// For the discard that follows a walk which lost pages. That discard is
    /// about backfill ROWS, and fencing the whole scope made it refuse a
    /// replacement consumer's acknowledgement of live batches it had genuinely
    /// received - an `Unknown` no retry can ever satisfy, after which the live
    /// cursor advances past changes nothing replayed. The reset keeps the full
    /// scope-wide fence, because a reset really does invalidate every stream's
    /// durable rows.
    /// `through` bounds it in TIME as well: only publications at or below that
    /// id are retired and fenced. The ack path passes the refused marker's own
    /// id, which is the newest id its attempt ever minted, so a delayed
    /// acknowledgement of an old walk's marker cannot retire the pages of the
    /// retry already in flight - re-work and a stream of unanswerable refusals,
    /// on a walk that has done nothing wrong. The orchestrator's own discard
    /// passes `None`, because it runs before the retry mints anything.
    pub(crate) fn invalidate_scope_backfill(
        &self,
        scope: &CursorScope,
        through: Option<OwnPublication>,
    ) -> CoverageClaim {
        self.invalidate_in(scope, Some(PublicationStreamKind::Backfill), through, false)
    }

    /// Has this scope minted a BACKFILL publication above `ceiling`?
    ///
    /// The question a ceilinged discard has to ask before it deletes rows.
    /// `invalidate_scope_backfill`'s bound stops the RETIREMENT at the refused
    /// marker. Within the same lane generation the store has no publication
    /// order, so a delayed acknowledgement of an old walk's marker could
    /// delete rows a later attempt earned, including durable completion. Answered
    /// from `last_backfill_mint` rather than from the live entries, because the
    /// later attempt's own publications are gone the moment they are
    /// acknowledged, which is exactly the case that has rows worth protecting.
    pub(crate) fn backfill_minted_after(
        &self,
        scope: &CursorScope,
        ceiling: OwnPublication,
    ) -> bool {
        let number = self.own_number(ceiling);
        self.guard()
            .last_backfill_mint
            .get(&(scope.clone(), ceiling.generation))
            .is_some_and(|mint| *mint > number)
    }

    /// Retire the final discard window and settle its request under the same
    /// lock used by publication loss recording. A concurrent new loss must
    /// survive even when it lands before the writer next yields.
    pub(crate) fn finish_backfill_discard(
        &self,
        scope: &CursorScope,
        through: Option<OwnPublication>,
        succeeded: bool,
    ) -> CoverageClaim {
        self.invalidate_in(
            scope,
            Some(PublicationStreamKind::Backfill),
            through,
            through.is_none() && succeeded,
        )
    }

    fn invalidate_in(
        &self,
        scope: &CursorScope,
        stream_kind: Option<PublicationStreamKind>,
        through: Option<OwnPublication>,
        settle_discard: bool,
    ) -> CoverageClaim {
        let mut ledger = self.guard();
        let carried =
            self.invalidate_held(&mut ledger, scope, stream_kind, through, settle_discard);
        drop(ledger);
        self.wake_capacity();
        carried
    }

    /// The body of [`Self::invalidate_in`] under a guard the caller holds. The
    /// caller wakes capacity after releasing it.
    fn invalidate_held(
        &self,
        ledger: &mut Ledger,
        scope: &CursorScope,
        stream_kind: Option<PublicationStreamKind>,
        through: Option<OwnPublication>,
        settle_discard: bool,
    ) -> CoverageClaim {
        let limit = through.map(|ceiling| self.own_number(ceiling));
        let generation = through.and_then(|ceiling| ceiling.generation);
        let mut ids: Vec<AckToken> = Vec::new();
        // Removing the ENTRY is what frees the capacity - including the pages it
        // subsumed, which is the whole reason the charge lives on the entry
        // rather than in a list of ids somebody has to remember to extend. The
        // ids collected here are for the CLAIMS and their debt, which is a
        // different question with a different answer.
        ledger.ring.boundaries.retain(|entry| {
            if entry.stream.belongs_to(scope)
                && stream_kind.is_none_or(|kind| entry.stream.kind() == kind)
                // The ceiling bounds the RETIREMENT, not only the fence. Fencing
                // an old attempt while retiring the whole scope's entries takes
                // the retry's pages with it: they lose their charge, so the bound
                // stops binding for as many pages as it holds, and the retry's own
                // registered marker loses the walk watermark tagged on it - after
                // which its acknowledgement reads `None`, is refused as
                // `WalkNotWhole`, and runs a second discard over rows the consumer
                // had already answered for.
                //
                // A survivor ABOVE the ceiling that subsumed ids below it keeps
                // them: they are folded into a live entry of the newer attempt,
                // and splitting that entry to retire half of it would be a second
                // rule with no second benefit - the retry re-publishes those
                // windows anyway.
                // Every ring entry was minted here, and so was the ceiling
                // (`OwnPublication`), so the numbers share one order.
                && limit.is_none_or(|ceiling| entry.id.0 <= ceiling)
                && through.is_none_or(|ceiling| entry.id.1.claim.lane_generation == ceiling.generation)
            {
                ids.push(entry.id.clone());
                ids.extend(entry.subsumed.iter().map(|page| page.id.clone()));
                false
            } else {
                true
            }
        });
        let mut carried = CoverageClaim {
            lane_generation: None,
            reports: Default::default(),
            generation: crate::cursor::PendingCoverage::initial_generation(),
        };
        for id in &ids {
            if let Some(publication) = ledger.claims.pending.remove(id) {
                carried.absorb(publication.claim.clone().debt_only());
            }
        }
        // Also take this scope's share of the CARRY-FORWARD slot.
        //
        // Debt rescued from a publication nobody could acknowledge lives there rather than on any boundary, waiting
        // for the next publication anyone can acknowledge. A reset that looked
        // only at boundary-associated claims walked straight past it, and if no
        // later publication ever arrives on that scope (a reset that preserves
        // the backfill rows, then a detach) the obligation existed only in this
        // volatile slot and was gone. The reset is the writer's one durable
        // transition for the scope, so it has to be where that debt lands.
        if let Some(pending) = ledger.claims.carried.take() {
            let (mine, theirs) = pending
                .reports
                .partition(|report| report.domain.scope == *scope);
            for report in mine {
                carried.absorb(CoverageClaim {
                    lane_generation: None,
                    reports: vec![report].into(),
                    generation: pending.generation,
                });
            }
            if !theirs.is_empty() {
                ledger.claims.carried = Some(CoverageClaim {
                    lane_generation: None,
                    reports: theirs,
                    generation: pending.generation,
                });
            }
        }
        // The fence is an EXCLUSIVE bound, so a bounded invalidation fences one
        // past the ceiling: everything the old attempt minted, and nothing the
        // retry will.
        let watermark = limit.map_or_else(|| self.burn_fence(ledger), ScopeFence::after_number);
        match stream_kind {
            // No narrowing: the whole scope is invalidated, every stream with it.
            None | Some(PublicationStreamKind::Other) => {
                ledger.fences.raise_scope(scope, watermark);
            }
            Some(PublicationStreamKind::Change) => {
                ledger.fences.fenced_change.insert(scope.clone(), watermark);
                ledger.fences.establishments.clear(scope);
            }
            Some(PublicationStreamKind::Backfill) => {
                if let Some(generation) = generation {
                    let fence = ledger
                        .fences
                        .fenced_backfill_generations
                        .entry((scope.clone(), generation))
                        .or_insert(watermark);
                    *fence = (*fence).max(watermark);
                } else {
                    ledger.fences.raise_backfill(scope, watermark);
                }
            }
        }
        if through.is_none() {
            let keep = |stream: &PublicationStream| {
                !stream.belongs_to(scope) || stream_kind.is_some_and(|kind| stream.kind() != kind)
            };
            ledger
                .claims
                .persisted
                .retain(|(stream, _), _| keep(stream));
            ledger.claims.folded.retain(|(stream, _), _| keep(stream));
            if stream_kind.is_none_or(|kind| kind == PublicationStreamKind::Backfill) {
                ledger.last_backfill_mint.retain(|(key, _), _| key != scope);
                ledger
                    .fences
                    .fenced_backfill_generations
                    .retain(|(key, _), _| key != scope);
            }
        }
        if settle_discard {
            self.take_backfill_discard(scope);
        }
        carried
    }

    #[must_use]
    pub fn pending_checkpoints(&self) -> usize {
        self.guard().ring.boundaries.len()
    }

    /// How many superseded publications the outstanding entries are still
    /// holding on to. Observability; used by tests.
    ///
    /// Only the backfill stream inherits a charge, so a non-zero reading on an
    /// account doing nothing but live changes is the unbounded-history defect.
    /// On the backfill stream it is bounded by how many pages one partition
    /// publishes while the consumer reads without acknowledging, not by the stream
    /// capacity - see [`BoundaryEntry::subsumed`].
    #[must_use]
    pub fn retained_history(&self) -> usize {
        self.guard()
            .ring
            .boundaries
            .iter()
            .map(|entry| entry.subsumed.len())
            .sum()
    }

    /// Fold `superseded` into `survivor` and drop the superseded entry.
    ///
    /// Removing the older claim WITHOUT folding it is how partition A's
    /// obligations get discarded while the engine believes B accounted for
    /// them. `register` performs this inline for the checkpoint stream; this is
    /// the standalone form.
    ///
    /// Folds only within one publication stream at one lane generation, the
    /// rule registration's own fold applies; any other pair is left as it was.
    ///
    /// Live evidence only: this cannot revise a survivor receipt already
    /// handed to a consumer, so acknowledging the survivor after a restart
    /// replays the receipt as published, without this later fold. Durable
    /// supersession must use `register`'s fold, which happens before the
    /// survivor's receipt is frozen.
    ///
    /// Nor does it record the fold the way registration does (no folded
    /// watermark), so the superseded id is answered differently afterwards:
    /// [`PendingCoverage::claim`] reports it `Unknown`, while the engine's
    /// typed acknowledgement path falls back to its own receipt and applies
    /// that claim again, in this process as after a restart. Ingesting the
    /// same reports twice is redundant rather than lossy.
    // A receipt already saved in an external transaction cannot be changed by
    // this registry; mutating shared memory would only fix same-process
    // clones, not saved bytes. Making this fold durable would need a durable
    // evidence owner and a new acknowledgement contract, which were refused
    // (see `BoundaryEntry::subsumed`).
    pub fn supersede(&self, superseded: AckToken, survivor: AckToken) {
        if superseded.1.account != self.account || survivor.1.account != self.account {
            return;
        }
        let mut ledger = self.guard();
        let Some(old) = ledger.claims.pending.remove(&superseded) else {
            return;
        };
        if let Some(new) = ledger.claims.pending.get_mut(&survivor) {
            // The lane rule automatic registration applies: the same
            // publication stream AND lane generation. Sibling backfill
            // partitions at one generation are different streams, and folding
            // one into the other would move a live claim's evidence onto a
            // partition whose frozen receipts and boundary registration never
            // carried it. Two repair publications share the `Repair` stream
            // and still fold.
            if new.stream == old.stream && new.claim.lane_generation == old.claim.lane_generation {
                new.claim.absorb(old.claim);
            } else {
                ledger.claims.pending.insert(superseded, old);
            }
        } else {
            // The survivor is gone or already persisted, so folding has nowhere
            // to land. Put the claim back rather than dropping it on the floor.
            ledger.claims.pending.insert(superseded, old);
        }
    }

    /// Resolve an acknowledgement of a CHECKPOINT publication.
    ///
    /// The checkpoint names the stream, so an id belonging to a repair
    /// publication - or to a different stream entirely - resolves to `Unknown`
    /// rather than consuming a claim it does not name.
    ///
    /// Test door: the writer resolves through
    /// [`Self::claim_checkpoint_unless_void`], which is this plus the
    /// establishment-window verdict under the same guard.
    #[cfg(test)]
    pub(crate) fn claim_checkpoint(&self, id: AckToken, checkpoint: &Checkpoint) -> ClaimLookup {
        if !self.receipt_binds(&id, checkpoint) {
            return ClaimLookup::Unknown;
        }
        self.claim_in(id, &PublicationStream::of(checkpoint))
    }

    /// Whether a receipt names exactly `checkpoint`, issued for this ledger's
    /// account: the binding an acknowledgement must pass before anything is
    /// claimed or retired on its strength. A receipt of another lane, another
    /// position or another account names some other publication, possibly a
    /// live one, so it is evidence about the caller.
    ///
    /// It does not prove the receipt was minted by THIS ledger; see
    /// [`PendingCoverage::minted_here`] for that question.
    #[must_use]
    pub(crate) fn receipt_binds(&self, id: &AckToken, checkpoint: &Checkpoint) -> bool {
        id.1.account == self.account && id.1.checkpoint.as_ref() == Some(checkpoint)
    }

    /// Resolve an acknowledgement of a REPAIR publication.
    ///
    /// A checkpoint publication's id resolves to `Unknown` here. That is the
    /// whole point: consuming it would let the later, real `ack`
    /// short-circuit as already persisted and make the engine announce a
    /// durable boundary the store never wrote.
    pub(crate) fn claim_repair(&self, id: AckToken) -> ClaimLookup {
        self.claim_in(id, &PublicationStream::Repair)
    }

    /// [`Self::claim_checkpoint`] for the writer's change acknowledgement,
    /// with the establishment-window verdict taken under the SAME guard as the
    /// lookup: `None` when the publication is a change publication of this
    /// ledger that a delivery disturbance voided (`cursor::establishment`).
    ///
    /// One transition rather than a void check followed by a lookup. Between
    /// two guards a disturbance can retire the live claim, sending the lookup
    /// down the receipt fallback to answer a void publication as if it were
    /// an ordinary one. The void verdict is asked before the fence and the
    /// claims, as the separate check was, so no persisted watermark can answer
    /// it `AlreadyPersisted`.
    ///
    /// `admitted_whole` is the verdict taken when the consumer submitted the
    /// acknowledgement (`AckRequest::admitted_whole`): a publication that was
    /// not void then is not refused for a disturbance since. The disturbance
    /// still retired its claim, so the lookup answers it from the receipt or
    /// the folded watermark. The writer confirms a replay only after
    /// checking the lane generation and retirement admission.
    pub(crate) fn claim_checkpoint_unless_void(
        &self,
        id: AckToken,
        checkpoint: &Checkpoint,
        admitted_whole: bool,
    ) -> Option<ClaimLookup> {
        if !self.receipt_binds(&id, checkpoint) {
            return Some(ClaimLookup::Unknown);
        }
        let void = if admitted_whole {
            VoidCheck::Admitted
        } else {
            VoidCheck::Refuse
        };
        self.claim_resolved(id, &PublicationStream::of(checkpoint), void)
    }

    fn claim_in(&self, id: AckToken, stream: &PublicationStream) -> ClaimLookup {
        self.claim_resolved(id, stream, VoidCheck::Ignore)
            .unwrap_or(ClaimLookup::Unknown)
    }

    fn claim_resolved(
        &self,
        id: AckToken,
        stream: &PublicationStream,
        void_check: VoidCheck,
    ) -> Option<ClaimLookup> {
        // Check before numeric identity, live claims, or replay fallback. Process
        // restarts can reuse numeric segments; account identity is durable.
        if id.1.account != self.account {
            return Some(ClaimLookup::Unknown);
        }
        let mut ledger = self.guard();
        let void_scope = match (void_check, id.1.checkpoint.as_ref()) {
            (VoidCheck::Refuse | VoidCheck::Admitted, Some(Checkpoint::Change(cursor)))
                if self.minted_here(&id)
                    && ledger.fences.establishments.void(&cursor.scope, id.0) =>
            {
                Some(cursor.scope.clone())
            }
            _ => None,
        };
        if void_scope.is_some() && void_check == VoidCheck::Refuse {
            return None;
        }
        Some(self.claim_locked(&mut ledger, id, stream))
    }

    fn claim_locked(
        &self,
        ledger: &mut std::sync::MutexGuard<'_, Ledger>,
        id: AckToken,
        stream: &PublicationStream,
    ) -> ClaimLookup {
        // The fence is checked before the live claims, not only after them: a
        // publication registered DURING a scope reset's store deletes is still
        // live in `claims`, and applying it would re-create the cursor row the
        // reset deleted to force re-establishment. The fence is an exclusive
        // bound - it holds the mint counter, whose current value is the id the
        // next, post-reset publication will take.
        let fenced_out = stream.scope().is_some_and(|scope| {
            let scope_wide = ledger.fences.fenced.get(scope).is_some_and(|watermark| {
                watermark.excludes(&id) || (watermark.is_raised() && !self.minted_here(&id))
            });
            let stream_wide = stream.kind() == PublicationStreamKind::Backfill
                && (ledger.fences.excludes_backfill_generation(scope, &id)
                    || ledger
                        .fences
                        .fenced_backfill
                        .get(scope)
                        .is_some_and(|watermark| {
                            watermark.excludes(&id)
                                || (watermark.is_raised() && !self.minted_here(&id))
                        }));
            let account_wide = ledger.fences.fenced_account.excludes(&id)
                || (ledger.fences.fenced_account.is_raised() && !self.minted_here(&id));
            let change_wide = stream.kind() == PublicationStreamKind::Change
                && ledger
                    .fences
                    .fenced_change
                    .get(scope)
                    .is_some_and(|watermark| watermark.excludes(&id) || !self.minted_here(&id));
            account_wide || scope_wide || stream_wide || change_wide
        });
        if fenced_out {
            // Nothing is dropped here: `invalidate_scope` runs twice around the
            // deletes and has already retired these publications and carried
            // their degraded debt into the persisted ledger. This arm only
            // refuses the acknowledgement. That carry reaches only THIS
            // attachment's claims; a prior attachment's receipt refused here
            // has its debt imported by the writer (`receipt_debt`), which
            // still writes no position from it.
            return ClaimLookup::Unknown;
        }
        match ledger.claims.pending.get(&id) {
            Some(publication) if publication.stream == *stream => {
                let publication = ledger
                    .claims
                    .pending
                    .remove(&id)
                    .unwrap_or_else(|| unreachable!("checked present under the same lock"));
                ClaimLookup::Apply(publication.claim)
            }
            // Live, but in another stream. Leave it alone; the acknowledgement
            // that really names it can still arrive.
            Some(_) => ClaimLookup::Unknown,
            None => {
                // Both watermarks below hold ids THIS ledger minted, and both are
                // compared by raw id - whose high bits are the minting instance's
                // segment. A publication minted by a PRIOR attachment carries a
                // lower segment, so it sits under every watermark this attachment
                // has moved, and a replayed acknowledgement was answered
                // `AlreadyPersisted` the moment this attachment had persisted
                // anything at all on that stream. That is a durable boundary
                // announced for a write this attachment never made: the replay's
                // purpose is to reach the receipt fallback below, which hands the
                // writer the receipt's debt (the writer persists that and withholds
                // the position). Segments are not a time order across instances,
                // so the only honest reading of a foreign id is "no watermark of
                // mine describes it".
                let mine = self.minted_here(&id);
                let key = (stream.clone(), id.1.claim.lane_generation);
                if mine
                    && ledger
                        .claims
                        .persisted
                        .get(&key)
                        .is_some_and(|watermark| *watermark >= id)
                {
                    ClaimLookup::AlreadyPersisted
                } else if ledger
                    .claims
                    .folded
                    .get(&key)
                    .is_some_and(|watermark| mine && *watermark >= id)
                {
                    // Superseded, and its coverage moved to a successor that is
                    // still outstanding. The BOUNDARY is real - the consumer
                    // reached it - so the checkpoint persists. Its proof stays
                    // with the successor: applying it here as well would ingest
                    // it twice. Its DEBT does not: this acknowledgement commits
                    // a position past every obligation in its prefix, and the
                    // successor holding them may never be acknowledged (a crash
                    // or detach after this ack, or a successor whose send lost a
                    // race with delivery close and was retired). Committing the
                    // position without the debt resumes the next attachment
                    // past an object nobody recorded as missing, which an
                    // enterprise user experiences as a message that never
                    // arrives. The receipt was frozen after folding, so it holds
                    // exactly this prefix's evidence; `Folded` admits it without
                    // overwriting a newer open entry's repair binding.
                    ClaimLookup::Folded(receipt_debt(&id))
                } else if
                // The receipt fallback. Its holders are numbered receivers
                // (a registration retired by a close race or a restart) and
                // foreign receipts the writer withholds. A send that reached
                // no numbered receiver hands its token to nobody: the observer
                // ring copy is stripped (`SubscriberState::broadcast`), so
                // this arm cannot certify a page only an observer saw.
                id
                    .1
                    .checkpoint
                    .as_ref()
                    .is_some_and(|saved| PublicationStream::of(saved) == *stream)
                    || (*stream == PublicationStream::Repair && id.1.checkpoint.is_none())
                {
                    match &id.1.replay {
                        Some(reports) => ClaimLookup::Replay(reports.clone()),
                        None => ClaimLookup::Apply(id.1.claim.clone()),
                    }
                } else {
                    ClaimLookup::Unknown
                }
            }
        }
    }

    /// Record that a publication's store write LANDED.
    ///
    /// Called after the write, not before it, so a retried acknowledgement of a
    /// write that failed reports `Unknown` - honestly refusing - rather than
    /// `AlreadyPersisted`, which would make the engine announce a durable
    /// boundary that does not exist.
    ///
    /// Reports whether the row confirmed the window and the backfill lane
    /// generation under which the scope's completion
    /// marker may now be written, when this landing confirmed an inventory
    /// fusion's establishment window whose walk authorized completion (see
    /// [`Self::authorize_establishment_completion`]).
    pub(crate) fn settle_checkpoint(
        &self,
        id: AckToken,
        checkpoint: &Checkpoint,
    ) -> (bool, Option<crate::LaneGeneration>) {
        self.settle_in(id, PublicationStream::of(checkpoint))
    }

    /// Record that a repair publication was durably applied.
    pub(crate) fn settle_repair(&self, id: AckToken) {
        self.settle_in(id, PublicationStream::Repair);
    }

    fn settle_in(
        &self,
        id: AckToken,
        stream: PublicationStream,
    ) -> (bool, Option<crate::LaneGeneration>) {
        // The watermark orders ids THIS ledger minted. A foreign receipt (an
        // earlier attachment or process) has no place in that order - its
        // segment can sit below, at or above this ledger's - so letting it
        // raise the mark would answer a later local retry `AlreadyPersisted`
        // for a write that never landed. `claim_in` reads the mark only for
        // ids minted here; this keeps foreign ids from writing it either.
        if id.1.account != self.account || !self.minted_here(&id) {
            return (false, None);
        }
        let mut ledger = self.guard();
        // A change row landing is what confirms an establishment window (or,
        // for a publication a disturbance voided while its write was pending,
        // what keeps a retry of it answered durable).
        let completion = match &stream {
            PublicationStream::Change(scope) => ledger.fences.establishments.committed(scope, id.0),
            _ => (false, None),
        };
        let watermark = ledger
            .claims
            .persisted
            .entry((stream, id.1.claim.lane_generation))
            .or_insert(id.clone());
        if *watermark < id {
            *watermark = id;
        }
        completion
    }

    /// Kind-agnostic lookup, retained for callers that already know which stream
    /// an id belongs to. Engine acknowledgement paths use
    /// [`PendingCoverage::claim_checkpoint`] or
    /// [`PendingCoverage::claim_repair`], which refuse an id from the wrong
    /// stream instead of consuming it.
    ///
    /// Documented foot-gun, kept on purpose: no engine path reaches this, and
    /// none should. It is published, so it is not removable, and an audit that
    /// finds it unreachable has found the intended state rather than dead
    /// code. The same standing applies to
    /// [`crate::SyncControl::record_checkpoint`], which identifies a
    /// publication by checkpoint VALUE where equal values are routinely
    /// different publications. Both stay; every engine path uses the
    /// stream-checked, publication-identified forms.
    pub fn claim(&self, id: AckToken) -> ClaimLookup {
        let stream = self
            .guard()
            .claims
            .pending
            .get(&id)
            .map(|p| p.stream.clone());
        match stream {
            Some(stream) => self.claim_in(id, &stream),
            None => ClaimLookup::Unknown,
        }
    }

    /// Abandon publications whose batches were lost, preserving the DEBT they
    /// carried for the next publication that can be acknowledged.
    ///
    /// See [`CoverageClaim::debt_only`] for why only the debt travels.
    pub(crate) fn abandon<I>(&self, ids: I)
    where
        I: IntoIterator<Item = AckToken>,
    {
        {
            let mut ledger = self.guard();
            for id in ids {
                if let Some(publication) = ledger.claims.pending.remove(&id) {
                    let debt = publication.claim.debt_only();
                    carry_forward(&mut ledger.claims.carried, debt);
                }
                ledger.ring.acknowledge(&id);
            }
        }
        self.wake_capacity();
    }

    /// Drop a publication that can never be acknowledged: it reached no real
    /// subscriber, its subscriber departed, or the account detached.
    ///
    /// Releases the boundary and carries debt, just like `retire_publication`.
    /// A lost delivery must not erase obligations from an earlier publication.
    /// Acknowledgement and claim folding remain separate: releasing capacity
    /// does not prove a checkpoint durable, and folding debt does not settle
    /// delivery. SyncControl owns generation-specific quiescence notifications;
    /// ledger-only callers must arrange that notification through their control.
    pub fn retire(&self, id: AckToken) {
        self.abandon(std::iter::once(id));
    }

    #[must_use]
    pub fn outstanding(&self) -> usize {
        self.guard().claims.pending.len()
    }
}

/// Note one receiver's read of a page, reporting whether it was new.
///
/// A `Vec` and a linear scan: the list holds one entry per numbered receiver that
/// has read this page, and an account with more than a handful of live change
/// subscribers is not a shape this engine has.
fn record_reader(
    readers: &mut Vec<crate::delivery::ReceiverSequence>,
    receiver_seq: crate::delivery::ReceiverSequence,
) -> bool {
    if readers.contains(&receiver_seq) {
        return false;
    }
    readers.push(receiver_seq);
    true
}

/// The debt a receipt holds, one ledger per report, in either representation:
/// a live token carries its claim, a decoded one its normalized replay. Read
/// for a folded publication's prefix and for a prior attachment's receipt the
/// lookup refused behind a fence. Proof a replay carries is never read from
/// these: both callers admit entries only.
pub(crate) fn receipt_debt(id: &AckToken) -> Vec<super::DebtLedger> {
    match &id.1.replay {
        Some(reports) => reports.clone(),
        None => {
            id.1.claim
                .reports
                .iter()
                .map(|stamped| {
                    let mut debt = super::DebtLedger::default();
                    debt.ingest_stamped_debt(stamped, 0);
                    debt
                })
                .collect()
        }
    }
}

fn carry_forward(carried: &mut Option<CoverageClaim>, claim: CoverageClaim) {
    if claim.is_empty() {
        return;
    }
    match carried.as_mut() {
        Some(existing) => existing.absorb(claim),
        None => *carried = Some(claim),
    }
}

#[cfg(test)]
mod tests {
    // Isolate the receipt fence from boundary retirement: a retained boundary
    // must not let the callback run when its receipt is excluded.
    #[test]
    fn a_retained_backfill_boundary_cannot_cross_the_send_fence() {
        let pending = PendingCoverage::new();
        let scope = CursorScope::Account;
        let fence = pending.scope_fence(&scope);
        let id = pending.register(
            backfill_checkpoint(b"page"),
            CoverageClaim {
                lane_generation: None,
                reports: Default::default(),
                generation: pending.next_generation(),
            },
        );
        pending
            .guard()
            .fences
            .fenced_backfill
            .insert(scope.clone(), super::ScopeFence::after_number(id.0));
        assert_eq!(pending.scope_fence(&scope), fence);
        assert_eq!(pending.pending_checkpoints(), 1);
        let sent = std::cell::Cell::new(false);
        assert_eq!(
            pending.with_scope_fence(
                &scope,
                fence,
                Some(&id),
                &super::LineageClaim::Unchecked,
                false,
                || sent.set(true)
            ),
            None
        );
        assert!(!sent.get(), "excluded receipt must never reach broadcast");
    }

    #[test]
    fn a_ledger_cannot_share_receiver_numbers_between_delivery_gates() {
        let ledger = super::PendingCoverage::new();
        let first = std::sync::Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(1));
        let second = std::sync::Arc::new(crate::delivery::ChangeDelivery::with_ring_capacity(1));
        assert!(ledger.bind_delivery(&first));
        assert!(ledger.bind_delivery(&first));
        assert!(!ledger.bind_delivery(&second));
        assert!(ledger.bind_delivery(&first));
        drop(first);
        assert!(!ledger.bind_delivery(&second));
    }

    use super::{ClaimLookup, CoverageClaim, PendingCoverage, PublicationStream};
    use bifrost_types::{
        AccountErrorBuilder, ChangeCursor, Checkpoint, CoverageDomain, CursorScope, DiagnosticText,
        InventoryCoverageReport, InventoryObligation, ObjectId, ObjectType, ObligationKey,
        OpaqueChangeState, PrimaryCause, ProtocolKind, RequestCause,
    };

    pub(super) fn scope() -> CursorScope {
        CursorScope::Type(ObjectType::Email)
    }

    /// The rebaseline observation gate: a non-live observation stamped
    /// before a Begin, or while the attempt held the gate, is refused even
    /// after the gate reopens; one stamped after the reopen passes; a live
    /// send is never gated; a reset reopens a gate an attempt still holds.
    #[test]
    fn an_observation_across_a_rebaseline_attempt_is_refused() {
        let pending = PendingCoverage::new();
        let scope = scope();
        let observed = |stamp: super::ScopeFence, observed: bool| {
            pending
                .with_scope_fence(
                    &scope,
                    stamp,
                    None,
                    &super::LineageClaim::Unchecked,
                    observed,
                    || (),
                )
                .is_some()
        };
        let before = pending.scope_fence(&scope);
        assert!(observed(before, true));
        assert!(pending.close_observation(&scope, [1; 16]));
        assert!(
            !pending.close_observation(&scope, [2; 16]),
            "one attempt at a time"
        );
        let during = pending.scope_fence(&scope);
        assert!(!observed(before, true), "stamped before Begin");
        assert!(!observed(during, true), "the gate is closed");
        assert!(observed(before, false), "a live send is not gated");
        pending.reopen_observation(&scope, [1; 16]);
        assert!(!observed(before, true));
        assert!(!observed(during, true), "stamped while closed");
        assert!(observed(pending.scope_fence(&scope), true));
        assert!(pending.close_observation(&scope, [3; 16]));
        pending.raise_scope_fence(&scope);
        assert!(
            observed(pending.scope_fence(&scope), true),
            "a reset reopens the gate under a fresh epoch"
        );
    }

    /// One End per Begin, whoever asks first: the writer's complete End and
    /// the attempt's incomplete End exclude each other; a complete End that
    /// reached nobody leaves the incomplete one owed; a completing End keeps
    /// the gate closed against the attempt's own release until the writer
    /// finishes; and a reset, which reopens the gate, does not cancel the End.
    #[test]
    fn a_rebaseline_attempt_sends_exactly_one_end() {
        use super::RebaselineUnit::{Begin, End};
        let pending = PendingCoverage::new();
        let scope = scope();
        let send = |unit, reach: &[u32]| {
            pending.with_rebaseline_unit(&scope, None, unit, || reach.to_vec())
        };
        let complete = |attempt| End {
            attempt,
            complete: true,
        };
        let incomplete = |attempt| End {
            attempt,
            complete: false,
        };
        let gate_open = || {
            pending
                .with_scope_fence(
                    &scope,
                    pending.scope_fence(&scope),
                    None,
                    &super::LineageClaim::Unchecked,
                    true,
                    || (),
                )
                .is_some()
        };

        assert!(
            send(incomplete([1; 16]), &[7]).is_none(),
            "no End for a Begin that never went out"
        );

        // The complete End reaches a receiver: the incomplete one is refused,
        // and so is the attempt's release, until the writer installs R.
        assert!(pending.close_observation(&scope, [1; 16]));
        assert!(send(Begin([1; 16]), &[7]).is_some());
        assert_eq!(send(complete([1; 16]), &[7]), Some(vec![7]));
        assert!(send(incomplete([1; 16]), &[7]).is_none());
        assert!(!pending.release_rebaseline_attempt(&scope, [1; 16]));
        assert!(!gate_open(), "the gate stays closed through the install");
        pending.finish_rebaseline_complete(&scope, [1; 16]);
        assert!(gate_open());
        assert!(pending.release_rebaseline_attempt(&scope, [1; 16]));

        // The incomplete End first: the writer's complete End is refused.
        assert!(pending.close_observation(&scope, [2; 16]));
        assert!(send(Begin([2; 16]), &[7]).is_some());
        assert!(send(incomplete([2; 16]), &[7]).is_some());
        assert!(send(complete([2; 16]), &[7]).is_none());
        assert!(pending.release_rebaseline_attempt(&scope, [2; 16]));
        assert!(gate_open());

        // A complete End that reached nobody leaves the incomplete one owed,
        // and a reset in between does not cancel it.
        assert!(pending.close_observation(&scope, [3; 16]));
        assert!(send(Begin([3; 16]), &[]).is_some());
        assert_eq!(send(complete([3; 16]), &[]), Some(Vec::new()));
        pending.raise_scope_fence(&scope);
        assert!(gate_open(), "the reset reopened the gate");
        assert!(send(incomplete([3; 16]), &[7]).is_some());
        assert!(send(incomplete([3; 16]), &[7]).is_none(), "only one");
    }

    #[test]
    fn restored_proof_order_exceeds_durable_debt_and_cannot_regress() {
        let mut ledger = crate::cursor::DebtLedger::new();
        let newer = crate::cursor::WalkGeneration::for_test(900);
        ledger.ingest(&degraded("owed"), newer, 1);
        ledger.ingest(
            &degraded("owed"),
            crate::cursor::WalkGeneration::for_test(2),
            2,
        );
        assert_eq!(ledger.latest_generation(), newer);
        let bytes = crate::cursor::encode_ledger(&ledger);
        let mut restored = crate::cursor::decode_ledger(&bytes).expect("restore debt");
        let coverage = PendingCoverage::from_durable_ledger(&restored);
        let first = coverage.next_generation();
        assert!(first > newer);
        assert!(coverage.next_generation() > first);
        restored.ingest(
            &InventoryCoverageReport {
                domain: CoverageDomain::full(scope()),
                outcome: bifrost_types::CoverageOutcome::Complete,
            },
            first,
            3,
        );
        assert!(restored.completion_permitted(&scope()));
    }

    #[test]
    fn fence_registration_refuses_an_unkeyed_stream_without_minting() {
        let pending = PendingCoverage::new();
        // Downstream code cannot construct a future non-exhaustive variant.
        // Inject its stream into the same registration path instead.
        let result = pending.register_stream_in(
            checkpoint(b"unknown"),
            CoverageClaim::new(degraded("owed"), crate::cursor::WalkGeneration::for_test(7)),
            None,
            Some(PendingCoverage::initial_fence()),
            PublicationStream::UnkeyedCheckpoint,
            &super::LineageClaim::Unchecked,
            false,
            None,
            None,
        );
        let claim = result.expect_err("an unkeyed stream cannot pass a scope fence");
        assert_eq!(claim.reports.len(), 1);
        assert_eq!(claim.generation, crate::cursor::WalkGeneration::for_test(7));
        assert_eq!(pending.outstanding(), 0);
        assert_eq!(pending.pending_checkpoints(), 0);
    }

    #[test]
    fn a_scope_fence_moves_even_when_nothing_was_minted() {
        let p = PendingCoverage::new();
        let old = p.scope_fence(&scope());
        p.raise_scope_fence(&scope());
        let first = p.scope_fence(&scope());
        p.raise_scope_fence(&scope());
        assert!(old < first && first < p.scope_fence(&scope()));
    }

    #[test]
    fn register_if_fence_refuses_a_stale_fence_and_registers_nothing() {
        let p = PendingCoverage::new();
        let claim = CoverageClaim::new(
            degraded("owed"),
            crate::cursor::WalkGeneration::for_test(42),
        );
        let old = p.scope_fence(&scope());
        p.raise_scope_fence(&scope());
        let refused = p
            .register_if_fence(
                checkpoint(b"old"),
                claim.clone(),
                old,
                None,
                &super::LineageClaim::Unchecked,
                false,
            )
            .expect_err("stale");
        assert_eq!(refused.generation, claim.generation);
        let encoded = |reports: &super::ReportList| {
            let mut ledger = crate::cursor::DebtLedger::default();
            for stamped in reports {
                ledger.ingest(&stamped.report, stamped.generation, 1);
            }
            crate::cursor::encode_ledger(&ledger)
        };
        assert_eq!(encoded(&refused.reports), encoded(&claim.reports));
        assert_eq!(p.pending_checkpoints(), 0);
        assert!(
            p.register_if_fence(
                checkpoint(b"new"),
                claim,
                p.scope_fence(&scope()),
                None,
                &super::LineageClaim::Unchecked,
                false,
            )
            .is_ok()
        );
    }

    #[test]
    fn an_account_fence_moves_every_scope_fence_even_when_nothing_was_minted() {
        let p = PendingCoverage::new();
        let old = p.scope_fence(&scope());
        p.raise_account_fence();
        let first = p.scope_fence(&scope());
        p.raise_account_fence();
        assert!(old < first && first < p.scope_fence(&scope()));
    }

    #[test]
    fn an_account_fence_refuses_every_scope_minted_before_it() {
        let p = PendingCoverage::new();
        let a = checkpoint(b"a");
        let mut b = a.clone();
        if let Checkpoint::Change(cursor) = &mut b {
            cursor.scope = CursorScope::Account;
        }
        let ai = p.register(
            a.clone(),
            CoverageClaim::new(degraded("a"), crate::cursor::WalkGeneration::for_test(1)),
        );
        let bi = p.register(
            b.clone(),
            CoverageClaim::new(degraded("b"), crate::cursor::WalkGeneration::for_test(1)),
        );
        p.raise_account_fence();
        assert!(matches!(p.claim_checkpoint(ai, &a), ClaimLookup::Unknown));
        assert!(matches!(p.claim_checkpoint(bi, &b), ClaimLookup::Unknown));
        let fresh = p.register(
            a.clone(),
            CoverageClaim::new(
                degraded("fresh"),
                crate::cursor::WalkGeneration::for_test(2),
            ),
        );
        assert!(matches!(
            p.claim_checkpoint(fresh, &a),
            ClaimLookup::Apply(_)
        ));
    }

    /// Construct the foreign ledger second so its segment exceeds this fence,
    /// as a persisted receipt can after process-local segments restart at zero.
    #[test]
    fn an_account_fence_refuses_a_publication_from_another_process() {
        let current = PendingCoverage::new();
        let foreign = PendingCoverage::new();
        let cp = checkpoint(b"foreign");
        let id = foreign.register(
            cp.clone(),
            CoverageClaim::new(degraded("owed"), crate::cursor::WalkGeneration::for_test(1)),
        );
        assert!(matches!(
            current.claim_checkpoint(id.clone(), &cp),
            ClaimLookup::Apply(_)
        ));
        current.raise_account_fence();
        assert!(matches!(
            current.claim_checkpoint(id, &cp),
            ClaimLookup::Unknown
        ));
    }

    #[test]
    fn a_scope_fence_refuses_a_foreign_change_receipt_but_spares_other_scopes() {
        let current = PendingCoverage::new();
        let foreign = PendingCoverage::new();
        let cp = checkpoint(b"foreign");
        let id = foreign.register(
            cp.clone(),
            CoverageClaim::new(degraded("owed"), crate::cursor::WalkGeneration::for_test(1)),
        );
        current.raise_scope_fence(&CursorScope::Account);
        assert!(matches!(
            current.claim_checkpoint(id.clone(), &cp),
            ClaimLookup::Apply(_)
        ));
        current.raise_scope_fence(&scope());
        assert!(matches!(
            current.claim_checkpoint(id, &cp),
            ClaimLookup::Unknown
        ));
        let fresh = current.register(
            cp.clone(),
            CoverageClaim::new(degraded("new"), crate::cursor::WalkGeneration::for_test(2)),
        );
        assert!(matches!(
            current.claim_checkpoint(fresh, &cp),
            ClaimLookup::Apply(_)
        ));
    }

    #[test]
    fn invalidate_account_carries_every_scoped_debt_and_spares_repair_claims() {
        let p = PendingCoverage::new();
        let on = |scope: CursorScope, key: &str| {
            let mut cp = checkpoint(key.as_bytes());
            if let Checkpoint::Change(cursor) = &mut cp {
                cursor.scope = scope.clone();
            }
            let mut report = degraded(key);
            report.domain.scope = scope;
            (
                cp,
                CoverageClaim::new(report, crate::cursor::WalkGeneration::for_test(1)),
            )
        };
        let (cp, claim) = on(CursorScope::Account, "carried");
        let retired = p.register(cp, claim);
        p.retire_publication(retired);
        for (scope, key) in [
            (scope(), "a"),
            (CursorScope::Type(ObjectType::Contact), "b"),
        ] {
            let (cp, claim) = on(scope, key);
            p.register(cp, claim);
        }
        let repair = p.publish_without_report(crate::cursor::WalkGeneration::for_test(1));
        let debt = p.invalidate_account();
        assert_eq!(debt.reports.len(), 3);
        assert_eq!(p.pending_checkpoints(), 0);
        assert!(matches!(p.claim_repair(repair), ClaimLookup::Apply(_)));
    }

    pub(super) fn degraded(key: &str) -> InventoryCoverageReport {
        let error = AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
            detail: DiagnosticText::support_only("unrepresentable"),
        }))
        .try_build()
        .expect("valid account error classification");
        InventoryCoverageReport::degraded(
            CoverageDomain::full(scope()),
            vec![InventoryObligation::Object {
                key: ObligationKey(key.as_bytes().to_vec()),
                id: ObjectId(key.into()),
                error,
                repair: Vec::new(),
            }],
        )
    }

    fn checkpoint(state: &[u8]) -> Checkpoint {
        Checkpoint::Change(ChangeCursor {
            scope: scope(),
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Imap,
                envelope_version: bifrost_types::PayloadVersion::new(1),
                bytes: state.to_vec(),
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        })
    }

    fn backfill_checkpoint(partition: &[u8]) -> Checkpoint {
        Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
            scope: scope(),
            partition: bifrost_types::Partition(partition.to_vec()),
            progress_marker: None,
            progress: bifrost_types::BackfillProgress::default(),
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        })
    }

    #[test]
    fn a_restart_crossing_acknowledgement_carries_its_claim() {
        let first_writer = PendingCoverage::new();
        let id = first_writer.publish(CoverageClaim::new(
            degraded("restart"),
            crate::cursor::WalkGeneration::for_test(1),
        ));
        let restarted_writer = PendingCoverage::new();
        assert!(matches!(
            restarted_writer.claim_repair(id),
            ClaimLookup::Apply(_)
        ));
    }

    /// Two publications for one scope must not share a slot. This is the
    /// partitioned-backfill case: keyed by scope, acknowledging the first
    /// picked up the second's report.
    #[test]
    fn each_publication_keeps_its_own_claim() {
        let pending = PendingCoverage::new();
        let first = pending.publish(CoverageClaim::new(
            degraded("a"),
            crate::cursor::WalkGeneration::for_test(1),
        ));
        let second = pending.publish(CoverageClaim::new(
            degraded("b"),
            crate::cursor::WalkGeneration::for_test(1),
        ));

        let ClaimLookup::Apply(claim) = pending.claim(first) else {
            panic!("first publication must yield its own claim");
        };
        assert_eq!(claim.reports[0].obligations()[0].key().0, b"a".to_vec());

        let ClaimLookup::Apply(claim) = pending.claim(second) else {
            panic!("second publication must yield its own claim");
        };
        assert_eq!(claim.reports[0].obligations()[0].key().0, b"b".to_vec());
    }

    /// A repeated acknowledgement of the SAME publication must be idempotent -
    /// not reapplied, not rejected, and above all not defaulted to complete.
    #[test]
    fn a_duplicate_acknowledgement_is_idempotent() {
        let pending = PendingCoverage::new();
        let cp = checkpoint(b"a");
        let id = pending.register(
            cp.clone(),
            CoverageClaim::new(degraded("a"), crate::cursor::WalkGeneration::for_test(1)),
        );

        assert!(matches!(
            pending.claim_checkpoint(id.clone(), &cp),
            ClaimLookup::Apply(_)
        ));
        pending.settle_checkpoint(id.clone(), &cp);
        assert!(matches!(
            pending.claim_checkpoint(id, &cp),
            ClaimLookup::AlreadyPersisted
        ));
        assert_eq!(pending.outstanding(), 0);
    }

    /// Idempotency must not expire. A tombstone-per-acknowledgement set is the
    /// leak this ledger was rebuilt to close, and a fixed-size ring closes it by
    /// forgetting: after enough later acknowledgements the retry of an older
    /// successful one reports `Unknown`. A per-stream watermark is bounded by the
    /// account's scope count AND never forgets, so a delayed consumer retry
    /// still answers correctly.
    #[test]
    fn duplicate_acknowledgement_survives_many_later_acknowledgements() {
        let pending = PendingCoverage::new();
        let first_cp = checkpoint(b"first");
        let first = pending.register(
            first_cp.clone(),
            CoverageClaim::new(degraded("a"), crate::cursor::WalkGeneration::for_test(1)),
        );
        assert!(matches!(
            pending.claim_checkpoint(first.clone(), &first_cp),
            ClaimLookup::Apply(_)
        ));
        pending.settle_checkpoint(first.clone(), &first_cp);

        for round in 0..1024u32 {
            let cp = checkpoint(&round.to_be_bytes());
            let id = pending.register(
                cp.clone(),
                CoverageClaim::new(
                    degraded("later"),
                    crate::cursor::WalkGeneration::for_test(2),
                ),
            );
            let _ = pending.claim_checkpoint(id.clone(), &cp);
            pending.settle_checkpoint(id, &cp);
        }

        assert!(
            matches!(
                pending.claim_checkpoint(first, &first_cp),
                ClaimLookup::AlreadyPersisted
            ),
            "a delayed retry of an older successful acknowledgement stays idempotent"
        );
        assert!(
            pending.outstanding() <= 1,
            "the ledger must not grow one entry per acknowledgement"
        );
    }

    /// A retried acknowledgement whose store write FAILED must not report
    /// success. The watermark moves only after the write lands, so the retry
    /// gets `Unknown` - refused - rather than `AlreadyPersisted`, which would
    /// make the engine announce a durable boundary that does not exist.
    #[test]
    fn a_failed_write_can_retry_from_its_receipt() {
        let pending = PendingCoverage::new();
        let cp = checkpoint(b"a");
        let id = pending.register(
            cp.clone(),
            CoverageClaim::new(degraded("a"), crate::cursor::WalkGeneration::for_test(1)),
        );

        assert!(matches!(
            pending.claim_checkpoint(id.clone(), &cp),
            ClaimLookup::Apply(_)
        ));
        // No `settle_checkpoint`: the store write failed.
        assert!(matches!(
            pending.claim_checkpoint(id, &cp),
            ClaimLookup::Apply(_)
        ));
    }

    /// FINDING 7. Retiring a boundary and preserving its DEBT are one decision
    /// and must be one transition.
    ///
    /// The earlier shape removed the boundary, released the lock, and then called
    /// `abandon` to carry the debt. A `ResetScope` landing in that gap ran both of
    /// its invalidation passes, discovered publications through `boundaries`, saw
    /// neither the page nor its debt, and fenced the id anyway - so the obligation
    /// reached only the volatile `carried` slot and was gone at detach.
    ///
    /// Written to the sequence that actually loses the obligation, and it takes
    /// all of it: degraded P superseded by Q, P acknowledged so its claim folds
    /// into Q, the receiver drops and sweeps Q into the carry slot, and then a
    /// scope reset runs with no later publication to ride. The reset is the
    /// writer's ONE durable transition for that scope, so if the debt is not in
    /// what it returns, a detach loses it.
    ///
    /// The predecessor of this test asserted the reset received EMPTY debt and
    /// then manufactured a later publication to find it on - which is to say it
    /// asserted the defect and then arranged for the one circumstance that hides
    /// it.
    #[test]
    fn a_drop_sweep_hands_its_debt_to_a_later_scope_reset() {
        let pending = PendingCoverage::new();

        // P, degraded, then Q on the same stream: Q supersedes P and absorbs its
        // claim.
        let cp = backfill_checkpoint(b"page:0:10");
        let p = pending.register(
            cp.clone(),
            CoverageClaim::new(degraded("owed"), crate::cursor::WalkGeneration::for_test(1)),
        );
        let q = pending.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("later"),
                crate::cursor::WalkGeneration::for_test(2),
            ),
        );

        // The consumer acknowledges P - it really received that batch - which
        // hands the writer P's own prefix debt without touching the debt now
        // riding Q.
        assert!(matches!(
            pending.claim_checkpoint(p, &cp),
            ClaimLookup::Folded(_)
        ));
        pending.mark_delivered(&q, crate::delivery::ReceiverSequence::for_test(1));

        // The last receiver goes away. Q can never be acknowledged, so the sweep
        // retires it and its debt moves to the carry slot - the only place it
        // now exists.
        // Q and the P it subsumes.
        assert_eq!(pending.release_undelivered(None), 2);
        assert_eq!(pending.backfill_in_flight(), 0);

        // The reset is the last durable transition this scope will get. Nothing
        // republishes on it afterwards, so this is the obligation's only way out.
        let carried = pending.invalidate_scope(&scope());
        let keys: Vec<Vec<u8>> = carried
            .reports
            .iter()
            .flat_map(|report| report.obligations().iter().map(|o| o.key().0.clone()))
            .collect();
        assert!(
            keys.contains(&b"owed".to_vec()) && keys.contains(&b"later".to_vec()),
            "a reset must extract the carried debt for its scope; without it the \
             obligation exists only in volatile state and a detach loses it. got {keys:?}"
        );
    }

    /// FINDING 2. A page and the page that superseded it can have entirely
    /// different readers, so the sweep has to judge each one by its own.
    ///
    /// P goes out to A alone; B then subscribes; Q supersedes P. Judging P by
    /// Q's stamp says B could have read P - B joined the ring after it. When A
    /// leaves, P is unreachable and Q is not.
    #[test]
    fn a_superseded_page_is_judged_by_its_own_readers() {
        let pending = PendingCoverage::new();
        let cp = backfill_checkpoint(b"page:0:10");

        // P sent when only receiver 0 existed.
        let p = pending.register(
            cp.clone(),
            CoverageClaim::new(degraded("p"), crate::cursor::WalkGeneration::for_test(1)),
        );
        pending.mark_delivered(&p, crate::delivery::ReceiverSequence::for_test(1));
        // B subscribes (number 1), then Q goes out. Q's report is COMPLETE, and
        // that is what gives the demotion assertion below its bite: a claim built
        // only from degraded reports has nothing to prove and satisfies "no
        // complete report survives" against a sweep that demotes nothing at all.
        let q = pending.register(
            cp.clone(),
            CoverageClaim::new(
                InventoryCoverageReport::complete(CoverageDomain::full(scope())),
                crate::cursor::WalkGeneration::for_test(2),
            ),
        );
        pending.mark_delivered(&q, crate::delivery::ReceiverSequence::for_test(2));
        assert_eq!(pending.backfill_in_flight(), 2);

        // A (number 0) leaves; B (number 1) remains.
        assert_eq!(
            pending.release_undelivered(Some(crate::delivery::ReceiverSequence::for_test(1))),
            1,
            "exactly P is beyond every live reader; Q is not"
        );
        assert_eq!(
            pending.backfill_in_flight(),
            1,
            "P's charge comes back, Q keeps its own"
        );

        // And Q's folded claim no longer PROVES anything: P's coverage merged
        // into it and P reached nobody, so acknowledging Q must not discharge on
        // the strength of a batch that was never delivered.
        let ClaimLookup::Apply(claim) = pending.claim_checkpoint(q, &cp) else {
            panic!("Q is still acknowledgeable");
        };
        assert!(
            !claim.reports.is_empty(),
            "the fold must still carry Q's report, or the assertion below is vacuous"
        );
        assert!(
            claim.reports.iter().all(|report| !report.is_complete()),
            "a fold containing an undelivered page may carry debt, never proof - Q's own \
             report was COMPLETE and must have been demoted by the sweep"
        );
    }

    /// FINDING 3. Retiring a publication must CARRY its debt, not delete it.
    ///
    /// The claim a retirement drops is not only its own: a registration absorbs
    /// whatever earlier abandonments left carried, so deleting it destroys
    /// obligations rescued from publications that have nothing to do with this
    /// one. The sequence below is the one that loses them - an undelivered page
    /// rescues debt, the next page absorbs it, and that page is undelivered too.
    #[test]
    fn retiring_an_undelivered_page_keeps_the_debt_it_absorbed() {
        let pending = PendingCoverage::new();
        let first = backfill_checkpoint(b"page:0:10");
        let a = pending.register(
            first,
            CoverageClaim::new(
                degraded("rescued"),
                crate::cursor::WalkGeneration::for_test(1),
            ),
        );
        // Nobody received it.
        pending.retire_publication(a);

        // The next page absorbs the rescued debt, and also reaches nobody.
        let second = backfill_checkpoint(b"page:10:20");
        let b = pending.register(
            second,
            CoverageClaim::new(degraded("mine"), crate::cursor::WalkGeneration::for_test(2)),
        );
        pending.retire_publication(b);

        // A reset is the last durable transition. Both obligations have to be in
        // what it hands the writer.
        let carried = pending.invalidate_scope(&scope());
        let keys: Vec<Vec<u8>> = carried
            .reports
            .iter()
            .flat_map(|report| report.obligations().iter().map(|o| o.key().0.clone()))
            .collect();
        assert!(
            keys.contains(&b"rescued".to_vec()) && keys.contains(&b"mine".to_vec()),
            "retirement must carry debt forward, including debt it absorbed from an \
             earlier abandonment. got {keys:?}"
        );
    }

    /// FINDING 4. A publication absorbs only ITS OWN scope's carried debt.
    ///
    /// Otherwise a sibling scope's registration swallows the debt and hides it
    /// from the only durable transition that will look for it: sweep scope A,
    /// publish on scope B, reset A, and A's obligation is sitting inside B's
    /// claim where neither of the reset's passes can see it.
    #[test]
    fn a_publication_absorbs_only_its_own_scopes_carried_debt() {
        let pending = PendingCoverage::new();

        // Scope A's page reaches nobody; its debt is carried.
        let a_page = backfill_checkpoint(b"page:0:10");
        let a = pending.register(
            a_page,
            CoverageClaim::new(
                degraded("a-owed"),
                crate::cursor::WalkGeneration::for_test(1),
            ),
        );
        pending.mark_delivered(&a, crate::delivery::ReceiverSequence::for_test(1));
        assert_eq!(pending.release_undelivered(None), 1);

        // A publication on a DIFFERENT scope must leave it alone.
        let other = CursorScope::Type(ObjectType::Contact);
        let b_page = Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
            scope: other.clone(),
            partition: bifrost_types::Partition(b"page:0:10".to_vec()),
            progress_marker: None,
            progress: bifrost_types::BackfillProgress::default(),
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        });
        pending.register(
            b_page,
            CoverageClaim::new(
                degraded("b-owed"),
                crate::cursor::WalkGeneration::for_test(2),
            ),
        );

        let carried = pending.invalidate_scope(&scope());
        let keys: Vec<Vec<u8>> = carried
            .reports
            .iter()
            .flat_map(|report| report.obligations().iter().map(|o| o.key().0.clone()))
            .collect();
        assert!(
            keys.contains(&b"a-owed".to_vec()),
            "scope A's reset must still find A's debt after a sibling scope published. \
             got {keys:?}"
        );
    }

    /// And a reset must take only ITS scope's share of the carry slot: another
    /// scope's rescued debt is still owed and still has to reach that scope's own
    /// durable transition.
    #[test]
    fn a_reset_leaves_another_scopes_carried_debt_alone() {
        let pending = PendingCoverage::new();
        let cp = backfill_checkpoint(b"page:0:10");
        let id = pending.register(
            cp,
            CoverageClaim::new(degraded("mine"), crate::cursor::WalkGeneration::for_test(1)),
        );
        pending.mark_delivered(&id, crate::delivery::ReceiverSequence::for_test(1));
        assert_eq!(pending.release_undelivered(None), 1);

        let other = CursorScope::Type(ObjectType::Contact);
        let carried = pending.invalidate_scope(&other);
        assert!(
            carried.reports.is_empty(),
            "a reset of a different scope must not take this scope's debt"
        );

        let mine = pending.invalidate_scope(&scope());
        assert_eq!(
            mine.reports.len(),
            1,
            "and the debt must still be there for its own scope's reset"
        );
    }

    #[test]
    fn scope_invalidation_refuses_a_late_pre_reset_acknowledgement() {
        let pending = PendingCoverage::new();
        let cp = checkpoint(b"stale");
        let id = pending.register(
            cp.clone(),
            CoverageClaim::new(degraded("owed"), crate::cursor::WalkGeneration::for_test(1)),
        );

        let carried = pending.invalidate_scope(&scope());

        assert_eq!(carried.reports.len(), 1);
        assert_eq!(
            pending.backfill_in_flight(),
            0,
            "retiring the registration is also what frees its backfill capacity"
        );
        assert!(matches!(
            pending.claim_checkpoint(id, &cp),
            ClaimLookup::Unknown
        ));
    }

    /// A repair acknowledgement must not be able to consume a CHECKPOINT
    /// publication. If it could, the later real `ack` would find the
    /// claim already resolved, short-circuit as persisted, and the engine would
    /// report a durable boundary the store never wrote.
    #[test]
    fn a_repair_acknowledgement_cannot_consume_a_checkpoint_publication() {
        let pending = PendingCoverage::new();
        let cp = checkpoint(b"a");
        let id = pending.register(
            cp.clone(),
            CoverageClaim::new(degraded("a"), crate::cursor::WalkGeneration::for_test(1)),
        );

        assert!(matches!(
            pending.claim_repair(id.clone()),
            ClaimLookup::Unknown
        ));
        assert!(
            matches!(pending.claim_checkpoint(id, &cp), ClaimLookup::Apply(_)),
            "the checkpoint acknowledgement must still find its claim intact"
        );
    }

    /// And the mirror: a checkpoint acknowledgement must not consume a repair
    /// publication.
    #[test]
    fn a_checkpoint_acknowledgement_cannot_consume_a_repair_publication() {
        let pending = PendingCoverage::new();
        let repair = pending.publish_without_report(crate::cursor::WalkGeneration::for_test(0));

        assert!(matches!(
            pending.claim_checkpoint(repair.clone(), &checkpoint(b"a")),
            ClaimLookup::Unknown
        ));
        assert!(matches!(
            pending.claim_repair(repair),
            ClaimLookup::Apply(_)
        ));
    }

    /// An id this ledger never issued must never resolve to "already
    /// persisted". Both watermarks only ever hold ids this ledger minted, so an
    /// id it never issued is above them and falls through to `Unknown`.
    #[test]
    fn an_id_this_ledger_never_issued_is_unknown() {
        let pending = PendingCoverage::new();
        let cp = checkpoint(b"a");
        let id = pending.register(
            cp.clone(),
            CoverageClaim::new(degraded("a"), crate::cursor::WalkGeneration::for_test(1)),
        );
        let _ = pending.claim_checkpoint(id.clone(), &cp);
        pending.settle_checkpoint(id, &cp);

        assert!(matches!(
            pending.claim_checkpoint(
                pending.publish_without_report(crate::cursor::WalkGeneration::for_test(0)),
                &cp
            ),
            ClaimLookup::Unknown
        ));
    }

    /// A receipt saved by a PREVIOUS process can carry this ledger's segment
    /// and even a live publication's exact number, because segments restart at
    /// zero. It must still be foreign: not minted here, not equal to the live
    /// token, and unable to retire the live publication.
    #[test]
    fn a_receipt_from_a_previous_process_never_aliases_a_live_publication() {
        let cp = checkpoint(b"live");
        let mut current = PendingCoverage::new();
        current.account = Some(bifrost_types::AccountId("account".into()));
        let live = current.register(
            cp.clone(),
            CoverageClaim::new(degraded("live"), crate::cursor::WalkGeneration::for_test(1)),
        );
        // The same number, account and checkpoint, minted by another process's
        // ledger (a random issuer) and by a pre-issuer token version (none).
        for issuer in [Some(current.issuer.wrapping_add(1)), None] {
            let saved = super::AckToken(
                live.0,
                std::sync::Arc::new(super::PublicationReceipt {
                    issuer,
                    ..(*live.1).clone()
                }),
            );
            assert!(!current.minted_here(&saved));
            assert_ne!(saved, live);
            current.retire_publication(saved);
        }
        assert!(current.minted_here(&live));
        assert!(matches!(
            current.claim_checkpoint(live, &cp),
            ClaimLookup::Apply(claim) if !claim.reports.is_empty()
        ));
    }

    /// A PRIOR attachment's acknowledgement must not be answered "already
    /// persisted" by this attachment's watermark.
    ///
    /// Both watermarks hold ids this ledger minted and both are compared by raw
    /// id, whose high bits are the minting instance's segment - so a foreign id
    /// from an earlier instance sits UNDER them, and a replay was short-circuited
    /// as durable the moment this attachment had persisted anything at all on
    /// that stream. The write never happened here: the replay exists precisely to
    /// reach the receipt fallback and be persisted, and answering it from a
    /// watermark announces a durable boundary the store was never asked for.
    #[test]
    fn a_prior_attachments_replay_is_not_answered_from_this_ledgers_watermark() {
        let cp = checkpoint(b"replayed");
        // The previous attachment mints and hands the id to the consumer.
        let previous = PendingCoverage::new();
        let replayed = previous.register(
            cp.clone(),
            CoverageClaim::new(degraded("owed"), crate::cursor::WalkGeneration::for_test(1)),
        );

        // A fresh attachment that has persisted a publication of its OWN on the
        // same stream, which is what moves the watermark past every foreign id.
        let current = PendingCoverage::new();
        let mine = current.register(
            cp.clone(),
            CoverageClaim::new(degraded("mine"), crate::cursor::WalkGeneration::for_test(1)),
        );
        let _ = current.claim_checkpoint(mine.clone(), &cp);
        current.settle_checkpoint(mine, &cp);

        let ClaimLookup::Apply(claim) = current.claim_checkpoint(replayed, &cp) else {
            panic!(
                "a replayed acknowledgement must resolve through its receipt and be \
                 persisted here, not reported durable on the strength of a watermark \
                 describing a different attachment's writes"
            );
        };
        assert_eq!(
            claim.reports.len(),
            1,
            "and it carries the receipt's own evidence"
        );
    }

    /// A foreign receipt that persisted here must not raise this ledger's
    /// watermark: a later ledger's id outranks every local one by number, and a
    /// local acknowledgement whose write failed would then be answered
    /// `AlreadyPersisted` on retry for a write that never landed.
    #[test]
    fn a_foreign_receipt_cannot_raise_this_ledgers_watermark() {
        let cp = checkpoint(b"stream");
        let current = PendingCoverage::new();
        let local = current.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("local"),
                crate::cursor::WalkGeneration::for_test(1),
            ),
        );
        // Claimed, then its write failed: no settle.
        let _ = current.claim_checkpoint(local.clone(), &cp);

        // A ledger created later mints above every local number.
        let later = PendingCoverage::new();
        let foreign = later.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("foreign"),
                crate::cursor::WalkGeneration::for_test(1),
            ),
        );
        assert!(foreign.0 > local.0);
        let _ = current.claim_checkpoint(foreign.clone(), &cp);
        current.settle_checkpoint(foreign, &cp);

        assert!(
            matches!(current.claim_checkpoint(local, &cp), ClaimLookup::Apply(_)),
            "the local retry must be written, not answered from a foreign watermark"
        );
    }

    /// A raised backfill fence refuses every foreign backfill receipt, as the
    /// scope and account fences do: a foreign number has no order against the
    /// fence, and a later ledger's number sails over it.
    #[test]
    fn a_backfill_fence_refuses_a_foreign_receipt_numbered_above_it() {
        let cp = backfill_checkpoint(b"page");
        let scope = scope();
        let current = PendingCoverage::new();
        let _ = current.invalidate_scope_backfill(&scope, None);

        let later = PendingCoverage::new();
        let foreign = later.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("foreign"),
                crate::cursor::WalkGeneration::for_test(1),
            ),
        );
        assert!(
            super::ScopeFence::after_number(foreign.0)
                > current.guard().fences.fenced_backfill[&scope],
            "the foreign number sits above the fence"
        );
        assert!(matches!(
            current.claim_checkpoint(foreign, &cp),
            ClaimLookup::Unknown
        ));
    }

    /// An exhausted per-segment counter takes a FRESH segment rather than
    /// carrying into the segment bits, where a ledger allocated in the meantime
    /// already mints.
    #[test]
    fn an_exhausted_mint_counter_takes_a_fresh_segment() {
        let cp = checkpoint(b"rollover");
        let pending = PendingCoverage::new();
        pending.guard().mint.next = (pending.segment << PendingCoverage::SEGMENT_SHIFT)
            | super::PublicationMint::COUNTER_MASK;
        let claim =
            || CoverageClaim::new(degraded("x"), crate::cursor::WalkGeneration::for_test(1));
        // Allocated after `pending`, so it holds a segment above it - the one a
        // carry would land in when nothing else allocates in between.
        let newer = PendingCoverage::new();
        let last = pending.register(cp.clone(), claim());
        let first_of_fresh = pending.register(cp, claim());

        assert_eq!(last.0.0 >> PendingCoverage::SEGMENT_SHIFT, pending.segment);
        assert!(first_of_fresh.0 > last.0, "numbers stay increasing");
        assert!(
            first_of_fresh.0.0 >> PendingCoverage::SEGMENT_SHIFT > newer.segment,
            "the fresh segment is allocated, not the neighbour's"
        );
        assert_eq!(first_of_fresh.0.0 & super::PublicationMint::COUNTER_MASK, 0);
    }

    /// Equal checkpoint VALUES are not one publication. A backfill page that
    /// materialised nothing repeats its predecessor's bytes, and fusion emits
    /// the final checkpoint on both the last batch and `Done`. Releasing a
    /// boundary by value therefore reaches into a DIFFERENT, still in-flight
    /// publication: publication A's completion would release publication B's
    /// registration, and a boundary waiter would be told the consumer reached a
    /// position it has not acknowledged.
    #[test]
    fn completing_one_publication_leaves_an_equal_valued_sibling_registered() {
        let pending = PendingCoverage::new();
        let cp = backfill_checkpoint(b"page-a");
        let first = pending.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("first"),
                crate::cursor::WalkGeneration::for_test(1),
            ),
        );
        let second = pending.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("second"),
                crate::cursor::WalkGeneration::for_test(2),
            ),
        );
        assert_ne!(first, second, "equal values, different publications");
        assert_eq!(pending.pending_checkpoints(), 1);

        // A's store write completes while B is still outstanding.
        pending.acknowledge_publication(first);
        assert_eq!(
            pending.pending_checkpoints(),
            1,
            "B's registration must survive A's completion"
        );

        // The value-identified path cannot tell them apart - which is why every
        // engine path uses the publication.
        pending.acknowledge_checkpoint(&cp);
        assert_eq!(pending.pending_checkpoints(), 0);
    }

    /// Same shape for retirement, which additionally takes the claim with it.
    /// Retiring by value would discard publication B's coverage debt because
    /// publication A's write failed.
    #[test]
    fn retiring_one_publication_leaves_an_equal_valued_siblings_claim_intact() {
        let pending = PendingCoverage::new();
        let cp = backfill_checkpoint(b"page-a");
        let first = pending.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("first"),
                crate::cursor::WalkGeneration::for_test(1),
            ),
        );
        let second = pending.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("second"),
                crate::cursor::WalkGeneration::for_test(2),
            ),
        );

        pending.retire_publication(first);

        assert_eq!(pending.outstanding(), 1);
        let ClaimLookup::Apply(claim) = pending.claim_checkpoint(second, &cp) else {
            panic!("the surviving publication must still be acknowledgeable");
        };
        assert_eq!(
            claim.reports.len(),
            2,
            "and it must still carry the folded debt of its predecessor"
        );
    }

    /// A consumer may acknowledge a batch that has since been superseded -
    /// producers routinely run ahead of consumers. The boundary is real, so it
    /// persists, and so must the DEBT of the prefix it certifies: the survivor
    /// carrying that debt was sent but may never be acknowledged (a crash or a
    /// detach right after this ack), and a position committed without it
    /// resumes past an object nobody recorded as missing. Only the debt: the
    /// survivor's own acknowledgement still carries both reports.
    #[test]
    fn acknowledging_a_superseded_publication_commits_its_prefix_debt() {
        let pending = PendingCoverage::new();
        let cp = backfill_checkpoint(b"page-a");
        let first = pending.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("first"),
                crate::cursor::WalkGeneration::for_test(1),
            ),
        );
        let second = pending.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("second"),
                crate::cursor::WalkGeneration::for_test(2),
            ),
        );

        // The successor is never acknowledged: only the predecessor's ack
        // reaches the writer, which admits what the lookup hands it.
        let ClaimLookup::Folded(reports) = pending.claim_checkpoint(first, &cp) else {
            panic!("a superseded batch the consumer received is still acknowledgeable");
        };
        let mut ledger = crate::cursor::DebtLedger::default();
        ledger.admit_folded_debt(&reports, 7);
        let open: Vec<_> = ledger
            .open_debt()
            .map(|entry| entry.key.0.clone())
            .collect();
        assert_eq!(
            open,
            vec![b"first".to_vec()],
            "the predecessor's own debt, and nothing of the successor's"
        );

        let ClaimLookup::Apply(claim) = pending.claim_checkpoint(second, &cp) else {
            panic!("the survivor keeps its own acknowledgement");
        };
        assert_eq!(claim.reports.len(), 2);
    }

    /// A survivor keeps each folded report at its own walk's generation. One
    /// stamp for the whole claim (the newest) let a predecessor's older proof
    /// discharge debt observed after it; and two equal proofs from different
    /// walks are different proofs, so they do not collapse.
    #[test]
    fn a_folded_report_keeps_its_own_generation() {
        let pending = PendingCoverage::new();
        let cp = backfill_checkpoint(b"page-a");
        let proof = || InventoryCoverageReport::complete(CoverageDomain::full(scope()));
        for generation in [1, 2] {
            pending.register(
                cp.clone(),
                CoverageClaim::new(proof(), crate::cursor::WalkGeneration::for_test(generation)),
            );
        }
        let survivor = pending.register(
            cp.clone(),
            CoverageClaim::new(degraded("k"), crate::cursor::WalkGeneration::for_test(3)),
        );
        let ClaimLookup::Apply(claim) = pending.claim_checkpoint(survivor, &cp) else {
            panic!("the survivor is acknowledgeable");
        };
        let stamps: Vec<u64> = claim
            .reports
            .iter()
            .map(|stamped| stamped.generation.0)
            .collect();
        assert_eq!(stamps, vec![1, 2, 3]);
        assert_eq!(claim.generation, crate::cursor::WalkGeneration::for_test(3));

        // Ingested in order at their own stamps, the generation-1 proof
        // cannot close debt a generation-2 walk observed.
        let mut ledger = crate::cursor::DebtLedger::default();
        ledger.ingest(
            &degraded("owed"),
            crate::cursor::WalkGeneration::for_test(2),
            1,
        );
        ledger.ingest(&claim.reports[0].report, claim.reports[0].generation, 2);
        assert_eq!(ledger.open_debt().count(), 1);
    }

    /// The same for a token that went through the codec: a same-attachment
    /// receipt restored from its encoding carries its evidence in `replay`,
    /// not in the claim, and must not reach the folded branch empty-handed.
    #[test]
    fn a_decoded_superseded_token_still_commits_its_prefix_debt() {
        let pending = PendingCoverage::new();
        let cp = backfill_checkpoint(b"page-a");
        let first = pending.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("first"),
                crate::cursor::WalkGeneration::for_test(1),
            ),
        );
        let _second = pending.register(
            cp.clone(),
            CoverageClaim::new(
                degraded("second"),
                crate::cursor::WalkGeneration::for_test(2),
            ),
        );
        let keys = crate::cursor::AckKeyring::single(crate::cursor::AckKey::new(0, [3; 32]));
        let decoded =
            crate::cursor::decode_ack_token(&crate::cursor::encode_ack_token(&first, &keys), &keys)
                .expect("round trip");
        assert!(
            decoded.1.replay.is_some(),
            "the codec path is the one under test"
        );

        let ClaimLookup::Folded(reports) = pending.claim_checkpoint(decoded, &cp) else {
            panic!("a decoded token of this ledger must take the folded branch");
        };
        let mut ledger = crate::cursor::DebtLedger::default();
        ledger.admit_folded_debt(&reports, 7);
        let open: Vec<_> = ledger
            .open_debt()
            .map(|entry| entry.key.0.clone())
            .collect();
        assert_eq!(open, vec![b"first".to_vec()]);
    }

    /// Two producers registering for one stream concurrently must leave exactly
    /// ONE live entry. A gap between removing the superseded entry and
    /// inserting the survivor lets both insert, and a later acknowledgement
    /// then discharges only half the stream.
    #[test]
    fn concurrent_registration_leaves_one_entry_per_stream() {
        use std::sync::Arc;
        let pending = Arc::new(PendingCoverage::new());
        let mut handles = Vec::new();
        for round in 0..8u32 {
            let pending = Arc::clone(&pending);
            handles.push(std::thread::spawn(move || {
                for _ in 0..64 {
                    pending.register(
                        backfill_checkpoint(b"page-a"),
                        CoverageClaim::new(
                            degraded("x"),
                            crate::cursor::WalkGeneration::for_test(u64::from(round)),
                        ),
                    );
                }
            }));
        }
        for handle in handles {
            handle.join().expect("registrar thread");
        }

        assert_eq!(
            pending.pending_checkpoints(),
            1,
            "one stream must hold exactly one boundary registration"
        );
        assert_eq!(
            pending.outstanding(),
            1,
            "and exactly one live claim, with every superseded report folded in"
        );
    }

    /// Superseding must FOLD. Dropping the superseded claim discards debt the
    /// survivor never re-reported, which is the whole failure mode.
    #[test]
    fn supersession_folds_the_older_claim_into_the_survivor() {
        let pending = PendingCoverage::new();
        let older = pending.publish(CoverageClaim::new(
            degraded("a"),
            crate::cursor::WalkGeneration::for_test(1),
        ));
        let newer = pending.publish(CoverageClaim::new(
            degraded("b"),
            crate::cursor::WalkGeneration::for_test(2),
        ));

        pending.supersede(older.clone(), newer.clone());

        assert!(matches!(pending.claim(older), ClaimLookup::Unknown));
        let ClaimLookup::Apply(claim) = pending.claim(newer) else {
            panic!("survivor must still be acknowledgeable");
        };
        assert_eq!(claim.reports.len(), 2, "the superseded report must survive");
        assert_eq!(claim.reports[0].obligations()[0].key().0, b"a".to_vec());
        assert_eq!(claim.generation, crate::cursor::WalkGeneration::for_test(2));
    }

    #[test]
    fn registering_a_new_checkpoint_folds_the_superseded_claim() {
        let publications = PendingCoverage::new();
        publications.register(
            checkpoint(b"old"),
            CoverageClaim::new(degraded("a"), crate::cursor::WalkGeneration::for_test(1)),
        );
        let survivor = publications.register(
            checkpoint(b"new"),
            CoverageClaim::new(degraded("b"), crate::cursor::WalkGeneration::for_test(2)),
        );

        let ClaimLookup::Apply(claim) = publications.claim(survivor) else {
            panic!("survivor must be acknowledgeable");
        };
        assert_eq!(claim.reports.len(), 2);
        assert_eq!(claim.reports[0].obligations()[0].key().0, b"a".to_vec());
    }

    /// A clean walk's survivor, and the receipt frozen into its token, carry
    /// ONE proof however many clean pages it superseded. Without the collapse
    /// both held one `Complete` report per page.
    #[test]
    fn superseding_clean_pages_keeps_one_proof_in_claim_and_receipt() {
        let publications = PendingCoverage::new();
        let clean = || InventoryCoverageReport::complete(CoverageDomain::full(scope()));
        let mut survivor = None;
        for page in 0..5u8 {
            survivor = Some(publications.register(
                checkpoint(&[page]),
                CoverageClaim::new(clean(), crate::cursor::WalkGeneration::for_test(1)),
            ));
        }
        let survivor = survivor.expect("registered");
        assert_eq!(survivor.1.claim.reports.len(), 1, "the saved receipt");
        let ClaimLookup::Apply(claim) = publications.claim(survivor) else {
            panic!("survivor must be acknowledgeable");
        };
        assert_eq!(claim.reports.len(), 1, "the live claim");
    }

    /// Superseded degraded pages stay retained with their receipts while the
    /// consumer reads without acknowledging. Each receipt must share the
    /// evidence of the page it folded rather than hold its own copy, or the
    /// retained reports grow with the square of the partition's pages.
    #[test]
    fn superseded_receipts_share_their_folded_evidence() {
        let publications = PendingCoverage::new();
        let mut receipts = Vec::new();
        for page in 0..4u8 {
            receipts.push(publications.register(
                backfill_checkpoint(b"one-partition"),
                CoverageClaim::new(
                    degraded(&format!("k{page}")),
                    crate::cursor::WalkGeneration::for_test(1),
                ),
            ));
        }
        assert_eq!(publications.retained_history(), 3);
        for pair in receipts.windows(2) {
            assert_eq!(
                pair[1].1.claim.reports.len(),
                pair[0].1.claim.reports.len() + 1
            );
            assert!(
                pair[1]
                    .1
                    .claim
                    .reports
                    .shares_storage_with(&pair[0].1.claim.reports),
                "a later receipt must extend the earlier one in place"
            );
        }
    }

    /// Only ADJACENT equal proofs collapse. A degraded report between two
    /// proofs of the same domain is discharged by the second, so neither proof
    /// may go, and no degraded report is ever merged.
    #[test]
    fn absorb_collapses_only_adjacent_equal_proofs() {
        let clean = || InventoryCoverageReport::complete(CoverageDomain::full(scope()));
        let generation = crate::cursor::WalkGeneration::for_test(1);
        let stamp = |reports: Vec<InventoryCoverageReport>| {
            reports
                .into_iter()
                .map(|report| super::StampedReport::unidentified(report, generation))
                .collect::<Vec<_>>()
                .into()
        };
        let mut claim = CoverageClaim {
            lane_generation: None,
            reports: stamp(vec![
                clean(),
                degraded("a"),
                degraded("a"),
                clean(),
                clean(),
            ]),
            generation,
        };
        claim.absorb(CoverageClaim {
            lane_generation: None,
            reports: stamp(vec![clean(), clean()]),
            generation,
        });
        let shape: Vec<bool> = claim
            .reports
            .iter()
            .map(|stamped| stamped.is_complete())
            .collect();
        assert_eq!(shape, vec![true, false, false, true]);
    }

    /// If the survivor cannot absorb it, the claim stays put rather than
    /// vanishing.
    #[test]
    fn supersession_into_a_persisted_survivor_keeps_the_older_claim() {
        let pending = PendingCoverage::new();
        let older = pending.publish(CoverageClaim::new(
            degraded("a"),
            crate::cursor::WalkGeneration::for_test(1),
        ));
        let newer = pending.publish(CoverageClaim::new(
            degraded("b"),
            crate::cursor::WalkGeneration::for_test(2),
        ));
        let _ = pending.claim(newer.clone());

        pending.supersede(older.clone(), newer);
        assert!(matches!(pending.claim(older), ClaimLookup::Apply(_)));
    }

    /// Sibling backfill partitions at one lane generation are different
    /// publication streams. The standalone fold leaves both claims where they
    /// were, as registration would.
    #[test]
    fn standalone_supersession_never_folds_across_streams() {
        let pending = PendingCoverage::new();
        let first = pending.register(
            backfill_checkpoint(b"partition-a"),
            CoverageClaim::new(degraded("a"), crate::cursor::WalkGeneration::for_test(1)),
        );
        let second = pending.register(
            backfill_checkpoint(b"partition-b"),
            CoverageClaim::new(degraded("b"), crate::cursor::WalkGeneration::for_test(1)),
        );
        assert_eq!(pending.outstanding(), 2);

        pending.supersede(first.clone(), second.clone());

        assert_eq!(pending.outstanding(), 2, "neither claim may move");
        let ClaimLookup::Apply(claim) = pending.claim(second) else {
            panic!("the other partition's claim must stay acknowledgeable");
        };
        assert_eq!(claim.reports.len(), 1, "no evidence crossed partitions");
        assert!(matches!(pending.claim(first), ClaimLookup::Apply(_)));
    }

    /// Debt from a page stranded by a departure follows the next publication.
    #[test]
    fn departed_publication_claims_are_carried_to_the_next_acknowledgeable_batch() {
        let pending = PendingCoverage::new();
        let reader = crate::delivery::ReceiverSequence::for_test(0);
        pending.receiver_joined(reader);
        let stranded = pending.register(
            backfill_checkpoint(b"page:0:10"),
            CoverageClaim::new(degraded("lost"), crate::cursor::WalkGeneration::for_test(1)),
        );

        pending.mark_delivered(&stranded, crate::delivery::ReceiverSequence::for_test(1));
        assert_eq!(pending.receiver_departed(reader), 1);
        assert_eq!(pending.outstanding(), 0);

        let next = backfill_checkpoint(b"page:0:10");
        let survivor = pending.register(
            next.clone(),
            CoverageClaim::new(
                degraded("retained"),
                crate::cursor::WalkGeneration::for_test(2),
            ),
        );
        let ClaimLookup::Apply(claim) = pending.claim_checkpoint(survivor, &next) else {
            panic!("next publication must remain acknowledgeable");
        };
        assert_eq!(claim.reports.len(), 2);
        assert_eq!(claim.reports[0].obligations()[0].key().0, b"lost".to_vec());
        assert_eq!(
            claim.reports[1].obligations()[0].key().0,
            b"retained".to_vec()
        );
    }

    /// What a lost batch PROVED CLEAN must not travel. Folding a `Complete`
    /// report into a later publication discharges obligations on the strength
    /// of an enumeration the consumer never received - the same silent loss,
    /// arriving through the fix for it.
    #[test]
    fn a_departed_publications_complete_report_does_not_discharge_anything() {
        let pending = PendingCoverage::new();
        let clean = InventoryCoverageReport::complete(CoverageDomain::full(scope()));
        let reader = crate::delivery::ReceiverSequence::for_test(0);
        pending.receiver_joined(reader);
        let stranded = pending.register(
            backfill_checkpoint(b"page:0:10"),
            CoverageClaim::new(clean, crate::cursor::WalkGeneration::for_test(1)),
        );

        pending.mark_delivered(&stranded, crate::delivery::ReceiverSequence::for_test(1));
        assert_eq!(pending.receiver_departed(reader), 1);

        let next = backfill_checkpoint(b"page:0:10");
        let survivor = pending.register(
            next.clone(),
            CoverageClaim::new(degraded("owed"), crate::cursor::WalkGeneration::for_test(2)),
        );
        let ClaimLookup::Apply(claim) = pending.claim_checkpoint(survivor, &next) else {
            panic!("next publication must remain acknowledgeable");
        };
        assert_eq!(
            claim.reports.len(),
            1,
            "only the survivor's own report may prove coverage"
        );
        assert_eq!(claim.reports[0].obligations()[0].key().0, b"owed".to_vec());
    }

    /// An ordinary changes advance carries no coverage claim and must leave the
    /// ledger alone - distinct from a missing report.
    #[test]
    fn a_changes_advance_publishes_an_empty_claim() {
        let pending = PendingCoverage::new();
        let id = pending.publish_without_report(crate::cursor::WalkGeneration::for_test(1));
        let ClaimLookup::Apply(claim) = pending.claim(id) else {
            panic!("an empty claim is still a known publication");
        };
        assert!(claim.reports.is_empty());
    }

    #[test]
    fn every_retirement_door_releases_the_boundary_and_preserves_debt() {
        for door in 0..3 {
            let pending = PendingCoverage::new();
            let cp = backfill_checkpoint(b"page:0:10");
            let id = pending.register(
                cp,
                CoverageClaim::new(degraded("owed"), crate::cursor::WalkGeneration::for_test(1)),
            );
            assert_eq!(pending.pending_checkpoints(), 1);
            match door {
                0 => pending.retire(id),
                1 => pending.retire_publication(id),
                _ => pending.abandon([id]),
            }
            assert_eq!(pending.outstanding(), 0);
            assert_eq!(pending.pending_checkpoints(), 0);
            let carried = pending.invalidate_scope(&scope());
            assert!(carried.reports.iter().any(|report| {
                report
                    .obligations()
                    .iter()
                    .any(|obligation| obligation.key().0.as_slice() == b"owed")
            }));
        }
    }

    #[test]
    fn retiring_an_unacknowledgeable_publication_frees_it() {
        let pending = PendingCoverage::new();
        let id = pending.publish(CoverageClaim::new(
            degraded("a"),
            crate::cursor::WalkGeneration::for_test(1),
        ));
        assert_eq!(pending.outstanding(), 1);
        pending.retire(id.clone());
        assert_eq!(pending.outstanding(), 0);
        assert!(matches!(pending.claim(id), ClaimLookup::Unknown));
    }
}

#[cfg(test)]
mod capacity_tests;

#[cfg(test)]
mod retirement_generation_tests {
    use super::*;

    fn backfill(scope: &CursorScope, items: u64) -> Checkpoint {
        Checkpoint::Backfill(bifrost_types::BackfillCheckpoint {
            scope: scope.clone(),
            partition: bifrost_types::Partition(b"partition".to_vec()),
            progress_marker: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
            progress: bifrost_types::BackfillProgress {
                items_done: items,
                ..Default::default()
            },
        })
    }

    fn claim(coverage: &PendingCoverage, lane: u64) -> CoverageClaim {
        CoverageClaim {
            lane_generation: Some(crate::LaneGeneration {
                account_reset: 0,
                lane,
            }),
            reports: Default::default(),
            generation: coverage.next_generation(),
        }
    }

    #[test]
    fn ckpt_resolution_bounded_discard_preserves_replacement_boundary() {
        let coverage = PendingCoverage::new();
        let scope = CursorScope::Account;
        let replacement = backfill(&scope, 2);
        let current = coverage.register(replacement.clone(), claim(&coverage, 2));
        let old = coverage.register(backfill(&scope, 1), claim(&coverage, 1));
        assert_eq!(
            coverage.pending_checkpoints(),
            2,
            "old generation folded away the replacement"
        );
        let ceiling = coverage.own_publication(&old).unwrap();
        coverage.invalidate_scope_backfill(&scope, Some(ceiling));
        coverage.finish_backfill_discard(&scope, Some(ceiling), true);
        assert_eq!(
            coverage.pending_checkpoints(),
            1,
            "old discard retired the replacement"
        );
        assert!(matches!(
            coverage.claim_checkpoint(current, &replacement),
            ClaimLookup::Apply(_)
        ));
    }

    #[test]
    fn ckpt_resolution_discard_fences_only_its_generation_of_walk() {
        let coverage = PendingCoverage::new();
        let scope = CursorScope::Account;
        let (fence, backfill_floor) = coverage.backfill_walk_start(&scope);
        let walk = |lane| WalkStamp {
            scope: scope.clone(),
            fence,
            backfill_floor: Some(backfill_floor),
            lane_generation: claim(&coverage, lane).lane_generation,
        };
        let old = coverage.register(backfill(&scope, 1), claim(&coverage, 1));
        let ceiling = coverage.own_publication(&old).unwrap();
        coverage.invalidate_scope_backfill(&scope, Some(ceiling));
        assert!(
            !coverage.walk_is_current(&walk(1)),
            "old walk still owns the lane"
        );
        assert!(
            coverage.walk_is_current(&walk(2)),
            "old discard fenced the replacement walk"
        );
    }

    #[test]
    fn ckpt_resolution_replay_watermarks_are_lane_generation_specific() {
        let coverage = PendingCoverage::new();
        let scope = CursorScope::Account;
        let old_position = backfill(&scope, 1);
        let old = coverage.register(old_position.clone(), claim(&coverage, 1));
        assert!(matches!(
            coverage.claim_checkpoint(old.clone(), &old_position),
            ClaimLookup::Apply(_)
        ));
        coverage.acknowledge_publication(old.clone());

        let newer = backfill(&scope, 2);
        let current = coverage.register(newer.clone(), claim(&coverage, 2));
        assert!(matches!(
            coverage.claim_checkpoint(current.clone(), &newer),
            ClaimLookup::Apply(_)
        ));
        let folded = coverage.register(newer.clone(), claim(&coverage, 2));
        coverage.register(backfill(&scope, 3), claim(&coverage, 2));
        assert!(matches!(
            coverage.claim_checkpoint(folded, &newer),
            ClaimLookup::Folded(_)
        ));
        assert!(
            matches!(
                coverage.claim_checkpoint(old.clone(), &old_position),
                ClaimLookup::Apply(_)
            ),
            "replacement fold covered the old generation"
        );
        coverage.settle_checkpoint(current, &newer);
        assert!(matches!(
            coverage.claim_checkpoint(old, &old_position),
            ClaimLookup::Apply(_)
        ));
    }
}

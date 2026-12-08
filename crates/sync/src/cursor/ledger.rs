//! The durable debt ledger: accumulated coverage lifecycle state.
//!
//! Distinct from `InventoryCoverageReport`, and the distinction is the point.
//! A report is one account's observation about one enumeration of one region.
//! The ledger is what the ENGINE has concluded after folding every accepted
//! report, every operator decision and (eventually) every repair result
//! together. Calling both "coverage" hid a seam where the interesting mistakes
//! live: an account reports evidence, the engine owns retry and
//! acceptable-loss policy, and no protocol crate may construct ledger state.
//!
//! Two axes, deliberately independent:
//!
//! - PROOF is what the system knows: `Unresolved` or `Discharged`.
//! - POLICY is what the system will do about it: `Automatic`, `OperatorBlocked`
//!   or `Waived`.
//!
//! Collapsing them is the mistake this module exists to prevent. A waiver is
//! accepted loss, NOT proof that the object was materialized or proved
//! irrelevant, so a waived obligation must never make a record claim complete
//! coverage - otherwise an operator (or a later full walk) cannot tell proved
//! coverage from loss somebody agreed to live with. Waiver may stop the
//! obligation blocking automatic backfill completion; it may not rewrite
//! history.
//!
//! The other rule with teeth: no local counter may produce `Waived` or
//! `Discharged`. A retry budget expiring is evidence that automatic work is not
//! helping, which is `OperatorBlocked` - the obligation stays visible and
//! manually retryable. Only an operator waives, because only an operator can
//! decide what loss is acceptable.
//!
//! The two axes also draw the compaction line: only `Discharged` entries fold
//! into [`DischargeAudit`], because only `Discharged` is terminal. Every
//! `Unresolved` entry stays a live entry, WAIVED ONES INCLUDED - a waiver is a
//! policy decision that never makes the proof terminal. See [`DischargeAudit`]
//! for the full argument.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::cursor::WalkGeneration;

mod rebaseline;

use bifrost_types::{
    AccountError, CoverageCoordinate, CoverageDomain, CursorScope, InventoryCoverageReport,
    InventoryObligation, InventoryRepairTarget, ObligationKey,
};

/// What the system KNOWS about an obligation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ProofStatus {
    /// Coverage was never proved for this obligation.
    Unresolved,
    /// A later accepted proof covered it. The gap is genuinely closed.
    Discharged { evidence: DischargeEvidence },
}

/// The retry budget one lineage shares.
///
/// A lineage is an obligation plus every child a repair pass split it into.
/// Its identity is the ROOT key: an entry with `parent: None` is its own
/// lineage, and a child's `parent` names the root directly, never an
/// intermediate - `replace_obligation` re-points every child at the parent's
/// lineage, so the shape is flat by construction and the codec rejects a row
/// that is not.
///
/// The budget lives HERE rather than on any entry. It used to live in the
/// root entry's `Retrying { attempts }`, and because a replacement always
/// discharges its parent, that put the one cap on a key-rotating loop onto a
/// discharged entry - which is what forced compaction to pin discharged roots
/// and keep process-local parent links for folded keys. Worse, expiry wrote
/// `OperatorBlocked` onto that discharged root while every open child kept its
/// own `Automatic` policy, so after the first split the cap was recorded and
/// never enforced. A row keyed by lineage id, alive exactly while the ledger
/// retains a member of the lineage, removes both.
///
/// `exhausted` is STICKY. The budget is a parameter of each charge rather than
/// stored state, so a later charge with a larger budget must not reopen a
/// lineage an earlier charge closed; and a member that joins a spent lineage
/// later (a reopened sibling, say) has to be born blocked, which it can only
/// be if the spent state is recorded rather than recomputed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LineageBudget {
    /// Completed repair outcomes charged to the lineage.
    pub attempts: u32,
    /// Whether a charge has reached its budget. Never cleared while the row
    /// lives.
    pub exhausted: bool,
}

/// The lineage an entry belongs to: its parent when it was split out of one,
/// itself otherwise.
fn lineage_id(entry: &LedgerEntry) -> &ObligationKey {
    entry.parent.as_ref().unwrap_or(&entry.key)
}

/// Entry count at which an ingest folds terminal history into the audit table.
///
/// A threshold rather than a per-discharge sweep, so the common ingest does no
/// extra work and a test-sized ledger keeps every entry verbatim. Compaction
/// scans the entries once and folds each discharged one into its scope's
/// audit, and `record_proof` already passes over every entry on each accepted
/// complete report, so crossing the threshold does not change the shape of an
/// ingest.
const COMPACTION_THRESHOLD: usize = 512;

/// What survives a compacted `Discharged` entry.
///
/// # Why only the proved side compacts
///
/// The line falls out of [`ProofStatus`], and the next person to touch this
/// will be tempted to move it, so the reasoning lives here rather than in a
/// commit message.
///
/// `Discharged` is TERMINAL. Something proved the coverage, and no path in this
/// module transitions a discharged entry into anything an operator can act on -
/// rediscovery does not mutate it, it raises the obligation afresh. So a count
/// plus an audit root loses nothing anybody could have used.
///
/// `Unresolved` is NOT terminal, even when waived. A waiver is a POLICY
/// decision: it stops the entry blocking completion and leaves the proof
/// `Unresolved` forever by design, because nothing was proved. A later walk
/// over covering ground can still discharge it, and an operator may still need
/// its `ObligationKey` to revoke the waiver or drive a manual repair.
/// Compacting a waived entry would destroy both.
///
/// That is also what satisfies the constraint this work was filed under -
/// preserve the proved-versus-waived distinction rather than flattening it -
/// BY CONSTRUCTION rather than by bookkeeping. Only the proved side compacts,
/// so the waived entries are exactly the ones left sitting in the table in
/// full.
///
/// # What the root can and cannot answer
///
/// The root is a DETECTION root. It answers "does this candidate history fold
/// to the same value the ledger recorded", which is what makes a restored,
/// replicated or externally-recorded discharge history checkable, and what
/// makes a discharge that quietly vanished - or a corrupted durable row -
/// detectable. It is emphatically NOT a proof of exact history: the root is a
/// commutative SUM of digests, and a sum of digests is not collision-resistant
/// the way a single digest is. Two different histories can in principle fold to
/// the same root, and nothing here defends against an adversary who can choose
/// obligation keys to make that happen. Accidental divergence and loss is the
/// threat model; forgery is not.
///
/// The audited history is also NARROWER than the word "history" suggests. Only
/// `(key, generation, evidence KIND)` enters the fold. A change to a repair
/// attempt id, a covering domain, a `ReplacedByChildren` child list or the text
/// of a `ProvedIrrelevant` reason is INVISIBLE to the root, at any hash
/// strength, because those payloads are diagnostic and legitimately vary
/// between revisions.
///
/// It deliberately cannot answer "was key K discharged" on its own, and that is
/// a decision rather than an oversight:
///
/// - The actionable state is open debt, and open debt is retained in full.
/// - An exact membership index means retaining the keys, which is the
///   unbounded growth this compaction exists to remove.
/// - A probabilistic index (a Bloom filter, say) errs by reporting DISCHARGED
///   for something that never was. That is precisely the silent-loss shape this
///   module exists to prevent, so a bounded-but-lying answer is worse than no
///   answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct DischargeAudit {
    /// How many entries were folded away for this scope.
    pub count: u64,
    /// Order-independent fold of every folded entry's fingerprint.
    ///
    /// Wrapping 256-bit ADDITION, not XOR: an obligation that is discharged,
    /// compacted, rediscovered, discharged and compacted again must count
    /// twice, and under XOR the second fold would silently cancel the first.
    /// Addition keeps the fold commutative - compaction order is not part of
    /// the contract - at the cost of the sum being weaker than its summands,
    /// which is why the guarantee above is detection rather than verification.
    pub root: [u8; 32],
    /// The newest generation folded away, so an audit can bound when the
    /// compacted history stops.
    pub latest_generation: crate::cursor::WalkGeneration,
}

impl Default for DischargeAudit {
    fn default() -> Self {
        Self {
            count: 0,
            root: [0; 32],
            latest_generation: super::PendingCoverage::initial_generation(),
        }
    }
}

impl DischargeAudit {
    /// Fold one discharged obligation in.
    ///
    /// Public so an audit holding a candidate history can rebuild a root and
    /// compare it against the one the ledger carries. The fingerprint is the
    /// stable part of the contract: key, generation, and which KIND of evidence
    /// closed it.
    pub fn fold(
        &mut self,
        key: &ObligationKey,
        generation: crate::cursor::WalkGeneration,
        evidence: &DischargeEvidence,
    ) {
        self.count = self.count.saturating_add(1);
        self.root = add_wrapping_256(self.root, discharge_fingerprint(key, generation, evidence));
        self.latest_generation = self.latest_generation.max(generation);
    }
}

/// Little-endian 256-bit wrapping addition.
///
/// Byte-wise with a carry rather than four `u64` limbs, because the durable
/// encoding is a byte array and a limb split would be one more place for an
/// endianness mistake to hide in a format that has to round-trip exactly.
fn add_wrapping_256(accumulator: [u8; 32], addend: [u8; 32]) -> [u8; 32] {
    let mut out = [0u8; 32];
    let mut carry = 0u16;
    for ((slot, left), right) in out.iter_mut().zip(accumulator).zip(addend) {
        let sum = u16::from(left) + u16::from(right) + carry;
        *slot = u8::try_from(sum & 0x00ff).expect("masked to one byte");
        carry = sum >> 8;
    }
    out
}

/// Fingerprint of one discharged obligation.
///
/// SHA-256 over an unambiguous framing. The predecessor of this function used a
/// 128-bit FNV-1a, and the additive fold made that genuinely weak rather than
/// merely finite: the histories `{"00", "05"}` and `{"01", "04"}` at the same
/// generation and evidence kind fold to the same count, generation and sum, out
/// of ordinary short keys nobody chose adversarially. `sha2` was already a
/// pinned workspace dependency, so the fix cost a line in `Cargo.toml`.
///
/// The framing is length-prefixed and domain-separated so no two distinct
/// obligations can serialize alike. Only the evidence DISCRIMINANT enters it -
/// see [`DischargeAudit`] for what that leaves unaudited.
#[must_use]
pub fn discharge_fingerprint(
    key: &ObligationKey,
    generation: crate::cursor::WalkGeneration,
    evidence: &DischargeEvidence,
) -> [u8; 32] {
    use sha2::Digest;

    let mut hasher = sha2::Sha256::new();
    hasher.update(b"bifrost.sync.debt-ledger.discharge.v1");
    hasher.update(u64::try_from(key.0.len()).unwrap_or(u64::MAX).to_le_bytes());
    hasher.update(&key.0);
    hasher.update(generation.to_le_bytes());
    hasher.update([evidence_tag(evidence)]);
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// Which kind of proof closed an obligation.
///
/// Only the discriminant enters the fingerprint. The payloads are unbounded
/// (`ReplacedByChildren` carries a key list, `ProvedIrrelevant` a free string)
/// and their exact bytes are diagnostic rather than load-bearing, so hashing
/// them would make the root sensitive to text that legitimately changes between
/// revisions.
fn evidence_tag(evidence: &DischargeEvidence) -> u8 {
    match evidence {
        DischargeEvidence::CoveringWalk { .. } => 0,
        DischargeEvidence::RepairedAndPublished { .. } => 1,
        DischargeEvidence::ProvedIrrelevant { .. } => 2,
        DischargeEvidence::ReplacedByChildren { .. } => 3,
    }
}

/// Whether a replacement improved the situation or merely reshaped it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReplacementProgress {
    Progressed,
    /// Residue left at the same granularity with no better repair authority,
    /// whatever partial proof came with it (the residue still owes the whole
    /// answered domain). Repeated stalls exhaust the lineage budget rather
    /// than looping forever - which the caller has to charge through
    /// [`DebtLedger::charge_lineage`] with a lineage it resolved BEFORE the
    /// swap: the swap closes the answered sighting, which closes the entry
    /// when no other sighting of the key is open, and a closed key is never
    /// charged.
    Stalled,
}

/// Why the engine refused a replacement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReplacementRefusal {
    UnknownObligation,
    /// The obligation moved on, or was already closed, since this repair result
    /// was computed.
    StaleGeneration,
    /// A child key is already open under a different lineage root. Accepting it
    /// would give one obligation two roots and let a retry budget reset by
    /// picking whichever root is convenient.
    ChildCollidesWithForeignLineage,
    /// A child reuses the parent's own key or its lineage's root key. The swap
    /// would mutate the parent in place and then discharge it, leaving no open
    /// residual, and a child whose key is its lineage id would name itself as
    /// its parent.
    ChildReusesLineageKey,
    /// The parent is no longer `Automatic`: an operator blocked or waived it, or
    /// its lineage budget ran out, while this automatic result was in flight.
    /// Accepting the split would move the debt onto fresh `Automatic` children
    /// and discharge the only entry carrying that decision. The parent stays
    /// open with its policy intact, and nothing is charged.
    PolicyNoLongerRetrying,
    /// A residual child is a barrier. A repair has no walk stamp or resume
    /// point to record it as an incident, and an entry for it would be debt
    /// nothing retries, so the split is refused and the parent stays owed.
    BarrierResidual,
    /// The residual is empty but the result's own proofs do not cover the
    /// answered sighting's domain: accepting it would let the uncovered part
    /// vanish with nothing naming it.
    ResidueUnaccounted,
    /// A proved domain lies in another scope than the answered sighting. A
    /// result answers one sighting in one scope, so letting its proofs enter
    /// the global sweep would discharge debt in a scope the request never
    /// named, while any ids it recovered are published under the planned one.
    ProofOutsideScope,
    /// A `CoveredBy` proof whose domain does not cover the answered
    /// sighting's domain: it proves nothing about what is owed.
    ProofDoesNotCover,
    /// A proof shape this engine does not know how to check.
    UnknownProof,
}

/// Check a region proof's shape against the domain of the sighting it
/// answers, before anything is published or applied.
///
/// The one rule set both checkpoints share: the repair pass runs it before a
/// recovered id is collected, so an answer that is provably invalid publishes
/// nothing, and [`DebtLedger::replace_obligation`] and the writer's
/// `CoveredBy` arm run it again against the CURRENT bound sighting. What it
/// cannot see - a lineage collision, a policy that changed in flight - is the
/// ledger's to refuse at apply time.
///
/// `generation` only stamps the proofs for the lattice check; an empty
/// residual is judged on this result's own proofs alone.
pub(crate) fn check_region_proof(
    proof: &bifrost_types::RegionRepairProof,
    answered: &CoverageDomain,
    generation: crate::cursor::WalkGeneration,
) -> Result<(), ReplacementRefusal> {
    match proof {
        // Identity, not inclusion: see the writer's `ExactReplay` arm.
        bifrost_types::RegionRepairProof::ExactReplay => Ok(()),
        bifrost_types::RegionRepairProof::CoveredBy { domain } => {
            if domain.covers(answered) {
                Ok(())
            } else if domain.scope != answered.scope {
                Err(ReplacementRefusal::ProofOutsideScope)
            } else {
                Err(ReplacementRefusal::ProofDoesNotCover)
            }
        }
        bifrost_types::RegionRepairProof::Partitioned {
            proved, residual, ..
        } => check_split(proved, residual, answered, generation),
        _ => Err(ReplacementRefusal::UnknownProof),
    }
}

/// The `Partitioned` half of [`check_region_proof`].
fn check_split(
    proved: &[CoverageDomain],
    residual: &[InventoryObligation],
    answered: &CoverageDomain,
    generation: crate::cursor::WalkGeneration,
) -> Result<(), ReplacementRefusal> {
    if proved.iter().any(|domain| domain.scope != answered.scope) {
        return Err(ReplacementRefusal::ProofOutsideScope);
    }
    if residual.iter().any(InventoryObligation::is_barrier) {
        return Err(ReplacementRefusal::BarrierResidual);
    }
    if residual.is_empty() {
        let own: Vec<_> = proved.iter().map(|d| (generation, d.clone())).collect();
        if !ProofIndex::new(&own).covers(generation, answered) {
            return Err(ReplacementRefusal::ResidueUnaccounted);
        }
    }
    Ok(())
}

/// Why an obligation is considered discharged.
///
/// Recorded rather than inferred so an audit can tell a re-enumeration from a
/// provider-native repair - and, once repair exists, so a discharge can be
/// attributed to the pass that earned it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum DischargeEvidence {
    /// A later accepted report proved a domain covering this obligation.
    CoveringWalk { domain: CoverageDomain },
    /// A repair pass re-read the object authoritatively, rebuilt its entry, and
    /// the consumer durably accepted the resulting existence notification.
    ///
    /// Both halves are recorded because neither alone suffices: an account
    /// recovery nobody was told about leaves the consumer unaware, and a
    /// published id with no successful account result merely repeats an id
    /// without proving the representation failure healed.
    RepairedAndPublished {
        attempt: bifrost_types::RepairAttemptId,
    },
    /// A repair pass proved the object is not owed at all - absent under a
    /// cursor bridge that will report its removal, or out of scope. Emits
    /// nothing to the consumer: absence from an old inventory snapshot is not a
    /// deletion to apply against current state.
    /// The free-form detail is support-only. Inspection without consent clears
    /// it while retaining the fact that irrelevance was proved.
    ProvedIrrelevant { detail: String },
    /// Superseded by the children it was split into. The parent is closed so it
    /// cannot be replayed or double-counted; the debt lives on in the children.
    ReplacedByChildren { children: Vec<ObligationKey> },
}

/// What the system will DO about an obligation.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum EntryPolicy {
    /// Eligible for automatic repair. Completed outcomes are counted only in
    /// the lineage budget, available through `DebtLedger::lineage_budget`.
    Automatic,
    /// Automatic work stopped. Still visible, still manually retryable, still
    /// blocking the completion sentinel. NOT abandonment.
    OperatorBlocked,
    /// An operator explicitly accepted this loss. The only terminal policy
    /// state, and the only one a human can put an obligation into.
    Waived {
        by: OperatorId,
        at_unix_seconds: UnixSeconds,
    },
}

impl EntryPolicy {
    #[must_use]
    pub fn is_waived(&self) -> bool {
        matches!(self, Self::Waived { .. })
    }
}

/// Identity supplied by the operator accepting one occurrence of loss.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorId(pub String);

impl From<String> for OperatorId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&str> for OperatorId {
    fn from(value: &str) -> Self {
        Self(value.into())
    }
}

/// Signed Unix seconds. All historical i64 values remain representable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnixSeconds(pub i64);

/// A barrier has no automatic repair attempt or lineage budget. It waits for
/// coverage or an operator decision before the scope can advance.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum BarrierPolicy {
    /// No operator decision has been recorded.
    Undecided,
    /// An operator explicitly stopped the walk.
    OperatorBlocked,
    /// An operator accepted this occurrence of loss.
    Waived {
        by: OperatorId,
        at_unix_seconds: UnixSeconds,
    },
}

impl BarrierPolicy {
    #[must_use]
    pub fn is_waived(&self) -> bool {
        matches!(self, Self::Waived { .. })
    }
}

/// Historical error evidence exposed by debt inspection.
///
/// A digest retains what an operator can inspect, without inventing causes or
/// live recovery advice after restart. Enterprise users need the recorded
/// failure, not a retry policy derived from a cause that was never observed.
#[derive(Debug, Clone)]
pub struct ErrorDigest {
    pub unsupported_reason: Option<bifrost_types::UnsupportedReason>,
    pub kind: bifrost_types::AccountErrorKind,
    pub scope: Option<bifrost_types::ErrorScope>,
    pub operation: Option<bifrost_types::AccountOperation>,
    pub provider: Option<bifrost_types::Provider>,
    pub protocol: Option<bifrost_types::Protocol>,
    pub diagnostics: bifrost_types::DiagnosticInfo,
}

impl From<&AccountError> for ErrorDigest {
    fn from(error: &AccountError) -> Self {
        Self {
            unsupported_reason: error.unsupported_reason(),
            kind: error.kind().clone(),
            scope: error.scope().cloned(),
            operation: error.operation(),
            provider: error.provider(),
            protocol: error.protocol(),
            diagnostics: error.diagnostics().clone(),
        }
    }
}

impl From<AccountError> for ErrorDigest {
    fn from(error: AccountError) -> Self {
        Self::from(&error)
    }
}

impl ErrorDigest {
    #[must_use]
    pub fn kind(&self) -> &bifrost_types::AccountErrorKind {
        &self.kind
    }
    #[must_use]
    pub fn scope(&self) -> Option<&bifrost_types::ErrorScope> {
        self.scope.as_ref()
    }
    #[must_use]
    pub fn operation(&self) -> Option<bifrost_types::AccountOperation> {
        self.operation
    }
    #[must_use]
    pub fn provider(&self) -> Option<bifrost_types::Provider> {
        self.provider
    }
    #[must_use]
    pub fn protocol(&self) -> Option<bifrost_types::Protocol> {
        self.protocol
    }
}

/// One obligation as the engine tracks it over time.
///
/// The KEY owns identity, policy and lineage; what is owed is the list of
/// [`Observation`]s, each one sighting of the gap in one domain. An entry is
/// open while any observation is open, and each observation is settled on its
/// own: a walk proof closes the observations it covers at their own
/// generations, and a repair result closes only the observation it was bound
/// to. One domain per entry could not hold two sightings of a key in disjoint
/// domains: whichever arrived last replaced the other, so a proof of one
/// closed the debt with the other never covered. Every single-domain rule
/// loses one of them somewhere (keeping the old domain, widening to the whole
/// scope, which lets a repair of one region close the rest, or raising only
/// the generation).
#[derive(Debug, Clone)]
pub struct LedgerEntry {
    pub key: ObligationKey,
    /// The highest walk generation any observation merged into this entry has
    /// carried, kept across partial closes and reopens. Gates nothing: every
    /// proof and repair test reads the observation's own generation. It exists
    /// so `latest_generation`, which seeds proof ordering after a restart, and
    /// the compaction audit never lose a stamp the ledger once held.
    pub generation: crate::cursor::WalkGeneration,
    pub proof: ProofStatus,
    pub policy: EntryPolicy,
    /// The ROOT of the lineage this obligation was split out of, when a repair
    /// pass narrowed a region into smaller pieces - always the root itself,
    /// never an intermediate. Retry budgeting follows the lineage, so an
    /// account cannot reset a budget by re-minting an equivalent obligation.
    /// The root need not still be an entry: it is an identity, not a link
    /// anything dereferences.
    pub parent: Option<ObligationKey>,
    pub first_seen_unix_seconds: i64,
    /// Never empty. While the entry is open, exactly its open observations;
    /// once it is discharged, the observations that were open when it closed,
    /// kept for audit and read for nothing else.
    pub(crate) observations: Vec<Observation>,
    /// Identified sightings a bound repair closed (see [`SightingId`]), kept
    /// across reopens so a later copy of the same report does not reopen
    /// what the repair answered. Capped at [`SIGHTING_HISTORY_CAP`].
    pub(crate) repaired: Vec<SightingId>,
}

/// One sighting of an obligation's gap: where a walk saw it, at which
/// generation, and how to repair it.
#[derive(Debug, Clone)]
pub struct Observation {
    /// The region whose enumeration raised this. Discharge compares against
    /// THIS, not against the scope: a later walk must actually cover the
    /// ground the gap was on.
    pub domain: CoverageDomain,
    /// Engine-issued walk generation that raised it. Orders proof events; does
    /// not itself prove coverage.
    pub generation: crate::cursor::WalkGeneration,
    /// The account-minted material a repair pass needs to address this.
    ///
    /// Retained because the executor cannot reconstruct a request without it:
    /// key, domain and error are engine- or diagnostic-level facts, and the
    /// error in particular must never be used as a repair descriptor because
    /// classifications and messages change between revisions. `None` for an
    /// obligation with no repair path.
    pub target: Option<InventoryRepairTarget>,
    pub last_error: ErrorDigest,
    /// Which evidence write this observation currently reflects. See
    /// [`EntryRevision`].
    pub(crate) revision: EntryRevision,
    /// The identified sightings this observation stands for: its own, and
    /// every one that coalesced into it. Empty for evidence that carries no
    /// identity (a report with no claim behind it, a barrier crossing, a row
    /// or token written before identities existed). See [`SightingId`].
    pub(crate) sightings: Vec<SightingId>,
}

/// Identity of one claim report, minted once when the report first enters a
/// coverage claim and kept by every copy of it: a fold into a successor, a
/// carried debt slot, a retired claim's receipt, a saved token.
///
/// It exists because one report reaches the ledger through several doors in
/// one attachment - a folded prefix's acknowledgement, the survivor's, a
/// replayed receipt of a retired claim, the carried copy a later publication
/// or reset ingests - and nothing else names it: a walk generation stamps a
/// walk, not a report, and a later attachment can reissue one. Random, so it
/// is unique across ledgers and attachments without coordination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct ReportOrigin(pub(crate) u128);

impl ReportOrigin {
    pub(crate) fn mint() -> Self {
        Self(uuid::Uuid::new_v4().as_u128())
    }
}

/// One obligation of one identified report: its origin and its position in
/// `report.obligations()` (barriers counted, so the ordinal is the same in
/// every representation). One report may name a key twice with different
/// repair targets, so the report origin alone is too coarse.
///
/// Admission of a sighting the entry already remembers is a no-op
/// ([`DebtLedger::upsert_evidence`]): no reopen, no fresh revision, no
/// generation raise. The entry remembers a sighting while an OPEN
/// observation holds it, and after a bound repair closed it (the entry's
/// `repaired` history). A sighting closed by a proof sweep is NOT
/// remembered: a claim ingests its reports in order, and a proof earlier in
/// the survivor's claim than a degraded report a folded prefix already
/// admitted must leave that report owed when the survivor reaches it, so
/// the survivor re-admits it. A later duplicate of a proof-closed sighting
/// therefore still costs one redundant repair; a duplicate of an open or
/// repaired one costs nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SightingId {
    pub(crate) origin: ReportOrigin,
    pub(crate) ordinal: u32,
}

/// How many sighting identities one observation's alias list, and one
/// entry's repaired history, keep. Eviction drops the oldest identity only,
/// never evidence: a duplicate of an evicted identity is admitted as fresh,
/// which costs a redundant repair and never loses debt.
pub(crate) const SIGHTING_HISTORY_CAP: usize = 32;

fn remember(list: &mut Vec<SightingId>, ids: impl IntoIterator<Item = SightingId>) {
    for id in ids {
        if !list.contains(&id) {
            list.push(id);
        }
    }
    if list.len() > SIGHTING_HISTORY_CAP {
        let excess = list.len() - SIGHTING_HISTORY_CAP;
        list.drain(..excess);
    }
}

impl Observation {
    /// The binding a repair planned against this observation carries.
    #[must_use]
    pub fn repair_binding(&self) -> RepairBinding {
        RepairBinding {
            revision: self.revision,
            generation: self.generation,
        }
    }

    /// Whether `other` is the same evidence: same ground and the same repair
    /// descriptor, so one repair answers both and one proof covers both.
    /// Value-equal domains with different targets stay apart (two unnamed
    /// snapshots compare equal as values while denoting different pages).
    pub(crate) fn same_evidence(&self, other: &Self) -> bool {
        self.domain == other.domain && self.target == other.target
    }
}

/// One repair a pass may plan: an open observation with a target, on an
/// entry whose policy still retries.
#[derive(Debug, Clone, Copy)]
pub struct RepairCandidate<'a> {
    pub key: &'a ObligationKey,
    pub domain: &'a CoverageDomain,
    pub target: &'a InventoryRepairTarget,
    pub binding: RepairBinding,
}

/// Identity of one evidence write to one ledger observation: what a repair
/// result is bound to.
///
/// A repair pass plans against an entry and its result arrives later. The
/// walk generation cannot tell whether the entry it lands on is still the one
/// planned against: rediscovery keeps the MAXIMUM generation while replacing
/// the target, a prior attachment's receipt can carry a generation this
/// attachment's walks have not reached (so a genuinely newer observation from
/// an already issued walk lands UNDER it and changes nothing the generation
/// shows), and a byte-identical replay is indistinguishable from a fresh
/// observation. So every write that can change what an entry owes - insert,
/// rediscovery, replayed or imported receipt evidence, a split's children, a
/// crossed barrier - stamps a fresh revision, and a repair result applies only
/// to the exact revision it read. That holds even when an admission coalesces
/// into an identical observation (same domain, target and generation): the
/// generation stamps a walk and the target a repair route, so neither names a
/// sighting, and a negative result read before a re-sighting must not close
/// it. Only a copy of a sighting the entry already remembers by identity
/// ([`SightingId`]) stamps nothing, because it is not an admission. A refused
/// result leaves the entry open, and
/// the next pass plans against what the entry now holds: a redundant repair at
/// worst, never a discharge of debt the repair did not address.
///
/// Process-unique, never encoded. A decoded entry gets a fresh one, so a
/// result planned against one writer's ledger can never match an entry of
/// another, even of the same account after a reattach.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntryRevision(u64);

impl EntryRevision {
    pub(crate) fn fresh() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        Self(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }
}

/// What a repair result was planned against: the entry's revision, and the
/// walk generation a split stamps its residual children and proofs with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RepairBinding {
    pub(crate) revision: EntryRevision,
    pub(crate) generation: crate::cursor::WalkGeneration,
}

impl RepairBinding {
    #[must_use]
    pub fn generation(&self) -> crate::cursor::WalkGeneration {
        self.generation
    }

    /// A binding no ledger entry holds.
    #[cfg(test)]
    pub(crate) fn for_test(generation: u64) -> Self {
        Self {
            revision: EntryRevision::fresh(),
            generation: crate::cursor::WalkGeneration::for_test(generation),
        }
    }
}

impl LedgerEntry {
    /// A fresh open entry holding one observation.
    fn open(
        key: ObligationKey,
        observation: Observation,
        policy: EntryPolicy,
        parent: Option<ObligationKey>,
        now: i64,
    ) -> Self {
        Self {
            key,
            generation: observation.generation,
            proof: ProofStatus::Unresolved,
            policy,
            parent,
            first_seen_unix_seconds: now,
            observations: vec![observation],
            repaired: Vec::new(),
        }
    }

    /// Strip from `incoming` every sighting identity this entry remembers
    /// (held by an open observation, or closed by a bound repair), dropping
    /// an identified observation left with none. An observation that never
    /// carried an identity is kept: it cannot be told from fresh evidence.
    fn forget_remembered(&self, incoming: &mut Vec<Observation>) {
        let open = self.is_open();
        let remembered = |id: &SightingId| {
            self.repaired.contains(id)
                || (open
                    && self
                        .observations
                        .iter()
                        .any(|held| held.sightings.contains(id)))
        };
        incoming.retain_mut(|observation| {
            if observation.sightings.is_empty() {
                return true;
            }
            observation.sightings.retain(|id| !remembered(id));
            !observation.sightings.is_empty()
        });
    }

    /// See the field. Never empty.
    #[must_use]
    pub fn observations(&self) -> &[Observation] {
        &self.observations
    }

    /// The scope this entry is filed under: its first observation's. Every
    /// built-in producer mints a key inside one scope, so this is the key's
    /// scope. `completion_permitted` still tests every observation. The
    /// compaction audit does not: a key with sightings in two scopes is
    /// folded under the scope of whichever sighting was still open when it
    /// closed, so its attribution follows the order the sightings closed in.
    /// Accepted while no producer mints such a key; one that does needs the
    /// audit to fold per closed sighting.
    #[must_use]
    pub fn scope(&self) -> &CursorScope {
        &self.observations[0].domain.scope
    }

    /// Add one observation to an OPEN entry (or to one whose observations
    /// were just cleared for a reopen).
    ///
    /// The same evidence (`Observation::same_evidence`) coalesces: the kept
    /// observation takes the newer generation, so an older proof cannot close
    /// the newer sighting. Anything else is held beside what is there, so a
    /// provider that rotates its repair token per walk grows the list until
    /// a covering proof or the repairs drain it; that is the price of never
    /// letting one sighting stand in for another. Either way the revision is
    /// fresh: see [`EntryRevision`].
    fn merge(&mut self, mut incoming: Observation) {
        incoming.revision = EntryRevision::fresh();
        self.generation = self.generation.max(incoming.generation);
        match self
            .observations
            .iter_mut()
            .find(|held| held.same_evidence(&incoming))
        {
            Some(held) => {
                held.generation = held.generation.max(incoming.generation);
                held.last_error = incoming.last_error;
                held.revision = incoming.revision;
                remember(&mut held.sightings, incoming.sightings);
            }
            None => {
                let sightings = std::mem::take(&mut incoming.sightings);
                remember(&mut incoming.sightings, sightings);
                self.observations.push(incoming);
            }
        }
    }

    /// Admit observations into an existing entry: merged into an open one,
    /// or replacing a discharged one's closed list as it reopens. Policy,
    /// lineage and first sighting are kept, and so is the generation
    /// high-water.
    fn reopen_or_merge(&mut self, incoming: Vec<Observation>) {
        if incoming.is_empty() {
            return;
        }
        if !self.is_open() {
            self.observations.clear();
            self.proof = ProofStatus::Unresolved;
        }
        for observation in incoming {
            self.merge(observation);
        }
    }

    fn bound(&self, binding: RepairBinding) -> Option<&Observation> {
        if !self.is_open() {
            return None;
        }
        self.observations
            .iter()
            .find(|observation| observation.revision == binding.revision)
    }

    /// Close the open observation `binding` names; the entry discharges with
    /// `evidence` when none is left. The caller has checked the binding.
    /// Its sightings join the `repaired` history: one repair answered every
    /// alias the observation holds, since coalescing requires the same domain
    /// and target and refreshes the revision a result binds to.
    fn close_bound(&mut self, binding: RepairBinding, evidence: DischargeEvidence) {
        let Some(answered) = self.bound(binding) else {
            return;
        };
        let answered = answered.sightings.clone();
        remember(&mut self.repaired, answered);
        if self.observations.len() == 1 {
            self.proof = ProofStatus::Discharged { evidence };
        } else {
            self.observations
                .retain(|observation| observation.revision != binding.revision);
        }
    }

    /// Whether `scope` holds any of this entry's observations.
    fn touches(&self, scope: &CursorScope) -> bool {
        self.observations
            .iter()
            .any(|observation| observation.domain.scope == *scope)
    }

    /// Whether this entry still blocks a backfill completion sentinel.
    ///
    /// Waived entries do not block: an operator accepted the loss, and the
    /// point of the waiver is to let a scope finish. They remain `Unresolved`
    /// forever regardless, which is what keeps the audit honest.
    #[must_use]
    pub fn blocks_completion(&self) -> bool {
        match self.proof {
            ProofStatus::Discharged { .. } => false,
            ProofStatus::Unresolved => !self.policy.is_waived(),
        }
    }

    #[must_use]
    pub fn is_open(&self) -> bool {
        matches!(self.proof, ProofStatus::Unresolved)
    }
}

/// A walk that could not advance, recorded separately from the debt ledger.
///
/// A barrier is not debt behind an advanced cursor - no checkpoint was accepted
/// past it, so there is nothing durable it could hang off. But writing nothing
/// at all leaves the scope with no memory: a restart forgets the walk keeps
/// hitting the same wall, attempt history resets, operator visibility vanishes
/// between sessions, and there is no object for an operator to waive. So the
/// blocked progress itself is the durable thing.
///
/// A waived barrier authorizes a later walk to cross only through
/// `cross_waived_barriers`, which atomically converts the incident into an
/// unresolved-but-waived ledger entry. The waiver converts blocked progress
/// into declared accepted loss; it never makes the engine simply forget.
#[derive(Debug, Clone)]
pub struct BarrierIncident {
    pub key: ObligationKey,
    pub domain: CoverageDomain,
    pub generation: crate::cursor::WalkGeneration,
    pub failure_label: String,
    pub evidence: ErrorDigest,
    pub policy: BarrierPolicy,
    /// The last checkpoint the walk accepted before the barrier, if any.
    /// This observed position may precede consumer acknowledgement. Later
    /// walks resume from durable checkpoint rows. An account schema clear
    /// drops the observation even if it never had a durable row.
    pub resume_from: Option<bifrost_types::Checkpoint>,
}

/// A durable obligation to reconcile the consumer's previous baseline.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RebaselineDemand {
    /// Identity of this reset or establishment obligation.
    pub id: uuid::Uuid,
    pub target: RebaselineTarget,
    pub reason: RebaselineReason,
    /// For a scope demand that is a child of the account demand: the
    /// namespace the evidence that created it bound the scope to. Recorded
    /// so a later discovery can resolve an absent child without
    /// reclassifying a historical scope (`TopologyEvidence::presence`).
    pub namespace: Option<bifrost_types::NamespaceId>,
}

/// Account-wide discovery or one scope's installed view.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RebaselineTarget {
    Account,
    Scope(CursorScope),
}

/// Why the engine could no longer trust continuation of the consumer baseline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RebaselineReason {
    UnreadableLedger,
    SchemaReset,
    RestartScope,
    MissingCheckpoint,
    UntrustedInventoryResume,
    /// An installed baseline lost continuity, or a repaired child of an
    /// account demand can no longer prove descent from its settled sweep.
    UnprovenContinuation,
    /// Live change data of the scope was lost before any consumer committed
    /// it: the last receiver that could hold it departed, or it was sent
    /// while no numbered receiver was live. A later acknowledgement can
    /// commit past it, so only a sweep shows the consumer what it missed.
    DeliveryGap,
    /// Ordinary backfill may expose objects absent from the live baseline.
    InventorySighting,
}

impl RebaselineDemand {
    pub(crate) fn new(target: RebaselineTarget, reason: RebaselineReason) -> Self {
        Self {
            id: uuid::Uuid::new_v4(),
            target,
            reason,
            namespace: None,
        }
    }
}

/// Per-account accumulated debt.
///
/// Ordered map so enumeration is deterministic - operator output and test
/// assertions both depend on it.
#[derive(Debug, Clone, Default)]
pub struct DebtLedger {
    entries: BTreeMap<ObligationKey, LedgerEntry>,
    barriers: BTreeMap<ObligationKey, BarrierIncident>,
    /// Domains proved complete, with the generation that proved them. Retained
    /// because coverage discharges by UNION: repartitioning can leave old debt
    /// covered by two later windows and by neither alone.
    proved: Vec<(crate::cursor::WalkGeneration, CoverageDomain)>,
    /// Terminal history that no longer has an entry, per scope.
    ///
    /// A `Vec` with a linear lookup rather than a map, because `CursorScope` is
    /// a `#[non_exhaustive]` public enum in `bifrost-types` with no `Ord`, and
    /// the count of scopes on one account is small enough that a scan is not
    /// the interesting cost. Order is deterministic: scopes are appended in the
    /// order compaction first encounters them, and compaction walks `entries`
    /// in key order.
    compacted: Vec<(CursorScope, DischargeAudit)>,
    /// One retry budget per lineage that still has a RETAINED member, keyed by
    /// lineage id. See [`LineageBudget`].
    ///
    /// Membership is decided by the lineage id alone, never by proof or
    /// policy: a lineage whose members are all discharged, waived or blocked
    /// keeps its row, so a member that rejoins it later inherits the budget
    /// instead of a fresh one. `settle_lineages` restores every invariant on
    /// this table after each mutation.
    lineages: BTreeMap<ObligationKey, LineageBudget>,
    /// Scopes a provider deletion retired whose backfill rows are not yet
    /// confirmed gone. A `Vec` for the same reason `compacted` is one
    /// (`CursorScope` has no `Ord`); one entry per scope. Only a deletion owes
    /// this lane; a restart owes the change lane alone (see
    /// `change_purges_owed`).
    ///
    /// Durable, and written in the same ledger write that carries the
    /// deletion's retired debt, because the failure it guards outlives the
    /// attachment: a folder deleted while the store refused the delete, then
    /// recreated under the same id, would otherwise read back its
    /// predecessor's resume row or completion marker and skip its cold-start
    /// walk. A mark is removed only once the rows are gone AND the removal
    /// itself is durable, and the writer reads or writes no backfill row of a
    /// marked scope before settling it, so a settled-late purge can never
    /// delete a row written after the deletion.
    backfill_purges_owed: Vec<CursorScope>,
    /// The change-lane twin of `backfill_purges_owed`: scopes whose change
    /// cursor is condemned and whose delete is not confirmed. Two owners mark
    /// it: a provider deletion (a recreated folder that resumed from its
    /// predecessor's cursor would skip a baseline its consumer never
    /// received), and a restart whose reset could not delete the row (a later
    /// attachment that resumed from the condemned cursor would skip the
    /// re-establishment the restart demanded).
    ///
    /// The lanes are owed and settled independently, because one lane's
    /// refused delete must not make the other lane's rows unreadable too: the
    /// change read gates attach, and a folder whose backfill rows the store
    /// keeps refusing to delete must not keep the account from attaching.
    ///
    /// Envelope version 20 wrote the backfill table only. Its marks are read
    /// as owing the change cursor too: the mark wins. A binary of that version
    /// could persist a replacement cursor under its mark, so the upgrade can
    /// cost that recreated folder one re-establishment, never a resume from
    /// the deleted folder.
    change_purges_owed: Vec<CursorScope>,
    // Separate from bare marks so clears and lineage begins cannot discharge
    // an ingress retirement whose store operation still needs to land.
    retirements_owed: [Vec<(CursorScope, crate::RetirementOp)>; 2],
    rebaseline_demands: Vec<RebaselineDemand>,
    /// Children of the outstanding account demand repaired under a trusted
    /// continuation, with their namespace binding. Distinct from removal: a
    /// child resolved as absent is in neither list. Any write that reopens a
    /// scope's baseline drops it here; the account clear empties it.
    rebaseline_repaired: Vec<(CursorScope, bifrost_types::NamespaceId)>,
    /// Undo records in staging order, durable even if an abort never runs.
    pub(crate) staged_rebaselines: Vec<StagedRebaseline>,
    /// Keys a topology marker may have listed with a namespace binding.
    /// Kept independently of reconciliation debt because the consumer's
    /// projection outlives both the demand and the delivery gate.
    pub(crate) topology_listed: Vec<CursorScope>,
    /// Scopes exposed to live delivery in an attachment that has not closed cleanly.
    pub(crate) live_exposure: Vec<CursorScope>,
    /// Directive restarts declined before a change retirement could run.
    pub(crate) restart_intents: Vec<CursorScope>,
}

/// One lane of an owed purge (a provider deletion owes both, a restart the
/// change lane). See
/// `DebtLedger::purges_owed`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PurgeLane {
    /// The scope's backfill rows, completion marker included.
    Backfill,
    /// The scope's change cursor.
    Change,
}

impl PurgeLane {
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Backfill => 0,
            Self::Change => 1,
        }
    }

    /// Both lanes, in a fixed order.
    pub const ALL: [PurgeLane; 2] = [PurgeLane::Backfill, PurgeLane::Change];
}

/// Sticky debt admission cannot discharge obligations or change operator policy.
pub(crate) struct AccruingLedger<'a>(&'a mut DebtLedger);

impl AccruingLedger<'_> {
    pub(crate) fn ingest_debt_only(
        &mut self,
        stamped: &crate::cursor::coverage::StampedReport,
        now: i64,
    ) {
        self.0.ingest_stamped_debt(stamped, now);
    }

    pub(crate) fn replay_ack_debt(&mut self, report: &DebtLedger, now: i64) {
        self.0.replay_ack_report(report, now, false);
    }

    pub(crate) fn admit_folded_debt(&mut self, receipt: &[DebtLedger], now: i64) {
        self.0.admit_folded_debt(receipt, now);
    }
}

/// Incidents, proof and policy are private candidates until their store operation succeeds.
#[must_use]
pub(crate) struct StagedLedger(DebtLedger);

impl StagedLedger {
    pub(crate) fn commit(self, ledger: &mut DebtLedger) {
        *ledger = self.0;
    }
}

impl std::ops::Deref for StagedLedger {
    type Target = DebtLedger;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl std::ops::DerefMut for StagedLedger {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0
    }
}

/// Ownership and undo for a demand written by a replacement in staging.
#[derive(Debug, Clone)]
pub(crate) struct StagedRebaseline {
    pub(crate) attempt: uuid::Uuid,
    pub(crate) scope: CursorScope,
    pub(crate) staged: uuid::Uuid,
    pub(crate) prior: StagedRebaselinePrior,
}

/// What a scope demand staged by a reattach attempt replaced, so its abort
/// can put it back (`DebtLedger::unstage_rebaseline_demand`).
#[derive(Debug, Clone)]
pub(crate) enum StagedRebaselinePrior {
    /// No demand and no repaired child for the scope.
    Nothing,
    /// An outstanding demand, restored verbatim (id and binding), so an
    /// attempt the live incarnation runs for it can still settle it.
    Demand(RebaselineDemand),
    /// A repaired child of the account demand, with its binding.
    Repaired(bifrost_types::NamespaceId),
}

impl DebtLedger {
    pub(crate) fn stage_rebaseline_demand(
        &mut self,
        attempt: uuid::Uuid,
        scope: CursorScope,
        demand: RebaselineDemand,
    ) {
        let prior = if let Some(previous) = self
            .rebaseline_demands
            .iter()
            .find(|previous| previous.target == demand.target)
        {
            // An earlier attempt's delayed abort cannot touch this new id.
            // Inherit its undo so abort order cannot resurrect its demand.
            let mut prior = StagedRebaselinePrior::Demand(previous.clone());
            if let Some(entry) = self
                .staged_rebaselines
                .iter()
                .find(|entry| entry.attempt != attempt && entry.staged == previous.id)
            {
                prior = entry.prior.clone();
                // Walk backwards only. The earlier attempt may have staged
                // the same scope more than once before we inherited its undo.
                for older in self.staged_rebaselines.iter().rev() {
                    if matches!(&prior, StagedRebaselinePrior::Demand(d) if d.id == older.staged) {
                        prior = older.prior.clone();
                    }
                }
            }
            prior
        } else if let Some((_, namespace)) = self
            .rebaseline_repaired
            .iter()
            .find(|(repaired, _)| *repaired == scope)
        {
            StagedRebaselinePrior::Repaired(namespace.clone())
        } else {
            StagedRebaselinePrior::Nothing
        };
        self.staged_rebaselines.push(StagedRebaseline {
            attempt,
            scope,
            staged: demand.id,
            prior,
        });
        self.put_rebaseline_demand(demand);
    }

    /// Remove every matching record, including ones whose demand moved on.
    /// The id check keeps a later live demand or settlement in place.
    pub(crate) fn rollback_staged_rebaselines(&mut self, attempt: Option<uuid::Uuid>) -> bool {
        let (rollback, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut self.staged_rebaselines)
            .into_iter()
            .partition(|entry| attempt.is_none_or(|attempt| entry.attempt == attempt));
        self.staged_rebaselines = keep;
        let changed = !rollback.is_empty();
        for entry in rollback.into_iter().rev() {
            self.unstage_rebaseline_demand(&entry.scope, entry.staged, entry.prior);
        }
        changed
    }

    pub(crate) fn confirm_staged_rebaselines(&mut self, attempt: uuid::Uuid) -> bool {
        let count = self.staged_rebaselines.len();
        self.staged_rebaselines
            .retain(|entry| entry.attempt != attempt);
        count != self.staged_rebaselines.len()
    }

    /// Outstanding account and scope rebaselines, in ledger order.
    pub fn rebaseline_demands(&self) -> &[RebaselineDemand] {
        &self.rebaseline_demands
    }

    pub(crate) fn put_rebaseline_demand(&mut self, mut demand: RebaselineDemand) {
        if let RebaselineTarget::Scope(scope) = &demand.target {
            // A reopened baseline is no longer repaired. It keeps its parent
            // binding so a later absence can still resolve it.
            if let Some(at) = self
                .rebaseline_repaired
                .iter()
                .position(|(repaired, _)| repaired == scope)
            {
                let (_, namespace) = self.rebaseline_repaired.remove(at);
                demand.namespace.get_or_insert(namespace);
            }
            if demand.namespace.is_none() {
                demand.namespace = self
                    .rebaseline_demands
                    .iter()
                    .find(|current| current.target == demand.target)
                    .and_then(|current| current.namespace.clone());
            }
        }
        if let Some(current) = self
            .rebaseline_demands
            .iter_mut()
            .find(|current| current.target == demand.target)
        {
            *current = demand;
        } else {
            self.rebaseline_demands.push(demand);
        }
    }

    /// Undo a scope demand an aborted reattach staged: if `scope`'s
    /// outstanding demand is still `staged`, put back what it replaced (an
    /// outstanding demand verbatim, a repaired child, or nothing). Answers
    /// whether the ledger changed. A repaired child is only restored while an
    /// account demand still stands to own it.
    fn unstage_rebaseline_demand(
        &mut self,
        scope: &CursorScope,
        staged: uuid::Uuid,
        prior: StagedRebaselinePrior,
    ) -> bool {
        let target = RebaselineTarget::Scope(scope.clone());
        let Some(at) = self
            .rebaseline_demands
            .iter()
            .position(|demand| demand.target == target && demand.id == staged)
        else {
            return false;
        };
        match prior {
            StagedRebaselinePrior::Demand(demand) => self.rebaseline_demands[at] = demand,
            StagedRebaselinePrior::Repaired(namespace) => {
                self.rebaseline_demands.remove(at);
                if self
                    .rebaseline_demands
                    .iter()
                    .any(|demand| demand.target == RebaselineTarget::Account)
                {
                    self.rebaseline_repaired.push((scope.clone(), namespace));
                }
            }
            StagedRebaselinePrior::Nothing => {
                self.rebaseline_demands.remove(at);
            }
        }
        true
    }

    pub(crate) fn rebaseline_after_account_clear(&mut self, reason: RebaselineReason) {
        // The new account baseline supersedes every old scope's view.
        self.rebaseline_demands.clear();
        self.rebaseline_repaired.clear();
        self.put_rebaseline_demand(RebaselineDemand::new(RebaselineTarget::Account, reason));
    }

    pub(crate) fn accrue(&mut self) -> AccruingLedger<'_> {
        AccruingLedger(self)
    }

    pub(crate) fn stage(&self) -> StagedLedger {
        StagedLedger(self.clone())
    }

    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inspection without support consent. User-safe text and bounded tokens
    /// remain available; support-only free text stays in the durable ledger.
    pub(crate) fn without_support_text(mut self) -> Self {
        for entry in self.entries.values_mut() {
            // Repair evidence may contain provider or object text too. Users
            // inspecting sync debt have not consented to a support export.
            if let ProofStatus::Discharged {
                evidence: DischargeEvidence::ProvedIrrelevant { detail },
            } = &mut entry.proof
            {
                detail.clear();
            }
            for observation in &mut entry.observations {
                observation
                    .last_error
                    .diagnostics
                    .text
                    .retain(bifrost_types::DiagnosticText::is_user_safe);
            }
        }
        for barrier in self.barriers.values_mut() {
            barrier
                .evidence
                .diagnostics
                .text
                .retain(bifrost_types::DiagnosticText::is_user_safe);
        }
        self
    }

    /// Include terminal entries and compacted history: compaction must not
    /// reset the durable ordering when the last open obligation disappears.
    // Compacted audits are never evicted: audit_for appends one per scope and
    // fold_discharged merges into it. An empty proved set therefore cannot lose
    // the highest compacted generation. If audits become bounded, persist a
    // separate high-water mark before adding eviction (and version its codec).
    pub(crate) fn latest_generation(&self) -> crate::cursor::WalkGeneration {
        self.entries
            .values()
            .map(|entry| entry.generation)
            .chain(self.barriers.values().map(|barrier| barrier.generation))
            .chain(self.proved.iter().map(|(generation, _)| *generation))
            .chain(
                self.compacted
                    .iter()
                    .map(|(_, audit)| audit.latest_generation),
            )
            .max()
            .unwrap_or_else(super::PendingCoverage::initial_generation)
    }

    /// Rebuild a ledger from durable parts.
    ///
    /// The one door into the private maps that does not go through `ingest`,
    /// and deliberately crate-private: it exists for
    /// [`crate::cursor::ledger_envelope::decode_ledger`], which is the only
    /// caller that legitimately holds a whole ledger's state without having
    /// folded a report to get it. Keeping it out of the public surface is what
    /// preserves "no protocol crate may construct ledger state" - a consumer
    /// restores a ledger by decoding bytes this engine wrote, never by
    /// asserting one.
    ///
    /// Takes the parts VERBATIM: nothing is settled or healed here. The codec
    /// calls [`Self::validate_lineages`] on the result and refuses a row that
    /// fails it, because repairing contradictory durable state would mean
    /// choosing which half of the contradiction to believe.
    pub(crate) fn from_parts(
        entries: BTreeMap<ObligationKey, LedgerEntry>,
        barriers: BTreeMap<ObligationKey, BarrierIncident>,
        proved: Vec<(crate::cursor::WalkGeneration, CoverageDomain)>,
        compacted: Vec<(CursorScope, DischargeAudit)>,
        lineages: BTreeMap<ObligationKey, LineageBudget>,
        backfill_purges_owed: Vec<CursorScope>,
        change_purges_owed: Vec<CursorScope>,
    ) -> Self {
        Self {
            entries,
            barriers,
            proved,
            compacted,
            lineages,
            backfill_purges_owed,
            change_purges_owed,
            retirements_owed: Default::default(),
            rebaseline_demands: Vec::new(),
            rebaseline_repaired: Vec::new(),
            staged_rebaselines: Vec::new(),
            topology_listed: Vec::new(),
            live_exposure: Vec::new(),
            restart_intents: Vec::new(),
        }
    }

    fn purge_table(&self, lane: PurgeLane) -> &Vec<CursorScope> {
        match lane {
            PurgeLane::Backfill => &self.backfill_purges_owed,
            PurgeLane::Change => &self.change_purges_owed,
        }
    }

    fn purge_table_mut(&mut self, lane: PurgeLane) -> &mut Vec<CursorScope> {
        match lane {
            PurgeLane::Backfill => &mut self.backfill_purges_owed,
            PurgeLane::Change => &mut self.change_purges_owed,
        }
    }

    /// Scopes whose `lane` still owes a purge (a provider deletion's, or on
    /// the change lane a restart's), in their
    /// durable order. See the `backfill_purges_owed` and `change_purges_owed`
    /// fields.
    #[must_use]
    pub fn purges_owed(&self, lane: PurgeLane) -> &[CursorScope] {
        self.purge_table(lane)
    }

    #[must_use]
    pub fn purge_owed(&self, scope: &CursorScope, lane: PurgeLane) -> bool {
        self.purge_table(lane).contains(scope)
    }

    /// Record that `scope`'s `lane` rows must be gone before anything reads or
    /// writes that lane again. Idempotent.
    pub(crate) fn owe_purge(&mut self, scope: &CursorScope, lane: PurgeLane) {
        if !self.purge_owed(scope, lane) {
            self.purge_table_mut(lane).push(scope.clone());
        }
    }

    /// A provider deletion owes both lanes. The writer owes them through
    /// `FencedStore::accrue`, which journals the marks.
    #[cfg(test)]
    pub(crate) fn owe_deletion_purge(&mut self, scope: &CursorScope) {
        for lane in PurgeLane::ALL {
            self.owe_purge(scope, lane);
        }
    }

    /// Ingress retirements still owed on this lane, in durable order.
    pub fn retirements_owed(&self, lane: PurgeLane) -> &[(CursorScope, crate::RetirementOp)] {
        &self.retirements_owed[lane.index()]
    }

    pub(crate) fn owed_retirement(
        &self,
        scope: &CursorScope,
        lane: PurgeLane,
    ) -> Option<crate::RetirementOp> {
        self.retirements_owed(lane)
            .iter()
            .find_map(|(owed, op)| (owed == scope).then_some(*op))
    }

    pub(crate) fn owe_retirement(
        &mut self,
        scope: CursorScope,
        lane: PurgeLane,
        op: crate::RetirementOp,
    ) {
        let owed = &mut self.retirements_owed[lane.index()];
        if let Some((_, current)) = owed.iter_mut().find(|(existing, _)| *existing == scope) {
            // Applying the newer op also satisfies the older one at the store.
            *current = (*current).max(op);
        } else {
            owed.push((scope, op));
        }
    }

    /// Release only intent covered by the successful store operation.
    pub(crate) fn settle_retirement(
        &mut self,
        scope: &CursorScope,
        lane: PurgeLane,
        applied: crate::RetirementOp,
    ) {
        self.retirements_owed[lane.index()].retain(|(owed, op)| owed != scope || *op > applied);
    }

    pub(crate) fn record_restart_intent(&mut self, scope: &CursorScope) {
        if !self.restart_intents.contains(scope) {
            self.restart_intents.push(scope.clone());
        }
    }

    pub(crate) fn discharge_restart_intent(&mut self, scope: &CursorScope) {
        self.restart_intents.retain(|owed| owed != scope);
    }

    pub(crate) fn settle_purge(&mut self, scope: &CursorScope, lane: PurgeLane) {
        self.purge_table_mut(lane).retain(|owed| owed != scope);
    }

    /// Release obligations after a committed lane purge. Releasing a
    /// provisional birth mark without deleting its row uses `settle_purge`.
    pub(crate) fn settle_deleted_row(&mut self, scope: &CursorScope, lane: PurgeLane) {
        self.settle_purge(scope, lane);
        if lane == PurgeLane::Change {
            self.discharge_restart_intent(scope);
        }
    }

    /// What an account schema clear does to this ledger, applied to the ledger
    /// the clear writes atomically with it.
    ///
    /// Debt and barrier incidents survive: the operator's block or waiver is a
    /// decision about the account's mail that an engine-internal recovery does
    /// not get to revoke, and an incident is released the way debt is, by a
    /// covering proof or an operator waiver. What cannot survive is anything
    /// that names a row the clear deleted. A barrier's `resume_from` is such a
    /// position, under rows that are gone and possibly in the old encoding, so
    /// it is dropped; the replacement walk refreshes it if it meets the wall
    /// again. Bare owed purge marks, a deletion's or a reset's, are discharged
    /// by the clear itself.
    ///
    /// Owed retirement ops are NOT, and must not be: an op whose
    /// `invalidate_scope` is stalled or unconfirmed can still land after the
    /// clear, and the store's per-lane high-water mark stops only a repeat of
    /// an op already applied. Kept owed, the op keeps every read and write of
    /// its lane gated until it confirms, so no replacement row exists for the
    /// late invalidation to delete. (The attach-time discard of an unreadable
    /// ledger writes a fresh ledger without them, but it runs under a new
    /// attachment claim before this attachment submits anything, and an older
    /// attachment's stalled call carries a fence the store then refuses.)
    pub(crate) fn forget_cleared_rows(&mut self) {
        for barrier in self.barriers.values_mut() {
            barrier.resume_from = None;
        }
        self.backfill_purges_owed.clear();
        self.change_purges_owed.clear();
        self.restart_intents.clear();
    }

    /// The per-lineage budgets, in their durable order. Crate-private for the
    /// codec, like `proved` and `compacted`.
    pub(crate) fn lineages(&self) -> &BTreeMap<ObligationKey, LineageBudget> {
        &self.lineages
    }

    /// Check the lineage invariants `settle_lineages` maintains, without
    /// repairing anything.
    ///
    /// Every entry's parent is flat (it names neither itself nor an entry that
    /// has a parent - which also rules out every chain and cycle); every
    /// entry's lineage has a row; every row has a retained member; and every
    /// open `Automatic` member belongs to an unexhausted row. A parent naming an
    /// ABSENT key is legal: that is a root compaction folded.
    pub(crate) fn validate_lineages(&self) -> Result<(), String> {
        let mut live: BTreeSet<&ObligationKey> = BTreeSet::new();
        for entry in self.entries.values() {
            if let Some(parent) = &entry.parent {
                if *parent == entry.key {
                    return Err("an entry names itself as its lineage root".into());
                }
                if self
                    .entries
                    .get(parent)
                    .is_some_and(|root| root.parent.is_some())
                {
                    return Err("an entry's lineage root is not a root".into());
                }
            }
            let lineage = lineage_id(entry);
            live.insert(lineage);
            let Some(budget) = self.lineages.get(lineage) else {
                return Err("an entry's lineage has no budget row".into());
            };
            if !entry.is_open() {
                continue;
            }
            if matches!(entry.policy, EntryPolicy::Automatic) && budget.exhausted {
                return Err("an automatic entry sits in an exhausted lineage".into());
            }
        }
        if self.lineages.keys().any(|lineage| !live.contains(lineage)) {
            return Err("a lineage budget row has no retained member".into());
        }
        Ok(())
    }

    /// The retained entry's lineage budget. A folded or unknown key has none.
    /// Counts completed outcomes, never work merely started.
    #[must_use]
    pub fn lineage_budget(&self, key: &ObligationKey) -> Option<&LineageBudget> {
        self.entries
            .get(key)
            .and_then(|entry| self.lineages.get(lineage_id(entry)))
    }

    /// The per-scope audit table, in its durable order.
    ///
    /// Crate-private for the same reason `proved` is: it is a consequence of
    /// compaction, not a query. The codec needs it because dropping it on
    /// restart would silently reset an account's discharged count to zero and
    /// make the root unverifiable forever after.
    pub(crate) fn compacted(&self) -> &[(CursorScope, DischargeAudit)] {
        &self.compacted
    }

    /// The compacted terminal history for `scope`, if any has been folded.
    ///
    /// `None` and a zero-count audit mean the same thing to a reader; the
    /// distinction is only that nothing has ever compacted for that scope.
    #[must_use]
    pub fn discharge_audit(&self, scope: &CursorScope) -> Option<&DischargeAudit> {
        self.compacted
            .iter()
            .find(|(candidate, _)| candidate == scope)
            .map(|(_, audit)| audit)
    }

    /// The retained proofs, with the generation that proved each.
    ///
    /// Not public for the same reason the field is not: proof retention is an
    /// engine-internal consequence of `record_proof`, not a query. The codec
    /// needs it because a restart that forgets a retained proof re-opens debt
    /// a later partial walk can no longer discharge by union.
    pub(crate) fn proved(&self) -> &[(crate::cursor::WalkGeneration, CoverageDomain)] {
        &self.proved
    }

    /// Whether this ledger holds nothing worth persisting.
    ///
    /// The audit table counts. A ledger whose entries have all been compacted
    /// away still carries the only surviving record that they existed, and a
    /// caller that skips writing an "empty" ledger would erase exactly the
    /// history compaction was supposed to preserve.
    ///
    /// The contract is "every durable part is empty", so `true` means the
    /// ledger encodes the same as `DebtLedger::default()` and a backend may
    /// treat an empty ledger and an absent row (which `get_ledger` reads back
    /// as the default) interchangeably. Retained proofs count, for three
    /// reasons: proofs are pruned only in `record_proof`, so one whose last
    /// target `discharge_repaired` or `replace_obligation` closed survives
    /// until the next accepted proof; an acknowledgement token's evidence
    /// ledger holds a proof and nothing else by design; and proofs feed
    /// `latest_generation`, which seeds proof ordering after restart. The lineage table is implied empty by an empty
    /// entry map (`validate_lineages`) but is checked anyway, so the answer
    /// does not lean on that invariant.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
            && self.barriers.is_empty()
            && self.compacted.is_empty()
            && self.proved.is_empty()
            && self.lineages.is_empty()
            && self.backfill_purges_owed.is_empty()
            && self.change_purges_owed.is_empty()
            && self.retirements_owed.iter().all(Vec::is_empty)
            && self.rebaseline_demands.is_empty()
            && self.rebaseline_repaired.is_empty()
            && self.staged_rebaselines.is_empty()
            && self.topology_listed.is_empty()
            && self.live_exposure.is_empty()
            && self.restart_intents.is_empty()
    }

    pub fn entries(&self) -> impl Iterator<Item = &LedgerEntry> {
        self.entries.values()
    }

    pub fn barriers(&self) -> impl Iterator<Item = &BarrierIncident> {
        self.barriers.values()
    }

    #[must_use]
    pub fn entry(&self, key: &ObligationKey) -> Option<&LedgerEntry> {
        self.entries.get(key)
    }

    /// Every obligation still owed: unresolved and unwaived.
    pub fn open_debt(&self) -> impl Iterator<Item = &LedgerEntry> {
        self.entries
            .values()
            .filter(|entry| entry.blocks_completion())
    }

    /// Whether a backfill completion sentinel may be written for `scope`.
    ///
    /// Evaluated against the ledger AS IT STANDS, never from a boolean computed
    /// earlier by a walk. A runner that decided "complete" before a sibling
    /// partition's debt was accepted would otherwise write a sentinel that
    /// makes the next attach skip a scope with open obligations - and the
    /// inverse, a runner that saw degraded coverage before an operator waived
    /// it, would leave the scope incomplete for no reason.
    #[must_use]
    pub fn completion_permitted(&self, scope: &bifrost_types::CursorScope) -> bool {
        let blocked_entry = self
            .entries
            .values()
            .any(|entry| entry.touches(scope) && entry.blocks_completion());
        let blocked_barrier = self
            .barriers
            .values()
            .any(|barrier| barrier.domain.scope == *scope && !barrier.policy.is_waived());
        !blocked_entry && !blocked_barrier
    }

    /// Whether a barrier at `key` has been waived, authorizing a walk to cross
    /// it and record the loss instead of stopping.
    #[must_use]
    pub fn barrier_waived(&self, key: &ObligationKey) -> bool {
        self.barriers
            .get(key)
            .is_some_and(|barrier| barrier.policy.is_waived())
    }

    #[must_use]
    pub fn scope_has_blocked_barrier(&self, scope: &bifrost_types::CursorScope) -> bool {
        self.barriers.values().any(|barrier| {
            barrier.domain.scope == *scope
                && matches!(barrier.policy, BarrierPolicy::OperatorBlocked)
        })
    }

    /// Convert every barrier in `report` into ordinary accepted-loss debt.
    ///
    /// This is all-or-nothing. A checkpoint crosses the whole report domain,
    /// so one unwaived or unknown barrier keeps the walk stopped. The account
    /// writer calls this and persists the resulting ledger as one ordered
    /// operation, making a waiver or block that races the walk resolve by
    /// writer order rather than by a stale snapshot.
    pub fn cross_waived_barriers(
        &mut self,
        report: &InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
        now: i64,
    ) -> bool {
        let barriers: Vec<_> = report
            .obligations()
            .iter()
            .filter(|obligation| obligation.is_barrier())
            .collect();
        if barriers.is_empty()
            || barriers.iter().any(|obligation| {
                let key = obligation.key();
                // The live incident owns the decision about crossing this
                // wall. An older accepted loss cannot override a block or
                // release, even when both forms survived in the ledger.
                match self.barriers.get(key) {
                    Some(incident) => !incident.policy.is_waived(),
                    None => !self
                        .entries
                        .get(key)
                        .is_some_and(|entry| entry.policy.is_waived()),
                }
            })
        {
            return false;
        }

        for obligation in barriers {
            let key = obligation.key().clone();
            let crossing = Observation {
                domain: report.domain.clone(),
                generation,
                target: None,
                last_error: ErrorDigest::from(obligation.error()),
                revision: EntryRevision::fresh(),
                sightings: Vec::new(),
            };
            if let Some(BarrierIncident {
                policy:
                    BarrierPolicy::Waived {
                        by,
                        at_unix_seconds,
                    },
                domain,
                generation,
                evidence,
                ..
            }) = self.barriers.remove(&key)
            {
                // The incident is evidence too: a delayed crossing can carry an
                // older stamp than the wall it removes, and admitting only the
                // crossing would let a proof the incident could never have
                // cleared close the debt.
                let walled = Observation {
                    domain,
                    generation,
                    target: None,
                    last_error: evidence,
                    revision: EntryRevision::fresh(),
                    sightings: Vec::new(),
                };
                let entry = self.admit(
                    LedgerEntry::open(key, walled, EntryPolicy::Automatic, None, now),
                    now,
                );
                entry.merge(crossing);
                entry.policy = EntryPolicy::Waived {
                    by,
                    at_unix_seconds,
                };
            } else if let Some(entry) = self.entries.get_mut(&key) {
                // Terminal reports are commonly cumulative with the final
                // page. Repeating an already-crossed barrier must remain
                // authorized by the same waiver rather than recreating a wall
                // one event later.
                entry.reopen_or_merge(vec![crossing]);
            }
        }
        self.settle_lineages();
        true
    }

    /// Fold one ACCEPTED coverage report into the ledger.
    ///
    /// "Accepted" is load-bearing: this runs when the consumer acknowledges the
    /// checkpoint the report rode on, not when the account emitted it. A report
    /// whose checkpoint is never acknowledged may describe entries the consumer
    /// never persisted, so it cannot be allowed to prove anything.
    ///
    /// The single exhaustive ingestion path. Nothing else mutates entries.
    pub fn ingest(
        &mut self,
        report: &InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
        now: i64,
    ) {
        self.ingest_identified(report, generation, None, now);
    }

    /// [`Self::ingest`] for a claim report, whose obligations carry their
    /// sighting identities (see [`SightingId`]).
    pub(crate) fn ingest_stamped(
        &mut self,
        stamped: &crate::cursor::coverage::StampedReport,
        now: i64,
    ) {
        self.ingest_identified(&stamped.report, stamped.generation, stamped.origin, now);
    }

    fn ingest_identified(
        &mut self,
        report: &InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
        origin: Option<ReportOrigin>,
        now: i64,
    ) {
        // A barrier never becomes ledger debt here. It is recorded as a
        // blocked-progress incident by the walk that hit it, and only becomes
        // a (waived, unresolved) entry when an operator authorizes crossing it.
        self.upsert_obligations(report, generation, origin, now);
        if report.is_complete() {
            self.record_proof(report.domain.clone(), generation);
        }
        self.compact_if_large();
        self.settle_lineages();
    }

    /// Every non-barrier obligation of `report`, each identified by its
    /// position in the whole list when the report has an origin.
    fn upsert_obligations(
        &mut self,
        report: &InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
        origin: Option<ReportOrigin>,
        now: i64,
    ) {
        for (ordinal, obligation) in report.obligations().iter().enumerate() {
            if obligation.is_barrier() {
                continue;
            }
            // An ordinal past u32 cannot name one obligation, so it goes
            // unidentified rather than share an identity with another.
            let sighting = origin
                .zip(u32::try_from(ordinal).ok())
                .map(|(origin, ordinal)| SightingId { origin, ordinal });
            self.upsert(obligation, &report.domain, generation, sighting, now);
        }
    }

    /// Fold in only the DEBT from a report, never its proof.
    ///
    /// For a report that reached the engine without an acknowledgeable
    /// checkpoint - a partition walk's terminal summary, say. Recording debt
    /// for progress that may not have committed is conservative: the worst case
    /// is a scope that stays degraded until something re-reads it. Recording
    /// PROOF on the same terms would not be, because the consumer may never
    /// have persisted the entries that proof rests on.
    pub fn ingest_debt_only(
        &mut self,
        report: &InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
        now: i64,
    ) {
        self.ingest_debt_identified(report, generation, None, now);
    }

    /// [`Self::ingest_debt_only`] for a claim report, whose obligations carry
    /// their sighting identities (see [`SightingId`]).
    pub(crate) fn ingest_stamped_debt(
        &mut self,
        stamped: &crate::cursor::coverage::StampedReport,
        now: i64,
    ) {
        self.ingest_debt_identified(&stamped.report, stamped.generation, stamped.origin, now);
    }

    fn ingest_debt_identified(
        &mut self,
        report: &InventoryCoverageReport,
        generation: crate::cursor::WalkGeneration,
        origin: Option<ReportOrigin>,
        now: i64,
    ) {
        self.upsert_obligations(report, generation, origin, now);
        self.compact_if_large();
        self.settle_lineages();
    }

    /// Fold one report into a ledger that exists only to carry that report's
    /// evidence (an acknowledgement token's per-report row): its debt with
    /// its sighting identities, and its proof kept verbatim.
    ///
    /// `ingest` would drop the proof of a complete report here, because
    /// `record_proof` retains only proofs that bear on a currently open entry
    /// and this ledger holds none. The proof must survive to the restart
    /// replay, which applies it to the live ledger where the entries are.
    pub(crate) fn ingest_report_evidence(
        &mut self,
        stamped: &crate::cursor::coverage::StampedReport,
        now: i64,
    ) {
        let (report, generation) = (&stamped.report, stamped.generation);
        self.ingest_stamped_debt(stamped, now);
        if report.is_complete() {
            self.proved.push((generation, report.domain.clone()));
        }
    }

    /// Fold terminal history into the audit table once the entry map is large.
    ///
    /// Runs at the END of a fold, in the single writer every durable mutation
    /// goes through, and never mid-transition. That placement is what makes it
    /// safe against a concurrent transition rather than merely unlikely to race
    /// one: see [`Self::compact_discharged`] for why removing a terminal entry
    /// cannot change the outcome of anything in flight. Leaves settling to its
    /// caller, which settles once for the whole fold.
    fn compact_if_large(&mut self) {
        if self.entries.len() >= COMPACTION_THRESHOLD {
            self.fold_discharged();
        }
    }

    /// Restore every invariant on the lineage table after a mutation.
    ///
    /// The one place lineage state is reconciled, run at the end of every
    /// public mutator that changed anything, so no individual transition has
    /// to remember it. One linear pass:
    ///
    /// - the live lineages are the ids of every RETAINED entry, open or
    ///   discharged, whatever its policy. A discharged member still counts
    ///   because it can be rediscovered, and `upsert` reopens it with its
    ///   history intact: dropping the row at discharge would hand it a fresh
    ///   budget, and a provider that alternates a covering walk with a
    ///   rediscovery would never reach the cap;
    /// - a row with no retained member is dropped, so the table is bounded by
    ///   the entry map, which compaction bounds - a folded key raised again is
    ///   a fresh gap by the compaction contract;
    /// - a live lineage without a row gets a fresh one;
    /// - every open `Automatic` member is blocked when its row is exhausted.
    ///   Counts live only in that row; entries carry no mirrored counter.
    ///
    /// Waived and `OperatorBlocked` members are never written, so no operator
    /// decision is ever overwritten; and discharged entries are never touched
    /// at all. There is no path from `OperatorBlocked` back to `Automatic`, so a
    /// member this blocks stays blocked.
    fn settle_lineages(&mut self) {
        let live: BTreeSet<ObligationKey> = self
            .entries
            .values()
            .map(|entry| lineage_id(entry).clone())
            .collect();
        self.lineages.retain(|lineage, _| live.contains(lineage));
        for lineage in live {
            self.lineages.entry(lineage).or_default();
        }
        let Self {
            entries, lineages, ..
        } = self;
        for entry in entries.values_mut() {
            if !entry.is_open() {
                continue;
            }
            let budget = lineages.get(lineage_id(entry)).copied().unwrap_or_default();
            if matches!(entry.policy, EntryPolicy::Automatic) && budget.exhausted {
                entry.policy = EntryPolicy::OperatorBlocked;
            }
        }
    }

    /// Fold every compactable `Discharged` entry into its scope's audit,
    /// returning how many entries were removed.
    ///
    /// Called automatically once the entry map crosses
    /// `COMPACTION_THRESHOLD`; exposed so an operator tool or a consumer that
    /// knows a burst of repair just closed can reclaim without waiting for one
    /// more report.
    ///
    /// # Why this cannot disturb work in flight
    ///
    /// Only `Discharged` entries are candidates, and every mutating path keyed
    /// on an entry already refuses a non-open one: `discharge_repaired` and
    /// `replace_obligation` both bail on `!is_open()`, and the foreign-lineage
    /// collision check only fires on an open entry. So for those, a removed
    /// terminal entry and a present terminal entry produce the same answer.
    ///
    /// That includes the LINEAGE, which used to be the exception. The retry
    /// budget once lived on the root entry, which a replacement always
    /// discharges, so compaction had to pin every discharged root a live child
    /// charged against. The budget now lives in the ledger's own per-lineage
    /// table, and a child's `parent` is an identity rather than a link anything
    /// dereferences, so a discharged root folds like any other terminal entry
    /// and nothing is pinned.
    ///
    /// A repair result arriving for a key folded while it was in flight
    /// charges nothing: `record_attempt` charges only an open entry. That
    /// cannot let a loop escape the cap - a key with no open entry is never
    /// planned again, so no provider can collect free attempts against it -
    /// and the open siblings it leaves behind are charged by their own
    /// results.
    ///
    /// `DischargeEvidence::ReplacedByChildren` also names entries, and those are
    /// deliberately not retained either. The list is EVIDENCE: nothing in the
    /// engine dereferences it for a decision (the codec encodes and decodes it,
    /// and no other reader exists), so a child key in it is a record of what
    /// happened, not a link something will follow.
    ///
    /// # What a later rediscovery costs
    ///
    /// A compacted key rediscovered by a later walk is raised as a NEW entry,
    /// with `first_seen_unix_seconds` set to now and the retry budget at zero -
    /// where an uncompacted discharged entry would have kept both. That is a
    /// real behaviour change and it is accepted: the entry was proved covered
    /// before it was folded, so a re-raise after proof is a fresh gap rather
    /// than a continuing one, and charging it the old budget would be charging
    /// it for failures that provably stopped.
    ///
    /// One exception: a compacted lineage ROOT re-raised while members of its
    /// lineage are still retained rejoins that lineage's budget, because its
    /// lineage id is its own key and the row is still live. See `upsert`.
    pub fn compact_discharged(&mut self) -> usize {
        let removed = self.fold_discharged();
        self.settle_lineages();
        removed
    }

    /// The fold itself, without settling. See [`Self::compact_discharged`].
    fn fold_discharged(&mut self) -> usize {
        let candidates: Vec<ObligationKey> = self
            .entries
            .values()
            .filter(|entry| !entry.is_open())
            .map(|entry| entry.key.clone())
            .collect();

        let mut removed = 0;
        for key in &candidates {
            let Some(entry) = self.entries.remove(key) else {
                continue;
            };
            let ProofStatus::Discharged { evidence } = &entry.proof else {
                // Unreachable: candidates are exactly the non-open entries.
                // Restored rather than dropped, because losing an entry here
                // would be silent debt loss.
                self.entries.insert(key.clone(), entry);
                continue;
            };
            self.audit_for(entry.scope())
                .fold(&entry.key, entry.generation, evidence);
            removed += 1;
        }
        removed
    }

    fn audit_for(&mut self, scope: &CursorScope) -> &mut DischargeAudit {
        if let Some(index) = self
            .compacted
            .iter()
            .position(|(candidate, _)| candidate == scope)
        {
            return &mut self.compacted[index].1;
        }
        self.compacted
            .push((scope.clone(), DischargeAudit::default()));
        &mut self
            .compacted
            .last_mut()
            .expect("just pushed an audit entry")
            .1
    }

    // Restored acknowledgement reports contain only the evidence ingestion uses,
    // never operator policy or retry state. Keep rediscovery's history and policy
    // exactly as the ordinary report path does. Proof stays on the staged writer.
    pub(crate) fn replay_ack_report(&mut self, report: &Self, now: i64, proof: bool) {
        for restored in report.entries.values() {
            self.upsert_evidence(restored.clone(), now);
        }
        if proof {
            for (generation, domain) in &report.proved {
                self.record_proof(domain.clone(), *generation);
            }
        }
        self.compact_if_large();
        self.settle_lineages();
    }

    fn upsert(
        &mut self,
        obligation: &InventoryObligation,
        domain: &CoverageDomain,
        generation: crate::cursor::WalkGeneration,
        sighting: Option<SightingId>,
        now: i64,
    ) {
        self.upsert_evidence(
            LedgerEntry::open(
                obligation.key().clone(),
                Observation {
                    domain: domain.clone(),
                    generation,
                    target: InventoryRepairTarget::from_obligation(obligation),
                    last_error: ErrorDigest::from(obligation.error()),
                    revision: EntryRevision::fresh(),
                    sightings: sighting.into_iter().collect(),
                },
                EntryPolicy::Automatic,
                None,
                now,
            ),
            now,
        );
    }

    /// Admit the debt of a folded publication's prefix: the predecessor whose
    /// acknowledgement persists a position while its evidence rides in a
    /// successor that may never be acknowledged. Entries only, never proof.
    ///
    /// The receipt's reports are merged into the live ledger like any other
    /// admission (`upsert_evidence`): every observation they carry is added
    /// to its key's entry, reopening a discharged one, with no generation
    /// test. A generation is not an observation order (walks overlap, and a
    /// prior attachment's imported receipt can stamp an entry above walks
    /// this attachment had already issued), so an older-looking observation
    /// folded into a successor that is never acknowledged may be the only
    /// record of a gap this acknowledgement commits the position past.
    /// Because an entry holds every observation, admitting an older one
    /// never displaces a newer one: both stay owed until each is covered or
    /// repaired. A copy of a sighting the entry holds open or a bound repair
    /// closed is recognised by its identity and changes nothing (see
    /// [`SightingId`]); re-admitting one a proof closed costs a redundant
    /// repair (or a block, if its lineage budget is spent); ignoring a new one
    /// loses a message an enterprise user never sees.
    ///
    /// The whole receipt is merged before the ledger compacts or settles
    /// lineages, once. Compacting between its reports could fold a
    /// discharged, waived key that a later report of the same receipt
    /// reopens, which would then come back as a fresh `Automatic` entry with
    /// its operator decision and lineage gone.
    pub(crate) fn admit_folded_debt(&mut self, receipt: &[Self], now: i64) {
        for report in receipt {
            for restored in report.entries.values() {
                self.upsert_evidence(restored.clone(), now);
            }
        }
        self.compact_if_large();
        self.settle_lineages();
    }

    // Ordinary reports and decoded acknowledgement reports share rediscovery's
    // policy and history preservation. Only fresh keys start a new lineage.
    //
    // The generation is not an order here, and nothing is gated on it. That is
    // deliberate. A prior attachment's receipt has no order against this
    // ledger (its generation can be one this attachment's walks have not
    // reached, or reissue one they have), so a replay cannot be told from a
    // new observation of the same gap, and refusing it can drop a gap the
    // receipt alone records - an obligation discharged before the old
    // attachment saw it missing again. Reopening costs a redundant repair;
    // refusing loses mail. Nothing is rebound either: each incoming
    // observation joins the entry beside the ones it holds (see
    // `LedgerEntry::merge`), so a sighting in one domain never replaces a
    // sighting in another.
    //
    // What IS refused is a copy of a sighting the entry already remembers by
    // identity (`SightingId`): the same report reaching the ledger through a
    // second door. Stripped before anything changes, so it neither reopens a
    // repaired entry nor refreshes the revision an in-flight repair is bound
    // to, nor raises the generation high-water.
    fn upsert_evidence(&mut self, mut restored: LedgerEntry, now: i64) {
        if let Some(entry) = self.entries.get(&restored.key) {
            entry.forget_remembered(&mut restored.observations);
            if restored.observations.is_empty() {
                return;
            }
        }
        self.admit(restored, now);
    }

    /// Admit `incoming`'s observations under its key: inserted (with
    /// `incoming`'s policy and lineage) when the key is absent, otherwise
    /// merged into the existing entry with its policy and lineage kept.
    fn admit(&mut self, mut incoming: LedgerEntry, now: i64) -> &mut LedgerEntry {
        match self.entries.entry(incoming.key.clone()) {
            std::collections::btree_map::Entry::Occupied(slot) => {
                let entry = slot.into_mut();
                entry.reopen_or_merge(incoming.observations);
                entry.generation = entry.generation.max(incoming.generation);
                entry
            }
            std::collections::btree_map::Entry::Vacant(slot) => {
                incoming.first_seen_unix_seconds = now;
                incoming.proof = ProofStatus::Unresolved;
                let observations = std::mem::take(&mut incoming.observations);
                incoming.generation = observations
                    .iter()
                    .map(|observation| observation.generation)
                    .fold(incoming.generation, std::cmp::Ord::max);
                for observation in observations {
                    incoming.merge(observation);
                }
                slot.insert(incoming)
            }
        }
    }

    /// Record a domain proved complete, and discharge whatever it covers.
    ///
    /// Every open target is tested against the whole retained set, not only
    /// against the new proof: `upsert`, `record_barrier` and
    /// `cross_waived_barriers` raise targets without consulting retained
    /// proofs, so a target the retained union already covers is discharged
    /// here, on the next accepted proof. The proofs are indexed once per call
    /// ([`ProofIndex`]) so each target reads only the proofs that can bear on
    /// it.
    ///
    /// The prune at the end is the ONLY prune point, deliberately. A proof
    /// whose last target is closed by `discharge_repaired`, by the parent
    /// discharge in `replace_obligation`, or made ineligible by a rediscovery
    /// at a newer generation, stays retained until the next call here
    /// reconsiders it (it may have become eligible again by then). Pruning in
    /// those mutators too was weighed and refused: the dead proof costs only
    /// durable bytes until then, while an extra prune can remove the sole
    /// holder of the `latest_generation` maximum, which seeds proof ordering
    /// after restart; and in `replace_obligation` a prune moved after the
    /// swap would count the residual children as targets.
    fn record_proof(&mut self, domain: CoverageDomain, generation: crate::cursor::WalkGeneration) {
        self.proved.push((generation, domain));
        let index = ProofIndex::new(&self.proved);
        for entry in self.entries.values_mut() {
            if !entry.is_open() {
                continue;
            }
            // Both conditions, not either. A newer generation stops a stale
            // report overwriting fresh state, but recency alone proves nothing
            // - a newer PARTIAL walk is still partial. The domain has to
            // actually contain the ground the gap was on.
            //
            // An EQUAL generation discharges, by decision. Same-walk reports
            // are not ordered against each other, and need not be, in either
            // order. A walk's completion is cumulative, so a later clean report
            // of the same walk that omits a gap says the walk resolved it. And
            // an earlier same-walk proof of D that meets debt the walk raised
            // in D afterwards (retained, then swept on another proof) can only
            // arise if the proof claimed ground the walk had not yet
            // enumerated - a truthful Complete(D) means the walk is done with
            // D. Both rest on the producer condition below. Requiring a
            // strictly newer proof was weighed and refused. It would not
            // close the hazard behind the question - a page proof whose
            // domain claims more than the enumeration acknowledged so far
            // covered (a prefix, or a resumed suffix, reported over the whole
            // scope) discharges debt it never reached at ANY generation,
            // the next walk's as easily as this one's - and it would strand
            // a barrier a split proof at the binding generation clears. The
            // safety property is that a Complete domain is covered by what
            // the acknowledged enumeration walked, and the engine enforces it
            // where claims are built rather than here: a page's report is
            // recorded as debt only, and only a walk's cumulative completion,
            // from a walk that began at the domain's start, reaches this
            // function as proof (`PagePublisher::publish_inventory`).
            // Split residue, which is NOT the planning walk's observation, is
            // stamped above it instead (`replace_obligation`).
            //
            // Each observation is tested at its own generation, and the entry
            // closes only when none is left owed.
            let covered: Vec<bool> = entry
                .observations
                .iter()
                .map(|observation| index.covers(observation.generation, &observation.domain))
                .collect();
            if covered.iter().all(|covered| *covered) {
                let domain = entry
                    .observations
                    .last()
                    .expect("an entry holds an observation")
                    .domain
                    .clone();
                entry.proof = ProofStatus::Discharged {
                    evidence: DischargeEvidence::CoveringWalk { domain },
                };
            } else {
                let mut covered = covered.into_iter();
                entry
                    .observations
                    .retain(|_| !covered.next().expect("one verdict per observation"));
            }
        }
        self.barriers
            .retain(|_, barrier| !index.covers(barrier.generation, &barrier.domain));
        self.retain_contributing_proofs();
    }

    /// Drop every retained proof that cannot contribute to an open entry or a
    /// barrier.
    ///
    /// A proof older than newly-raised debt cannot discharge it, so proofs are
    /// load-bearing only while they contribute to an obligation or barrier
    /// that is currently open. Everything else is dropped instead of rewriting
    /// an ever-growing history on every acknowledgement.
    ///
    /// The rule is "some open target has `generation <= proof generation` and
    /// `domains_may_join(proof, target)`". This runs on every accepted
    /// checkpoint, so it indexes the targets once instead of scanning every
    /// target per proof. It keeps the oldest open generation for each scope
    /// and join key.
    fn retain_contributing_proofs(&mut self) {
        #[derive(Default)]
        struct ScopeTargets<'a> {
            oldest_any: Option<WalkGeneration>,
            oldest_time: Option<WalkGeneration>,
            // Keyed by the UID epoch; `None` is the unknown view of a row
            // written before views were recorded. A legacy proof never
            // discharges anything (`ProofIndex`), but it is retained exactly
            // as long as it was before the view joined the key, so loading an
            // older ledger changes no retention and loses no generation it
            // held.
            oldest_uid: HashMap<(Option<bifrost_types::ImapMessageView>, u32), WalkGeneration>,
            oldest_page: HashMap<&'a [u8], WalkGeneration>,
            oldest_region: HashMap<RegionKey<'a>, WalkGeneration>,
        }

        fn lower(slot: &mut Option<WalkGeneration>, generation: WalkGeneration) {
            *slot = Some(slot.map_or(generation, |current| current.min(generation)));
        }

        let targets = self
            .entries
            .values()
            .filter(|entry| entry.is_open())
            .flat_map(|entry| &entry.observations)
            .map(|observation| (observation.generation, &observation.domain))
            .chain(
                self.barriers
                    .values()
                    .map(|barrier| (barrier.generation, &barrier.domain)),
            );
        let mut index: HashMap<&CursorScope, ScopeTargets<'_>> = HashMap::new();
        for (generation, domain) in targets {
            let slot = index.entry(&domain.scope).or_default();
            lower(&mut slot.oldest_any, generation);
            match &domain.coordinate {
                CoverageCoordinate::TimeRange(_) => lower(&mut slot.oldest_time, generation),
                CoverageCoordinate::UidRange(window) => {
                    keep_oldest(
                        &mut slot.oldest_uid,
                        (Some(window.view()), window.uid_validity()),
                        generation,
                    );
                }
                CoverageCoordinate::LegacyUidRange(window) => {
                    keep_oldest(
                        &mut slot.oldest_uid,
                        (None, window.uid_validity()),
                        generation,
                    );
                }
                CoverageCoordinate::PageRange(_) => {
                    if let Some(snapshot) = domain.snapshot.0.as_deref() {
                        keep_oldest(&mut slot.oldest_page, snapshot, generation);
                    }
                }
                CoverageCoordinate::ProviderRegion { namespace, region } => {
                    keep_oldest(&mut slot.oldest_region, (namespace, region), generation);
                }
                _ => {}
            }
        }

        fn keep_oldest<K: Eq + std::hash::Hash>(
            index: &mut HashMap<K, WalkGeneration>,
            key: K,
            generation: WalkGeneration,
        ) {
            index
                .entry(key)
                .and_modify(|oldest| *oldest = (*oldest).min(generation))
                .or_insert(generation);
        }

        self.proved.retain(|(proof_generation, proof)| {
            let Some(slot) = index.get(&proof.scope) else {
                return false;
            };
            let old_enough =
                |oldest: Option<WalkGeneration>| oldest.is_some_and(|g| g <= *proof_generation);
            match &proof.coordinate {
                CoverageCoordinate::Full => old_enough(slot.oldest_any),
                CoverageCoordinate::TimeRange(_) => old_enough(slot.oldest_time),
                CoverageCoordinate::UidRange(window) => old_enough(
                    slot.oldest_uid
                        .get(&(Some(window.view()), window.uid_validity()))
                        .copied(),
                ),
                CoverageCoordinate::LegacyUidRange(window) => {
                    old_enough(slot.oldest_uid.get(&(None, window.uid_validity())).copied())
                }
                CoverageCoordinate::PageRange(_) => old_enough(
                    proof
                        .snapshot
                        .0
                        .as_deref()
                        .and_then(|snapshot| slot.oldest_page.get(snapshot))
                        .copied(),
                ),
                CoverageCoordinate::ProviderRegion { namespace, region } => old_enough(
                    slot.oldest_region
                        .get(&(namespace.as_str(), region.as_slice()))
                        .copied(),
                ),
                _ => false,
            }
        });
    }

    /// Record a walk that stopped at a barrier.
    ///
    /// Idempotent per key: hitting the same wall on every attach must not
    /// accumulate incidents, and must not reset an operator's decision about
    /// it.
    pub fn record_barrier(&mut self, mut incident: BarrierIncident) {
        // A repeated wall may arrive after its waiver was converted into debt.
        // An enterprise operator expects that recorded decision to survive the
        // next inventory. Copy it to the incident before crossing can replace it.
        if let Some(entry) = self.entries.get(&incident.key) {
            match &entry.policy {
                EntryPolicy::Waived {
                    by,
                    at_unix_seconds,
                } => {
                    incident.policy = BarrierPolicy::Waived {
                        by: by.clone(),
                        at_unix_seconds: *at_unix_seconds,
                    };
                }
                EntryPolicy::OperatorBlocked => incident.policy = BarrierPolicy::OperatorBlocked,
                EntryPolicy::Automatic => {}
            }
        }
        match self.barriers.get_mut(&incident.key) {
            Some(existing) => {
                // A barrier's identity is its KEY; its policy is the operator's
                // decision about that key and is never overwritten here. Every
                // other field describes the latest OBSERVATION of the wall and
                // is refreshed together, because readers pair them: `record_proof`
                // clears a barrier when a proof at least as new as `generation`
                // covers `domain`, and `completion_permitted` /
                // `scope_has_blocked_barrier` read `domain.scope`. Refreshing
                // the generation while keeping an older domain let a proof over
                // the OLD ground at the new generation clear a wall that now
                // sits elsewhere, and left the scope gate reading a region the
                // walk no longer stops at. `failure_label` is the class name of
                // the same failure `evidence` digests, so an operator must not
                // see one observation's label beside another's evidence.
                existing.generation = existing.generation.max(incident.generation);
                existing.domain = incident.domain;
                existing.failure_label = incident.failure_label;
                existing.evidence = incident.evidence;
                existing.resume_from = incident.resume_from;
            }
            None => {
                self.barriers.insert(incident.key.clone(), incident);
            }
        }
    }

    /// Obligations eligible for an automatic repair attempt.
    ///
    /// Unresolved, not waived, not operator-blocked, and carrying a repair
    /// descriptor. A barrier has no descriptor and is correctly excluded: no
    /// checkpoint advanced past it, so it is blocked progress rather than debt,
    /// and its only terminal state is an operator waiver.
    ///
    /// One candidate per open observation with a target, each bound to its
    /// own observation, so a key seen missing in two domains is repaired
    /// once per sighting.
    pub fn repairable(&self) -> impl Iterator<Item = RepairCandidate<'_>> {
        self.entries
            .values()
            .filter(|entry| entry.is_open() && matches!(entry.policy, EntryPolicy::Automatic))
            .flat_map(|entry| {
                entry.observations.iter().filter_map(move |observation| {
                    Some(RepairCandidate {
                        key: &entry.key,
                        domain: &observation.domain,
                        target: observation.target.as_ref()?,
                        binding: observation.repair_binding(),
                    })
                })
            })
    }

    /// The lineage root `key` belongs to: its entry's `parent`, or `key` itself
    /// when it has no parent or no entry.
    ///
    /// Budgets accrue per lineage, not per key, or an account evades every
    /// budget by re-minting an equivalent obligation under a fresh key each
    /// pass. Lineages are flat, so this is one read, not a walk.
    #[must_use]
    pub fn lineage_root(&self, key: &ObligationKey) -> ObligationKey {
        self.entries
            .get(key)
            .map_or_else(|| key.clone(), |entry| lineage_id(entry).clone())
    }

    /// The lineage a charge against `key` would land on: `Some` only while
    /// `key` has an OPEN entry.
    ///
    /// A caller about to mutate `key` that may take it out of the open set - a
    /// replacement closes the answered sighting, and the entry with it when
    /// that was its last open one - resolves this first and charges the result
    /// through [`Self::charge_lineage`] afterwards.
    #[must_use]
    pub fn open_lineage(&self, key: &ObligationKey) -> Option<ObligationKey> {
        self.entries
            .get(key)
            .filter(|entry| entry.is_open())
            .map(|entry| lineage_id(entry).clone())
    }

    /// Whether a repair result planned with `binding` still answers `key`: the
    /// entry is open and holds an open observation at exactly the revision the
    /// pass read.
    ///
    /// The writer checks this before applying ANY repair result - discharge,
    /// split or attempt charge - so a result computed against evidence that
    /// has since been replaced neither closes nor charges the entry now under
    /// the key. See [`EntryRevision`] for why the generation cannot decide it.
    #[must_use]
    pub fn binds(&self, key: &ObligationKey, binding: RepairBinding) -> bool {
        self.entries
            .get(key)
            .and_then(|entry| entry.bound(binding))
            .is_some()
    }

    /// The binding a repair planned at walk `generation` against `key` would
    /// carry: the newest open observation no newer than `generation`, with
    /// `generation` as the stamp its proofs take. A binding nothing holds when
    /// every open observation is newer, as a generation-gated mutator
    /// refused that case.
    #[cfg(test)]
    pub(crate) fn binding_at(
        &self,
        key: &ObligationKey,
        generation: crate::cursor::WalkGeneration,
    ) -> RepairBinding {
        self.entries
            .get(key)
            .filter(|entry| entry.is_open())
            .and_then(|entry| {
                entry
                    .observations
                    .iter()
                    .filter(|observation| observation.generation <= generation)
                    .max_by_key(|observation| observation.generation)
            })
            .map_or_else(
                || RepairBinding {
                    revision: EntryRevision::fresh(),
                    generation,
                },
                |observation| RepairBinding {
                    revision: observation.revision,
                    generation,
                },
            )
    }

    /// The open observation of `key` a repair planned with `binding` answers.
    #[must_use]
    pub fn bound_observation(
        &self,
        key: &ObligationKey,
        binding: RepairBinding,
    ) -> Option<&Observation> {
        self.entries.get(key).and_then(|entry| entry.bound(binding))
    }

    /// Record one COMPLETED repair attempt against `key`'s lineage.
    ///
    /// Completed, never merely started: a crash after provider work but before
    /// the acknowledgement must cost a repeated attempt, not a consumed budget,
    /// so nothing durable is written before an outcome comes back.
    ///
    /// Charges only while `key` has an OPEN entry, and never treats a bare key
    /// as a lineage id. A result for an obligation that was discharged (and
    /// perhaps folded) while it was in flight charges nothing: a key with no
    /// open entry is never planned again, so skipping it cannot let a loop
    /// escape the cap. A result for a key that was re-raised as a fresh
    /// occurrence meanwhile charges the new occurrence, which over-charges by
    /// at most the results already in flight - the conservative direction.
    ///
    /// Returns whether the budget expired on this attempt. See
    /// [`Self::charge_lineage`].
    pub fn record_attempt(&mut self, key: &ObligationKey, budget: u32) -> bool {
        match self.open_lineage(key) {
            Some(lineage) => self.charge_lineage(&lineage, budget),
            None => false,
        }
    }

    /// Charge a repair result that closed nothing - refused as malformed or
    /// unverifiable, deferred by the account or by the pass, or recovered but
    /// never delivered - only while it still answers the sighting `binding`
    /// names and that sighting's entry is still `Automatic`.
    ///
    /// Such a result changes nothing, so an account repeating it is a loop
    /// the budget must cap. But an entry an operator waived or blocked while
    /// the result was in flight is no longer being retried, so no result for
    /// it, a provider deferral included, says anything about whether
    /// automatic retry of the lineage works; charging it would spend the
    /// lineage's budget on work nobody asked to continue - enough, near the
    /// cap, to block an automatic sibling that was still making progress.
    ///
    /// A stalled split is not charged here: its swap closes the bound
    /// sighting, so the writer resolves the lineage before the swap and
    /// charges it through [`Self::charge_lineage`].
    pub fn charge_result(
        &mut self,
        key: &ObligationKey,
        binding: RepairBinding,
        budget: u32,
    ) -> bool {
        let automatic = self.binds(key, binding)
            && self
                .entries
                .get(key)
                .is_some_and(|entry| matches!(entry.policy, EntryPolicy::Automatic));
        automatic && self.record_attempt(key, budget)
    }

    /// Charge one completed attempt to `lineage` directly.
    ///
    /// For a caller that resolved the lineage with [`Self::open_lineage`]
    /// before a mutation closed the key it came from. A lineage the ledger no
    /// longer retains any member of has no row and is not charged.
    ///
    /// Returns whether THIS charge exhausted the budget. Exhaustion is sticky -
    /// a later charge with a larger budget does not reopen the lineage - and it
    /// turns every open `Automatic` member `OperatorBlocked`: automatic work
    /// stopped, still visible, still blocking. It NEVER yields `Waived` or
    /// `Discharged`: a counter running out is evidence that retrying is not
    /// working, not a decision about what loss is acceptable. Members an
    /// operator already waived or blocked keep that decision.
    pub fn charge_lineage(&mut self, lineage: &ObligationKey, budget: u32) -> bool {
        let Some(row) = self.lineages.get_mut(lineage) else {
            return false;
        };
        row.attempts = row.attempts.saturating_add(1);
        let exhausted_now = !row.exhausted && row.attempts >= budget;
        row.exhausted |= exhausted_now;
        self.settle_lineages();
        exhausted_now
    }

    /// Close the observation of `key` that `binding` names, on proof that a
    /// repair answered it (and, for a recovery, that the consumer durably
    /// accepted the resulting notification). The entry discharges with
    /// `evidence` when that was its last open observation.
    ///
    /// Conditional on the binding ([`Self::binds`]): a result computed
    /// against an older view of the observation must not close a version of
    /// it that has since been re-raised. Serialization through the single
    /// writer orders the messages; it does not by itself reject stale intent,
    /// which is what this check is for.
    ///
    /// Never reaches past the binding, for an object target too. A result is
    /// scoped to the sighting it answered: an `OutOfScope` answer for scope A
    /// says nothing about the same object seen missing in scope B, and a
    /// recovery was published to the scope that owed it. Another observation
    /// of the key is closed by its own repair or a covering walk.
    ///
    /// Returns whether anything changed.
    pub fn discharge_repaired(
        &mut self,
        key: &ObligationKey,
        binding: RepairBinding,
        evidence: DischargeEvidence,
    ) -> bool {
        if !self.binds(key, binding) {
            return false;
        }
        let entry = self.entries.get_mut(key).expect("binds found the entry");
        entry.close_bound(binding, evidence);
        // No proof prune here, by ruling: a proof this close leaves without a
        // target is reconsidered by the next `record_proof`. See there for
        // why that is the only prune point.
        self.settle_lineages();
        true
    }

    /// Atomically replace `key` with `children`, recording `proved` as covered.
    ///
    /// A replacement is a SWAP, never an append. Appending children while the
    /// parent stays open double-counts the extent and replays the parent
    /// forever.
    ///
    /// Conservation is the safety property: nothing may vanish from the parent
    /// merely because no child names it. Children carry no domain of their
    /// own; each takes the answered sighting's whole domain, so any surviving
    /// child keeps the full extent owed. The one way extent can vanish is an
    /// EMPTY residual, which claims `proved` accounted for everything: that
    /// claim is checked here against the answered domain, from this result's
    /// own proofs alone (a retained proof must not complete the account's
    /// partition for it), and refused when the lattice cannot confirm it. An
    /// account that consumed an opaque region whole answers with an exact
    /// replay, whose identity the engine checks, not an empty partition.
    ///
    /// A barrier child is refused, the whole split with it. A repair cannot
    /// honestly mint a `BarrierIncident` (no walk stopped, no resume point),
    /// and a target-less automatic entry would be debt the planner never
    /// retries. Refused, the parent stays owed with its repair target, the
    /// refusal is charged, and a repeating account exhausts the budget into
    /// an operator-visible block: an enterprise user sees the gap as still
    /// owed, never silently forgotten. The cost is that repairable siblings of
    /// a barrier child wait with it.
    ///
    /// Children inherit the lineage root, so the retry budget follows the
    /// unresolved lineage rather than resetting per generated key. The swap
    /// closes the answered sighting, and the parent with it when that was its
    /// last open one, so a caller that wants to charge a `Stalled` result
    /// resolves [`Self::open_lineage`] BEFORE calling this.
    ///
    /// Two generations, because the split makes two kinds of statement.
    /// `generation` is the binding's: the parent is checked against it and
    /// `proved` is recorded at it, so the split's proofs discharge no debt
    /// newer than what the repair planned against. `residue` stamps the
    /// children, and must be freshly issued by the coverage allocator when the
    /// result is applied (strictly above `generation`). A child is the
    /// repair's own observation, not the planning walk's: stamped at the
    /// binding generation it was dischargeable by the split's own `proved`
    /// joined with any retained proof that filled the gap, or by a walk issued
    /// after the binding that proved the parent's extent before the repair
    /// observed the child - either way debt the split had just reported owed
    /// closed on evidence that predates it. A fresh stamp admits only proofs
    /// from walks issued after the residue was recorded, at the cost of a
    /// redundant repair when an in-flight walk would have covered it.
    ///
    /// Returns `Err` with a reason when the replacement is refused. A refusal
    /// changes nothing.
    pub fn replace_obligation(
        &mut self,
        key: &ObligationKey,
        proved: &[CoverageDomain],
        children: &[InventoryObligation],
        binding: RepairBinding,
        residue: crate::cursor::WalkGeneration,
        now: i64,
    ) -> Result<ReplacementProgress, ReplacementRefusal> {
        let generation = binding.generation;
        debug_assert!(
            residue > generation,
            "a split's residue must be stamped above the binding generation its proofs carry"
        );
        let Some(parent) = self.entries.get(key).cloned() else {
            return Err(ReplacementRefusal::UnknownObligation);
        };
        // The split answers ONE observation: it consumes that one, and the
        // parent stays open on any other. Its proved domains still enter the
        // global proof sweep below, as any coverage proof does, and close
        // whatever they cover at the binding generation.
        let Some(answered) = parent.bound(binding).cloned() else {
            return Err(ReplacementRefusal::StaleGeneration);
        };
        // A split moves the answered sighting's debt onto fresh children, so
        // accepting one against a parent an operator blocked or waived - or
        // whose lineage ran out - while this result was in flight would erase
        // that decision from the live debt.
        if !matches!(parent.policy, EntryPolicy::Automatic) {
            return Err(ReplacementRefusal::PolicyNoLongerRetrying);
        }
        let root = lineage_id(&parent).clone();
        if children
            .iter()
            .any(|child| child.key() == key || *child.key() == root)
        {
            return Err(ReplacementRefusal::ChildReusesLineageKey);
        }
        // A child colliding with an obligation from another lineage would give
        // one key two roots and let a budget reset by choosing the convenient
        // one. Refused as a contract violation rather than resolved silently.
        // That holds for a DISCHARGED retained entry too: `upsert` reopens an
        // existing entry with its policy and history intact, so adopting one
        // would move another lineage's waiver or block onto this residual
        // without any operator deciding it. The same goes for a child whose
        // key is ANOTHER live lineage's id, entry or not: adopting it would
        // give that lineage's members a parent that itself has a parent, which
        // is the chain shape the flat lineage model rules out.
        for child in children {
            let retained_elsewhere = self
                .entries
                .get(child.key())
                .is_some_and(|existing| *lineage_id(existing) != root);
            if retained_elsewhere || self.lineages.contains_key(child.key()) {
                return Err(ReplacementRefusal::ChildCollidesWithForeignLineage);
            }
        }

        // The shape rules the repair pass already ran before publishing, again
        // against the sighting as it is bound now: a proof in another scope, a
        // barrier child, an empty residual its own proofs do not cover.
        check_split(proved, children, &answered.domain, generation)?;

        let progress = self.classify_progress(&answered, children);

        // The answered sighting is closed FIRST, so the record says what
        // closed it: run after the proofs, a proof joining a retained one
        // could close the entry as a covering walk and erase the replacement
        // and its child keys from the durable record and the audit.
        if let Some(entry) = self.entries.get_mut(key) {
            entry.close_bound(
                binding,
                DischargeEvidence::ReplacedByChildren {
                    children: children.iter().map(|c| c.key().clone()).collect(),
                },
            );
        }
        // The proofs are recorded, and pruned, BEFORE the children exist. The
        // children take the answered sighting's domain, so a prune moved after
        // the swap would count them as targets and could keep this split's own
        // proofs alive to discharge the residue the split just reported as
        // owed. Another open target in the scope (another sighting of this
        // key included) can still keep these proofs alive; the children's
        // `residue` stamp is what stops them, or any other retained proof,
        // from discharging the residue (see above).
        for domain in proved {
            self.record_proof(domain.clone(), generation);
        }
        for child in children {
            // A child is the repair's own fresh observation: it carries no
            // identity of the parent's report, so a later copy of that report
            // is answered by the parent's repaired history, not here.
            self.upsert(child, &answered.domain, residue, None, now);
            if let Some(entry) = self.entries.get_mut(child.key()) {
                entry.parent = Some(root.clone());
            }
        }
        self.settle_lineages();
        Ok(progress)
    }

    /// Whether a replacement actually improved the situation.
    ///
    /// Extent equality alone is the wrong test in both directions. It REJECTS
    /// real progress: turning one opaque region into three stable object
    /// obligations leaves the unresolved extent unchanged while making every
    /// piece independently retryable and dischargeable. And it ACCEPTS fake
    /// progress: a provider can repartition a region into children whose union
    /// equals the parent, with fresh keys and rotated tokens, forever.
    ///
    /// So progress is judged across several dimensions, and token rotation or
    /// error reclassification alone is not one of them.
    ///
    /// A proof alone is not one either, while residue remains. Every residual
    /// child takes the answered sighting's whole domain, so the ledger cannot
    /// see a partial proof shrink what is owed, and the proof a split carries
    /// can never discharge its children (they are stamped above it).
    /// Crediting any non-empty `proved` let an account answer every pass with
    /// the same partial proof and a fresh replayable child, and never be
    /// charged. Remembering what each lineage proved was weighed and refused:
    /// it measures novelty but bounds nothing, since an account can prove a
    /// new sliver of an unbounded window forever. A split that leaves NO
    /// residue has been checked to cover its sighting with its own proofs
    /// (`replace_obligation`), so it is the one proof-bearing split that
    /// progressed; charging it would bill the lineage's open siblings for a
    /// sighting that closed.
    fn classify_progress(
        &self,
        parent: &Observation,
        children: &[InventoryObligation],
    ) -> ReplacementProgress {
        if children.is_empty() {
            return ReplacementProgress::Progressed;
        }
        // An opaque region becoming addressable objects is progress even at
        // identical extent.
        let parent_is_region = matches!(parent.target, Some(InventoryRepairTarget::Region { .. }));
        let children_are_objects = !children.is_empty()
            && children
                .iter()
                .all(|c| matches!(c, InventoryObligation::Object { .. }));
        if parent_is_region && children_are_objects {
            return ReplacementProgress::Progressed;
        }
        // A barrier becoming durably replayable is progress: repair authority
        // strictly improved.
        if children.iter().any(|child| {
            matches!(
                child,
                InventoryObligation::Region {
                    recovery: bifrost_types::RegionRecovery::DurableReplay { .. },
                    ..
                }
            )
        }) && parent.target.is_none()
        {
            return ReplacementProgress::Progressed;
        }
        ReplacementProgress::Stalled
    }

    /// Operator action: accept the loss at `key`.
    ///
    /// Targets ONE occurrence. A waiver keyed on a failure label would
    /// authorize every future failure of that class - Graph's
    /// "scope:unidentifiable-value" describes a class, not a region - and
    /// authorizing unknown future loss is a different and much larger decision
    /// than accepting a loss you can see.
    ///
    /// Returns whether anything matched.
    pub fn waive(&mut self, key: &ObligationKey, by: String, at_unix_seconds: i64) -> bool {
        let by = OperatorId(by);
        let at_unix_seconds = UnixSeconds(at_unix_seconds);
        let mut waived = false;
        if let Some(entry) = self.entries.get_mut(key) {
            // Policy only. `proof` stays `Unresolved` forever: nothing was
            // proved, somebody decided to live without it.
            entry.policy = EntryPolicy::Waived {
                by: by.clone(),
                at_unix_seconds,
            };
            waived = true;
        }
        if let Some(barrier) = self.barriers.get_mut(key) {
            barrier.policy = BarrierPolicy::Waived {
                by,
                at_unix_seconds,
            };
            waived = true;
        }
        self.settle_lineages();
        waived
    }

    /// Operator action: stop automatic retries without accepting the loss.
    pub fn block(&mut self, key: &ObligationKey) -> bool {
        // Accepted loss is an audited, terminal decision. An operator asking
        // to stop retries must not revoke a waiver on either record.
        let mut blocked = false;
        if let Some(entry) = self.entries.get_mut(key)
            && !entry.policy.is_waived()
        {
            entry.policy = EntryPolicy::OperatorBlocked;
            blocked = true;
        }
        if let Some(barrier) = self.barriers.get_mut(key)
            && !barrier.policy.is_waived()
        {
            barrier.policy = BarrierPolicy::OperatorBlocked;
            blocked = true;
        }
        self.settle_lineages();
        blocked
    }

    /// Operator action: lift a block on the barrier at `key` WITHOUT accepting
    /// the loss, returning the incident to `Undecided` so automatic walks may
    /// look again.
    ///
    /// An enterprise operator who blocked a wall whose region has since
    /// vanished (deleted mail, ids re-minted by a schema reset) expects to say
    /// "look again" without declaring loss nobody has seen; waiving was the
    /// only lever before. The incident stays: it still withholds completion
    /// until a covering proof removes it or an operator waives it.
    ///
    /// Barriers only, and only `OperatorBlocked`. A waiver is the terminal,
    /// audited policy and is not revoked here. A same-key entry is untouched:
    /// an entry's block may be the automatic one an exhausted lineage budget
    /// sets, and re-arming it is a budget decision, not a re-observation.
    ///
    /// Returns whether an incident changed.
    pub fn release_barrier(&mut self, key: &ObligationKey) -> bool {
        match self.barriers.get_mut(key) {
            Some(barrier) if matches!(barrier.policy, BarrierPolicy::OperatorBlocked) => {
                barrier.policy = BarrierPolicy::Undecided;
                true
            }
            _ => false,
        }
    }
}

#[cfg(test)]
fn domains_may_join(proof: &CoverageDomain, target: &CoverageDomain) -> bool {
    if proof.scope != target.scope {
        return false;
    }
    match (&proof.coordinate, &target.coordinate) {
        (CoverageCoordinate::Full, _) => true,
        (CoverageCoordinate::TimeRange(_), CoverageCoordinate::TimeRange(_)) => true,
        (CoverageCoordinate::UidRange(a), CoverageCoordinate::UidRange(b)) => a.same_epoch(*b),
        // Retention only: a legacy proof is kept beside a legacy target of its
        // UIDVALIDITY as before, though it discharges nothing.
        (CoverageCoordinate::LegacyUidRange(a), CoverageCoordinate::LegacyUidRange(b)) => {
            a.uid_validity() == b.uid_validity()
        }
        (CoverageCoordinate::PageRange(_), CoverageCoordinate::PageRange(_)) => {
            proof.snapshot.same_snapshot_as(&target.snapshot)
        }
        (CoverageCoordinate::ProviderRegion { .. }, CoverageCoordinate::ProviderRegion { .. }) => {
            proof.covers(target)
        }
        _ => false,
    }
}

type RegionKey<'a> = (&'a str, &'a [u8]);

/// One index per walk coordinate and identity. A full proof is the only
/// cross-coordinate answer. Unstable page snapshots never join, even with
/// themselves, so positional evidence cannot clear debt in a different walk.
struct ProofIndex<'a> {
    scopes: HashMap<&'a CursorScope, ScopeProofs<'a>>,
}

#[derive(Default)]
struct ScopeProofs<'a> {
    newest_full: Option<WalkGeneration>,
    time: IntervalBucket<i128>,
    // Keyed by the (message view, UIDVALIDITY) epoch. A legacy UID coordinate
    // of unknown view has no bucket: it neither proves nor is proved by a
    // UID interval, only by a full walk.
    uid: HashMap<(bifrost_types::ImapMessageView, u32), IntervalBucket<u64>>,
    page: HashMap<&'a [u8], IntervalBucket<u32>>,
    regions: HashMap<RegionKey<'a>, WalkGeneration>,
}

type ProofInterval<K> = (K, K, WalkGeneration);

struct IntervalBucket<K> {
    intervals: Vec<ProofInterval<K>>,
    root: Option<IntervalNode<K>>,
}

impl<K> Default for IntervalBucket<K> {
    fn default() -> Self {
        Self {
            intervals: Vec::new(),
            root: None,
        }
    }
}

impl<K: Ord + Copy> IntervalBucket<K> {
    fn build(&mut self) {
        self.intervals.sort_unstable();
        self.root = (!self.intervals.is_empty()).then(|| IntervalNode::build(&self.intervals));
        self.intervals = Vec::new();
    }

    fn covers(&self, generation: WalkGeneration, (from, to): (K, K)) -> bool {
        let mut reached = None;
        if let Some(root) = &self.root {
            root.extend(generation, from, to, &mut reached);
        }
        reached.is_some_and(|end| end >= to)
    }
}

/// A balanced tree ordered by interval start. Subtrees outside the frontier
/// or generation cut are skipped. A subtree entirely eligible at the current
/// frontier contributes its maximum end in one step, so a large bucket of
/// old or overlapping proofs does not make every target read each interval.
struct IntervalNode<K> {
    first_start: K,
    last_start: K,
    max_end: K,
    oldest: WalkGeneration,
    newest: WalkGeneration,
    children: Option<Box<[Self; 2]>>,
}

impl<K: Ord + Copy> IntervalNode<K> {
    fn build(intervals: &[ProofInterval<K>]) -> Self {
        match intervals {
            [] => unreachable!("interval nodes hold a nonempty range"),
            &[(from, to, generation)] => Self {
                first_start: from,
                last_start: from,
                max_end: to,
                oldest: generation,
                newest: generation,
                children: None,
            },
            _ => {
                let (left, right) = intervals.split_at(intervals.len() / 2);
                let left = Self::build(left);
                let right = Self::build(right);
                Self {
                    first_start: left.first_start,
                    last_start: right.last_start,
                    max_end: left.max_end.max(right.max_end),
                    oldest: left.oldest.min(right.oldest),
                    newest: left.newest.max(right.newest),
                    children: Some(Box::new([left, right])),
                }
            }
        }
    }

    fn extend(&self, minimum: WalkGeneration, from: K, to: K, reached: &mut Option<K>) {
        let frontier = reached.unwrap_or(from);
        if self.newest < minimum
            || self.first_start > frontier
            || self.max_end < frontier
            || reached.is_some_and(|end| end >= to || self.max_end <= end)
        {
            return;
        }
        if self.oldest >= minimum && self.last_start <= frontier {
            *reached = Some(self.max_end);
        } else if let Some(children) = &self.children {
            for child in children.as_ref() {
                child.extend(minimum, from, to, reached);
            }
        }
    }
}

impl<'a> ProofIndex<'a> {
    fn new(proofs: &'a [(WalkGeneration, CoverageDomain)]) -> Self {
        let mut scopes: HashMap<&CursorScope, ScopeProofs<'_>> = HashMap::new();
        for (generation, proof) in proofs {
            let slot = scopes.entry(&proof.scope).or_default();
            let generation = *generation;
            match &proof.coordinate {
                CoverageCoordinate::Full => {
                    slot.newest_full = slot.newest_full.max(Some(generation));
                }
                CoverageCoordinate::TimeRange(window) => {
                    let (from, to) = time_key(window.from(), window.to());
                    slot.time.intervals.push((from, to, generation));
                }
                CoverageCoordinate::UidRange(window) => {
                    slot.uid
                        .entry((window.view(), window.uid_validity()))
                        .or_default()
                        .intervals
                        .push((window.from(), window.to(), generation));
                }
                CoverageCoordinate::PageRange(window) => {
                    if let Some(snapshot) = proof.snapshot.0.as_deref() {
                        slot.page.entry(snapshot).or_default().intervals.push((
                            window.from(),
                            window.to(),
                            generation,
                        ));
                    }
                }
                CoverageCoordinate::ProviderRegion { namespace, region } => {
                    slot.regions
                        .entry((namespace, region))
                        .and_modify(|newest| *newest = (*newest).max(generation))
                        .or_insert(generation);
                }
                _ => {}
            }
        }
        for slot in scopes.values_mut() {
            slot.time.build();
            for bucket in slot.uid.values_mut() {
                bucket.build();
            }
            for bucket in slot.page.values_mut() {
                bucket.build();
            }
        }
        Self { scopes }
    }

    fn covers(&self, generation: WalkGeneration, target: &CoverageDomain) -> bool {
        let Some(slot) = self.scopes.get(&target.scope) else {
            return false;
        };
        if slot.newest_full.is_some_and(|newest| newest >= generation) {
            return true;
        }
        match &target.coordinate {
            CoverageCoordinate::TimeRange(window) => slot
                .time
                .covers(generation, time_key(window.from(), window.to())),
            CoverageCoordinate::UidRange(window) => slot
                .uid
                .get(&(window.view(), window.uid_validity()))
                .is_some_and(|bucket| bucket.covers(generation, (window.from(), window.to()))),
            CoverageCoordinate::PageRange(window) => target
                .snapshot
                .0
                .as_deref()
                .and_then(|snapshot| slot.page.get(snapshot))
                .is_some_and(|bucket| bucket.covers(generation, (window.from(), window.to()))),
            CoverageCoordinate::ProviderRegion { namespace, region } => slot
                .regions
                .get(&(namespace.as_str(), region.as_slice()))
                .is_some_and(|&newest| newest >= generation),
            _ => false,
        }
    }
}

/// A time window as the ordered pair the frontier scan reads, widened to
/// `i128` so an unbounded end sorts strictly past every finite one: an
/// unbounded lower end is one below `i64::MIN`, an unbounded upper end one
/// above `i64::MAX`. Mapping them onto the extreme `i64` instead let a union
/// of two finite windows reaching `i64::MIN` and `i64::MAX` cover a window
/// unbounded on both ends, which [`CoverageDomain::covers`] never does.
fn time_key(from: Option<i64>, to: Option<i64>) -> (i128, i128) {
    (
        from.map_or(i128::from(i64::MIN) - 1, i128::from),
        to.map_or(i128::from(i64::MAX) + 1, i128::from),
    )
}

/// Whether intervals, already sorted ascending, reach from `target.0` to
/// `target.1` without a gap.
#[cfg(test)]
fn sorted_union_covers<K: Ord + Copy>(
    intervals: impl Iterator<Item = (K, K)>,
    target: (K, K),
) -> bool {
    let (target_from, target_to) = target;
    let mut reached = target_from;
    for (from, to) in intervals {
        if to <= reached || from > reached {
            continue;
        }
        reached = reached.max(to);
        if reached >= target_to {
            return true;
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::{
        BarrierIncident, BarrierPolicy, DebtLedger, DischargeEvidence, EntryPolicy, ProofStatus,
        ReplacementProgress, ReplacementRefusal,
    };
    use bifrost_types::{
        AccountErrorBuilder, CoverageCoordinate, CoverageDomain, CursorScope, DiagnosticText,
        InventoryCoverageReport, InventoryObligation, ObjectId, ObjectType, ObligationKey,
        PrimaryCause, RegionRecovery, RequestCause, SnapshotIdentity,
    };

    fn scope() -> CursorScope {
        CursorScope::Type(ObjectType::Email)
    }

    fn error() -> bifrost_types::AccountError {
        AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
            detail: DiagnosticText::support_only("unrepresentable"),
        }))
        .try_build()
        .expect("valid account error classification")
    }

    fn object(key: &str) -> InventoryObligation {
        InventoryObligation::Object {
            key: ObligationKey(key.as_bytes().to_vec()),
            id: ObjectId(key.to_string()),
            error: error(),
            repair: Vec::new(),
        }
    }

    fn time_domain(from: i64, to: i64) -> CoverageDomain {
        CoverageDomain {
            scope: scope(),
            coordinate: CoverageCoordinate::TimeRange(
                bifrost_types::TimeWindow::new(Some(from), Some(to)).expect("ordered window"),
            ),
            snapshot: SnapshotIdentity::unstable(),
        }
    }

    fn folded_report(domain: CoverageDomain, keys: &[&str], generation: u64) -> DebtLedger {
        let mut report = DebtLedger::new();
        report.ingest_debt_only(
            &InventoryCoverageReport::degraded(domain, keys.iter().map(|k| object(k)).collect()),
            crate::cursor::WalkGeneration::for_test(generation),
            0,
        );
        report
    }

    fn g(value: u64) -> crate::cursor::WalkGeneration {
        crate::cursor::WalkGeneration::for_test(value)
    }

    /// Each open sighting of `key`: its domain and generation.
    fn domains(
        ledger: &DebtLedger,
        key: &ObligationKey,
    ) -> Vec<(CoverageDomain, crate::cursor::WalkGeneration)> {
        ledger
            .entry(key)
            .expect("entry")
            .observations()
            .iter()
            .map(|observation| (observation.domain.clone(), observation.generation))
            .collect()
    }

    /// A folded predecessor's acknowledgement admits an absent key, adds an
    /// older sighting in another domain BESIDE an open entry's newer one
    /// (neither displaces the other, so a proof of either domain alone
    /// cannot close the key), and reopens a discharged one whatever the
    /// stamps.
    #[test]
    fn folded_debt_admission_keeps_both_sightings_and_reopens_a_discharge() {
        let a = ObligationKey(b"a".to_vec());
        let b = ObligationKey(b"b".to_vec());
        let folded = |generation: u64| [folded_report(time_domain(0, 10), &["a", "b"], generation)];
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(30, 90), vec![object("a")]),
            crate::cursor::WalkGeneration::for_test(2),
            100,
        );

        ledger.admit_folded_debt(&folded(1), 200);
        assert_eq!(
            domains(&ledger, &a),
            vec![(time_domain(30, 90), g(2)), (time_domain(0, 10), g(1))],
            "an older sighting elsewhere joins a newer open entry"
        );
        assert!(ledger.entry(&b).expect("absent debt admitted").is_open());

        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(30, 90)),
            crate::cursor::WalkGeneration::for_test(3),
            250,
        );
        assert_eq!(
            domains(&ledger, &a),
            vec![(time_domain(0, 10), g(1))],
            "a proof closes only the sighting it covers"
        );
        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 10)),
            crate::cursor::WalkGeneration::for_test(3),
            260,
        );
        assert!(!ledger.entry(&a).expect("retained").is_open());

        ledger.admit_folded_debt(&folded(1), 300);
        assert!(
            ledger.entry(&a).expect("retained").is_open(),
            "a discharged gap re-observed by a folded page is owed again, even \
             at an older stamp"
        );
        assert_eq!(
            ledger.entry(&a).expect("retained").generation,
            g(2),
            "a reopen keeps the entry's generation high-water"
        );
    }

    /// An entry stamped by a prior attachment's receipt can sit above walks
    /// this attachment issued before the import. Such a walk's folded page
    /// that sees the key missing again after a repair discharged it must
    /// reopen it, or the folded acknowledgement commits its position past
    /// a gap nothing records.
    #[test]
    fn a_folded_page_older_than_an_imported_stamp_reopens_a_repaired_entry() {
        let k = ObligationKey(b"k".to_vec());
        let mut ledger = DebtLedger::new();
        ledger.replay_ack_report(&folded_report(time_domain(0, 10), &["k"], 90), 100, false);
        assert!(ledger.discharge_repaired(
            &k,
            ledger.binding_at(&k, crate::cursor::WalkGeneration::for_test(90)),
            DischargeEvidence::ProvedIrrelevant {
                detail: "repaired".into(),
            },
        ));
        ledger.admit_folded_debt(&[folded_report(time_domain(0, 10), &["k"], 11)], 200);
        assert!(ledger.entry(&k).expect("retained").is_open());
    }

    /// A folded receipt is merged whole before the ledger compacts. Compacted
    /// between its reports, a discharged, waived key that a later report of
    /// the same receipt reopens would be folded away first and come back a
    /// fresh `Automatic` entry, its operator decision gone.
    #[test]
    fn a_folded_receipt_does_not_compact_between_its_reports() {
        let k = ObligationKey(b"k".to_vec());
        let mut ledger = DebtLedger::new();
        let fillers: Vec<_> = (0..super::COMPACTION_THRESHOLD - 2)
            .map(|index| object(&format!("filler-{index}")))
            .collect();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(30, 90), fillers),
            g(1),
            100,
        );
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(0, 10), vec![object("k")]),
            g(1),
            100,
        );
        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 10)),
            g(2),
            150,
        );
        assert!(ledger.waive(&k, "operator".into(), 160));
        assert!(!ledger.entry(&k).expect("retained").is_open());
        assert_eq!(ledger.entries().count(), super::COMPACTION_THRESHOLD - 1);

        ledger.admit_folded_debt(
            &[
                folded_report(time_domain(30, 90), &["unrelated"], 3),
                folded_report(time_domain(0, 10), &["k"], 3),
            ],
            200,
        );
        let entry = ledger.entry(&k).expect("reopened");
        assert!(entry.is_open());
        assert!(
            entry.policy.is_waived(),
            "the operator's waiver survives a receipt that crosses the threshold"
        );
    }

    /// A key seen missing in disjoint domains is owed in each until each is
    /// covered at its own stamp, whatever order the sightings arrive in. The
    /// same sighting again coalesces, keeping the newer stamp, so an older
    /// proof cannot close it.
    #[test]
    fn a_key_seen_in_two_domains_is_owed_in_both() {
        let k = ObligationKey(b"k".to_vec());
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(0, 10), vec![object("k")]),
            g(8),
            100,
        );
        ledger.admit_folded_debt(
            &[
                folded_report(time_domain(30, 90), &["k"], 12),
                folded_report(time_domain(0, 10), &["k"], 11),
            ],
            200,
        );
        assert_eq!(
            domains(&ledger, &k),
            vec![(time_domain(0, 10), g(11)), (time_domain(30, 90), g(12))]
        );
        assert_eq!(ledger.entry(&k).expect("owed").generation, g(12));

        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 10)),
            g(10),
            250,
        );
        assert_eq!(
            domains(&ledger, &k).len(),
            2,
            "a proof older than the coalesced sighting closes nothing"
        );
        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(30, 90)),
            g(13),
            300,
        );
        assert!(
            ledger.entry(&k).expect("retained").is_open(),
            "a proof of one domain leaves the other sighting owed"
        );
        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 10)),
            g(13),
            400,
        );
        assert!(!ledger.entry(&k).expect("retained").is_open());
    }

    /// A sighting in another domain is added beside a planned one and does
    /// not move it, so the repair planned against the first still answers
    /// it, and closes only it. The same sighting again does refresh the
    /// revision: a result read before a re-sighting must not close it.
    #[test]
    fn a_repair_answers_only_the_sighting_it_was_planned_against() {
        let k = ObligationKey(b"k".to_vec());
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(0, 10), vec![object("k")]),
            g(8),
            100,
        );
        let planned = ledger.entry(&k).expect("owed").observations()[0].repair_binding();
        ledger.admit_folded_debt(&[folded_report(time_domain(30, 90), &["k"], 12)], 200);
        assert!(ledger.binds(&k, planned));
        assert_eq!(ledger.repairable().count(), 2, "one repair per sighting");

        assert!(ledger.discharge_repaired(
            &k,
            planned,
            DischargeEvidence::ProvedIrrelevant {
                detail: "out of scope".into(),
            },
        ));
        assert_eq!(domains(&ledger, &k), vec![(time_domain(30, 90), g(12))]);
        assert!(ledger.entry(&k).expect("owed").is_open());

        let second = ledger.entry(&k).expect("owed").observations()[0].repair_binding();
        ledger.admit_folded_debt(&[folded_report(time_domain(30, 90), &["k"], 12)], 300);
        assert_eq!(domains(&ledger, &k).len(), 1, "the same sighting coalesces");
        assert!(
            !ledger.binds(&k, second),
            "a re-sighting refreshes the revision even at the same stamp"
        );
    }

    fn identified(
        domain: CoverageDomain,
        keys: &[&str],
        generation: u64,
    ) -> crate::cursor::coverage::StampedReport {
        crate::cursor::coverage::StampedReport {
            report: InventoryCoverageReport::degraded(
                domain,
                keys.iter().map(|key| object(key)).collect(),
            ),
            generation: g(generation),
            origin: Some(super::ReportOrigin::mint()),
        }
    }

    /// The receipt row a token or folded prefix carries for one claim report.
    fn receipt_of(stamped: &crate::cursor::coverage::StampedReport) -> DebtLedger {
        let mut receipt = DebtLedger::new();
        receipt.ingest_report_evidence(stamped, 0);
        receipt
    }

    /// One report admitted through a second door while its sighting is open
    /// changes nothing: a repair planned against it still binds, through the
    /// folded door, the replay door and the debt-only door alike.
    #[test]
    fn a_second_door_on_an_open_sighting_keeps_its_repair_binding() {
        let k = ObligationKey(b"k".to_vec());
        let stamped = identified(time_domain(0, 10), &["k"], 8);
        let mut ledger = DebtLedger::new();
        ledger.admit_folded_debt(&[receipt_of(&stamped)], 100);
        let planned = ledger.entry(&k).expect("owed").observations()[0].repair_binding();

        ledger.ingest_stamped(&stamped, 200);
        ledger.replay_ack_report(&receipt_of(&stamped), 300, false);
        ledger.ingest_stamped_debt(&stamped, 400);
        ledger.admit_folded_debt(&[receipt_of(&stamped)], 500);
        assert!(
            ledger.binds(&k, planned),
            "a copy of the same report must not refresh the revision"
        );
        assert_eq!(domains(&ledger, &k), vec![(time_domain(0, 10), g(8))]);

        // A new report of the same gap is fresh evidence and does refresh it.
        ledger.ingest_stamped_debt(&identified(time_domain(0, 10), &["k"], 8), 600);
        assert!(!ledger.binds(&k, planned));
    }

    /// A copy of a report whose sighting a bound repair closed does not reopen
    /// the entry, whichever door presents it, and the history survives the
    /// codec. A fresh report of the same key still reopens it.
    #[test]
    fn a_repaired_sighting_is_not_reopened_by_a_copy_of_its_report() {
        let k = ObligationKey(b"k".to_vec());
        let stamped = identified(time_domain(0, 10), &["k"], 8);
        let mut ledger = DebtLedger::new();
        ledger.admit_folded_debt(&[receipt_of(&stamped)], 100);
        let planned = ledger.entry(&k).expect("owed").observations()[0].repair_binding();
        assert!(ledger.discharge_repaired(
            &k,
            planned,
            DischargeEvidence::ProvedIrrelevant {
                detail: "gone".into(),
            },
        ));
        assert!(!ledger.entry(&k).expect("kept").is_open());

        let mut ledger = crate::cursor::decode_ledger_strict(
            &crate::cursor::ledger_envelope::encode_ledger(&ledger),
        )
        .expect("round trip");
        ledger.ingest_stamped(&stamped, 200);
        ledger.replay_ack_report(&receipt_of(&stamped), 300, false);
        ledger.ingest_stamped_debt(&stamped, 400);
        ledger.admit_folded_debt(&[receipt_of(&stamped)], 500);
        assert!(
            !ledger.entry(&k).expect("kept").is_open(),
            "the repair answered this report; a copy of it is no new gap"
        );

        ledger.ingest_stamped_debt(&identified(time_domain(0, 10), &["k"], 9), 600);
        assert!(ledger.entry(&k).expect("kept").is_open());
    }

    /// A sighting a PROOF closed is re-admitted by a later copy: the survivor
    /// ingests its claim in order, and a proof ahead of a degraded report a
    /// folded prefix already admitted must leave that report owed.
    #[test]
    fn a_proof_ahead_of_a_pre_admitted_report_leaves_it_owed() {
        let k = ObligationKey(b"k".to_vec());
        let stamped = identified(time_domain(0, 10), &["k"], 8);
        let mut ledger = DebtLedger::new();
        ledger.admit_folded_debt(&[receipt_of(&stamped)], 100);
        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 10)),
            g(8),
            200,
        );
        assert!(!ledger.entry(&k).expect("kept").is_open());
        ledger.ingest_stamped(&stamped, 300);
        assert!(ledger.entry(&k).expect("owed").is_open());
    }

    /// One report naming a key twice with different targets is two sightings:
    /// identity is per obligation, so a copy of the report admits neither
    /// twice and the first does not hide the second.
    #[test]
    fn one_report_naming_a_key_twice_keeps_both_sightings() {
        let k = ObligationKey(b"k".to_vec());
        let mut stamped = identified(time_domain(0, 10), &["k"], 8);
        stamped.report = InventoryCoverageReport::degraded(
            time_domain(0, 10),
            vec![
                object("k"),
                InventoryObligation::Object {
                    key: k.clone(),
                    id: ObjectId("other".into()),
                    error: error(),
                    repair: Vec::new(),
                },
            ],
        );
        let mut ledger = DebtLedger::new();
        ledger.ingest_stamped_debt(&stamped, 100);
        assert_eq!(ledger.entry(&k).expect("owed").observations().len(), 2);
        let bindings: Vec<_> = ledger
            .entry(&k)
            .expect("owed")
            .observations()
            .iter()
            .map(super::Observation::repair_binding)
            .collect();
        ledger.admit_folded_debt(&[receipt_of(&stamped)], 200);
        assert_eq!(ledger.entry(&k).expect("owed").observations().len(), 2);
        assert!(bindings.iter().all(|binding| ledger.binds(&k, *binding)));
    }

    #[test]
    fn an_obligation_blocks_completion_until_something_resolves_it() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(CoverageDomain::full(scope()), vec![object("a")]),
            crate::cursor::WalkGeneration::for_test(1),
            100,
        );
        assert!(!ledger.completion_permitted(&scope()));
        assert_eq!(ledger.open_debt().count(), 1);
    }

    /// A later walk over covering ground closes the gap. Without this the
    /// ledger becomes false in the other direction: asserting an outstanding
    /// gap after accepting proof it no longer exists, and blocking the sentinel
    /// forever for no cause.
    #[test]
    fn a_covering_walk_discharges_earlier_debt() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(30, 90), vec![object("a")]),
            crate::cursor::WalkGeneration::for_test(4),
            100,
        );
        ledger.ingest(
            &InventoryCoverageReport {
                domain: time_domain(0, 180),
                outcome: bifrost_types::CoverageOutcome::Complete,
            },
            crate::cursor::WalkGeneration::for_test(5),
            200,
        );

        let entry = ledger
            .entry(&ObligationKey(b"a".to_vec()))
            .expect("entry retained for audit");
        assert!(matches!(entry.proof, ProofStatus::Discharged { .. }));
        assert!(ledger.completion_permitted(&scope()));
    }

    /// The narrower window does not cover the debt, so it must not discharge
    /// it. Getting this wrong is silent loss with a proof record attached.
    #[test]
    fn a_non_covering_complete_walk_discharges_nothing() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(30, 90), vec![object("a")]),
            crate::cursor::WalkGeneration::for_test(4),
            100,
        );
        ledger.ingest(
            &InventoryCoverageReport {
                domain: time_domain(7, 60),
                outcome: bifrost_types::CoverageOutcome::Complete,
            },
            crate::cursor::WalkGeneration::for_test(5),
            200,
        );

        assert!(
            ledger
                .entry(&ObligationKey(b"a".to_vec()))
                .expect("entry")
                .is_open()
        );
        assert!(!ledger.completion_permitted(&scope()));
    }

    #[test]
    fn adjacent_complete_walks_discharge_debt_only_by_their_union() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(30, 90), vec![object("a")]),
            crate::cursor::WalkGeneration::for_test(4),
            100,
        );
        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(7, 60)),
            crate::cursor::WalkGeneration::for_test(5),
            200,
        );
        assert!(
            ledger
                .entry(&ObligationKey(b"a".to_vec()))
                .expect("entry")
                .is_open()
        );

        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(60, 180)),
            crate::cursor::WalkGeneration::for_test(6),
            300,
        );
        assert!(matches!(
            ledger
                .entry(&ObligationKey(b"a".to_vec()))
                .expect("entry")
                .proof,
            ProofStatus::Discharged { .. }
        ));
    }

    /// A split's residue is owed on the split's own word, so nothing proved
    /// before it was recorded may close it. Here another open target keeps
    /// the split's own `[5,10)` proof and an earlier `[0,5)` proof alive;
    /// stamped at the binding generation, the child took their union as cover
    /// on the next unrelated proof.
    #[test]
    fn a_split_residue_is_not_discharged_by_its_own_proofs() {
        let child = ObligationKey(b"child".to_vec());
        let mut ledger = DebtLedger::new();
        let binding = crate::cursor::WalkGeneration::for_test(1);
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(0, 10), vec![object("parent")]),
            binding,
            100,
        );
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(0, 20), vec![object("other")]),
            binding,
            100,
        );
        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 5)),
            binding,
            150,
        );
        ledger
            .replace_obligation(
                &ObligationKey(b"parent".to_vec()),
                &[time_domain(5, 10)],
                &[object("child")],
                ledger.binding_at(&ObligationKey(b"parent".to_vec()), binding),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        assert!(ledger.entry(&child).expect("child").is_open());
        assert!(
            matches!(
                &ledger.entry(&ObligationKey(b"parent".to_vec())).expect("parent").proof,
                ProofStatus::Discharged {
                    evidence: DischargeEvidence::ReplacedByChildren { children },
                } if *children == [child.clone()]
            ),
            "the split's proofs joining a retained one must not rewrite what \
             closed the parent"
        );

        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(500, 600)),
            crate::cursor::WalkGeneration::for_test(2),
            300,
        );
        assert!(
            ledger.entry(&child).expect("child").is_open(),
            "the split's own proofs must not discharge the residue it reported owed"
        );
    }

    /// A walk issued after the repair was planned but before the residue was
    /// recorded proves nothing about an object the repair observed later.
    #[test]
    fn a_split_residue_outlives_a_walk_issued_before_it() {
        let child = ObligationKey(b"child".to_vec());
        let mut ledger = DebtLedger::new();
        let binding = crate::cursor::WalkGeneration::for_test(1);
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(0, 10), vec![object("parent")]),
            binding,
            100,
        );
        // Walk 2 is already running when the split lands, so the residue is
        // stamped 3.
        ledger
            .replace_obligation(
                &ObligationKey(b"parent".to_vec()),
                &[],
                &[object("child")],
                ledger.binding_at(&ObligationKey(b"parent".to_vec()), binding),
                crate::cursor::WalkGeneration::for_test(3),
                200,
            )
            .expect("replacement accepted");
        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 10)),
            crate::cursor::WalkGeneration::for_test(2),
            300,
        );
        assert!(ledger.entry(&child).expect("child").is_open());
        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 10)),
            crate::cursor::WalkGeneration::for_test(4),
            400,
        );
        assert!(
            !ledger.entry(&child).expect("child").is_open(),
            "a walk issued after the residue still discharges it"
        );
    }

    /// A stale report must not reverse newer proof.
    #[test]
    fn an_older_generation_cannot_discharge_newer_debt() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(CoverageDomain::full(scope()), vec![object("a")]),
            crate::cursor::WalkGeneration::for_test(9),
            100,
        );
        ledger.ingest(
            &InventoryCoverageReport {
                domain: CoverageDomain::full(scope()),
                outcome: bifrost_types::CoverageOutcome::Complete,
            },
            crate::cursor::WalkGeneration::for_test(3),
            200,
        );
        assert!(
            ledger
                .entry(&ObligationKey(b"a".to_vec()))
                .expect("entry")
                .is_open()
        );
    }

    /// The load-bearing separation: a waiver is accepted loss, not proof. It
    /// unblocks the sentinel, and the record still says nothing was ever
    /// proved - otherwise an audit cannot tell coverage from resignation.
    #[test]
    fn a_waiver_unblocks_completion_without_claiming_proof() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(CoverageDomain::full(scope()), vec![object("a")]),
            crate::cursor::WalkGeneration::for_test(1),
            100,
        );
        assert!(ledger.waive(&ObligationKey(b"a".to_vec()), "operator".into(), 500));

        let entry = ledger.entry(&ObligationKey(b"a".to_vec())).expect("entry");
        assert_eq!(
            entry.proof,
            ProofStatus::Unresolved,
            "a waiver proves nothing"
        );
        assert!(entry.policy.is_waived());
        assert!(!entry.blocks_completion());
        assert!(ledger.completion_permitted(&scope()));
    }

    /// Rediscovery reopens proof but must not touch policy: an operator's
    /// decision stands until the operator revokes it.
    #[test]
    fn rediscovery_reopens_proof_and_preserves_history() {
        let mut ledger = DebtLedger::new();
        let report =
            InventoryCoverageReport::degraded(CoverageDomain::full(scope()), vec![object("a")]);
        ledger.ingest(&report, crate::cursor::WalkGeneration::for_test(1), 100);
        ledger.block(&ObligationKey(b"a".to_vec()));
        ledger.ingest(&report, crate::cursor::WalkGeneration::for_test(2), 900);

        let entry = ledger.entry(&ObligationKey(b"a".to_vec())).expect("entry");
        assert_eq!(
            entry.first_seen_unix_seconds, 100,
            "re-raising must not reset history, or no budget is ever reachable"
        );
        assert_eq!(entry.policy, EntryPolicy::OperatorBlocked);
        assert!(entry.is_open());
    }

    /// A barrier is blocked progress, not debt behind an advanced cursor - so
    /// it never enters the entry table, but it does block completion and it
    /// does survive as something an operator can act on.
    #[test]
    fn a_barrier_blocks_completion_without_becoming_ledger_debt() {
        let mut ledger = DebtLedger::new();
        let barrier = InventoryObligation::Region {
            key: ObligationKey(b"page-7".to_vec()),
            failure_label: "unidentifiable-value".into(),
            error: error(),
            recovery: RegionRecovery::barrier(),
        };
        ledger.ingest(
            &InventoryCoverageReport::degraded(CoverageDomain::full(scope()), vec![barrier]),
            crate::cursor::WalkGeneration::for_test(1),
            100,
        );
        assert_eq!(
            ledger.entries().count(),
            0,
            "no checkpoint advanced past it, so there is no debt to hang off one"
        );

        ledger.record_barrier(BarrierIncident {
            key: ObligationKey(b"page-7".to_vec()),
            domain: CoverageDomain::full(scope()),
            generation: crate::cursor::WalkGeneration::for_test(1),
            failure_label: "unidentifiable-value".into(),
            evidence: error().into(),
            policy: BarrierPolicy::Undecided,
            resume_from: None,
        });
        assert!(!ledger.completion_permitted(&scope()));
        assert!(!ledger.barrier_waived(&ObligationKey(b"page-7".to_vec())));

        ledger.waive(&ObligationKey(b"page-7".to_vec()), "operator".into(), 500);
        assert!(ledger.barrier_waived(&ObligationKey(b"page-7".to_vec())));
        assert!(
            ledger.completion_permitted(&scope()),
            "a waived barrier releases the scope; that is the only escape hatch it has"
        );
    }

    /// A delayed crossing can carry an older stamp than the wall it removes.
    /// The incident's own sighting joins the entry, so a proof the incident
    /// could never have cleared does not close the accepted-loss debt.
    #[test]
    fn a_crossing_keeps_the_stamp_of_the_wall_it_removes() {
        let mut ledger = DebtLedger::new();
        let key = ObligationKey(b"wall".to_vec());
        let report = InventoryCoverageReport::degraded(
            CoverageDomain::full(scope()),
            vec![InventoryObligation::Region {
                key: key.clone(),
                failure_label: "unidentifiable-value".into(),
                error: error(),
                recovery: RegionRecovery::barrier(),
            }],
        );
        ledger.record_barrier(BarrierIncident {
            key: key.clone(),
            domain: report.domain.clone(),
            generation: g(20),
            failure_label: "unidentifiable-value".into(),
            evidence: error().into(),
            policy: BarrierPolicy::Undecided,
            resume_from: None,
        });
        assert!(ledger.waive(&key, "operator".into(), 500));
        assert!(ledger.cross_waived_barriers(&report, g(10), 600));
        assert_eq!(domains(&ledger, &key), vec![(report.domain.clone(), g(20))]);

        ledger.ingest(
            &InventoryCoverageReport::complete(report.domain.clone()),
            g(15),
            700,
        );
        assert!(
            ledger.entry(&key).expect("accepted loss").is_open(),
            "a proof older than the wall leaves its debt owed"
        );
    }

    #[test]
    fn a_cumulative_report_keeps_an_already_crossed_barrier_waived() {
        let mut ledger = DebtLedger::new();
        let key = ObligationKey(b"page-7".to_vec());
        let report = InventoryCoverageReport::degraded(
            CoverageDomain::full(scope()),
            vec![InventoryObligation::Region {
                key: key.clone(),
                failure_label: "unidentifiable-value".into(),
                error: error(),
                recovery: RegionRecovery::barrier(),
            }],
        );
        ledger.record_barrier(BarrierIncident {
            key: key.clone(),
            domain: report.domain.clone(),
            generation: crate::cursor::WalkGeneration::for_test(1),
            failure_label: "unidentifiable-value".into(),
            evidence: error().into(),
            policy: BarrierPolicy::Undecided,
            resume_from: None,
        });
        assert!(ledger.waive(&key, "operator".into(), 500));

        assert!(ledger.cross_waived_barriers(
            &report,
            crate::cursor::WalkGeneration::for_test(2),
            600
        ));
        // A later walk records the incident again after its first crossing
        // moved the waiver from the barrier map to the accepted-loss entry.
        ledger.record_barrier(BarrierIncident {
            key: key.clone(),
            domain: report.domain.clone(),
            generation: crate::cursor::WalkGeneration::for_test(3),
            failure_label: "unidentifiable-value".into(),
            evidence: error().into(),
            policy: BarrierPolicy::Undecided,
            resume_from: None,
        });
        assert!(
            ledger.cross_waived_barriers(&report, crate::cursor::WalkGeneration::for_test(2), 600),
            "a cumulative Done report must not recreate the barrier crossed by its batch"
        );
        assert!(matches!(
            &ledger.entry(&key).expect("accepted-loss entry").policy,
            EntryPolicy::Waived { by, at_unix_seconds }
                if by.0 == "operator" && at_unix_seconds.0 == 500
        ));
        assert!(
            ledger
                .entry(&key)
                .expect("accepted-loss entry")
                .policy
                .is_waived()
        );
    }

    #[test]
    fn a_live_barrier_owns_crossing_policy_even_with_a_retained_entry() {
        let mut ledger = DebtLedger::new();
        let key = ObligationKey(b"wall".to_vec());
        let report = InventoryCoverageReport::degraded(
            CoverageDomain::full(scope()),
            vec![region("wall", RegionRecovery::barrier())],
        );
        ledger.record_barrier(BarrierIncident {
            key: key.clone(),
            domain: report.domain.clone(),
            generation: g(1),
            failure_label: "wall".into(),
            evidence: error().into(),
            policy: BarrierPolicy::Undecided,
            resume_from: None,
        });
        assert!(ledger.waive(&key, "first operator".into(), 100));
        let incident = ledger.barriers.get(&key).unwrap().clone();
        assert!(ledger.cross_waived_barriers(&report, g(2), 200));

        // Model a historical ledger with both representations of the key.
        ledger.barriers.insert(key.clone(), incident);
        ledger.barriers.get_mut(&key).unwrap().policy = BarrierPolicy::OperatorBlocked;
        assert!(!ledger.cross_waived_barriers(&report, g(3), 300));
        assert!(ledger.release_barrier(&key));
        assert!(!ledger.cross_waived_barriers(&report, g(3), 300));
        assert!(ledger.entry(&key).unwrap().policy.is_waived());

        assert!(ledger.waive(&key, "current operator".into(), 400));
        ledger.entries.get_mut(&key).unwrap().policy = EntryPolicy::OperatorBlocked;
        assert!(ledger.cross_waived_barriers(&report, g(4), 500));
        assert!(!ledger.block(&key));
        assert!(matches!(
            &ledger.entry(&key).unwrap().policy,
            EntryPolicy::Waived { by, at_unix_seconds }
                if by.0 == "current operator" && at_unix_seconds.0 == 400
        ));
    }

    #[test]
    fn an_operator_can_block_a_barrier_without_accepting_its_loss() {
        let mut ledger = DebtLedger::new();
        let key = ObligationKey(b"page-7".to_vec());
        ledger.record_barrier(BarrierIncident {
            key: key.clone(),
            domain: CoverageDomain::full(scope()),
            generation: crate::cursor::WalkGeneration::for_test(1),
            failure_label: "unidentifiable-value".into(),
            evidence: error().into(),
            policy: BarrierPolicy::Undecided,
            resume_from: None,
        });

        assert!(ledger.block(&key));
        assert_eq!(
            ledger.barriers().next().expect("barrier").policy,
            BarrierPolicy::OperatorBlocked
        );
        assert!(!ledger.completion_permitted(&scope()));
    }

    /// The rescan park is keyed on `OperatorBlocked` alone. A retrying or a
    /// waived barrier must NOT park the scope: retrying is the ordinary state
    /// a barrier is recorded in, so parking on it would stop every
    /// barrier-stopped scope from ever re-walking, and a waived one is
    /// precisely the barrier the walk is now allowed to cross.
    #[test]
    fn only_an_operator_block_parks_a_scopes_rescan() {
        let mut ledger = DebtLedger::new();
        let key = ObligationKey(b"page-7".to_vec());
        ledger.record_barrier(BarrierIncident {
            key: key.clone(),
            domain: CoverageDomain::full(scope()),
            generation: crate::cursor::WalkGeneration::for_test(1),
            failure_label: "unidentifiable-value".into(),
            evidence: error().into(),
            policy: BarrierPolicy::Undecided,
            resume_from: None,
        });
        assert!(
            !ledger.scope_has_blocked_barrier(&scope()),
            "a retrying barrier must keep the rescan running"
        );

        assert!(ledger.block(&key));
        assert!(ledger.scope_has_blocked_barrier(&scope()));

        let other = bifrost_types::CursorScope::Type(bifrost_types::ObjectType::CalendarEvent);
        assert!(
            !ledger.scope_has_blocked_barrier(&other),
            "one scope's block must not park a sibling scope"
        );

        assert!(ledger.waive(&key, "operator".into(), 500));
        assert!(!ledger.block(&key));
        assert!(
            !ledger.scope_has_blocked_barrier(&scope()),
            "an accepted loss stays crossable after a block request"
        );
    }

    fn region(key: &str, recovery: RegionRecovery) -> InventoryObligation {
        InventoryObligation::Region {
            key: ObligationKey(key.as_bytes().to_vec()),
            failure_label: "truncated".into(),
            error: error(),
            recovery,
        }
    }

    fn replayable(key: &str) -> InventoryObligation {
        region(
            key,
            RegionRecovery::DurableReplay {
                token: b"tok".to_vec(),
            },
        )
    }

    fn ingest_one(
        ledger: &mut DebtLedger,
        obligation: InventoryObligation,
        generation: crate::cursor::WalkGeneration,
    ) {
        ledger.ingest(
            &InventoryCoverageReport::degraded(CoverageDomain::full(scope()), vec![obligation]),
            generation,
            100,
        );
    }

    /// A barrier has no repair descriptor, so nothing may try to repair it. Its
    /// only terminal state is an operator waiver.
    #[test]
    fn only_obligations_with_a_repair_descriptor_are_repairable() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            object("a"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ingest_one(
            &mut ledger,
            replayable("r"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ingest_one(
            &mut ledger,
            region("b", RegionRecovery::barrier()),
            crate::cursor::WalkGeneration::for_test(1),
        );
        assert_eq!(ledger.repairable().count(), 2);
    }

    /// A waived or blocked obligation is not retried automatically.
    #[test]
    fn waived_and_blocked_obligations_are_not_repairable() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            object("a"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ingest_one(
            &mut ledger,
            object("b"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ledger.waive(&ObligationKey(b"a".to_vec()), "operator".into(), 1);
        ledger.block(&ObligationKey(b"b".to_vec()));
        assert_eq!(ledger.repairable().count(), 0);
    }

    /// A prior attachment's receipt replayed onto a ledger that holds its key
    /// keeps the operator's waiver and block: replay adds evidence, never
    /// policy. Onto the ledger an unreadable-ledger discard leaves (no
    /// entries, the account rebaseline demand only) the same receipt opens
    /// its keys `Automatic`, and that debt outlives a clean walk stamped
    /// below it, which a ledger without the receipt would have let complete.
    /// The decision was lost by the discard; what replay adds is debt a fresh
    /// walk might never raise (an object deleted since), costing a repair.
    #[test]
    fn a_replayed_receipt_keeps_a_recorded_decision_and_reopens_only_what_a_discard_forgot() {
        let (waived, blocked) = (ObligationKey(b"a".to_vec()), ObligationKey(b"b".to_vec()));
        let mut receipt = DebtLedger::new();
        receipt.ingest(
            &InventoryCoverageReport::degraded(
                CoverageDomain::full(scope()),
                vec![object("a"), object("b")],
            ),
            g(5),
            10,
        );

        let mut intact = receipt.clone();
        assert!(intact.waive(&waived, "operator".into(), 20));
        assert!(intact.block(&blocked));
        intact.replay_ack_report(&receipt, 30, false);
        assert!(intact.entry(&waived).expect("kept").policy.is_waived());
        assert_eq!(
            intact.entry(&blocked).expect("kept").policy,
            EntryPolicy::OperatorBlocked
        );
        assert_eq!(intact.repairable().count(), 0);

        let discarded = || {
            let mut ledger = DebtLedger::default();
            ledger.rebaseline_after_account_clear(crate::RebaselineReason::UnreadableLedger);
            ledger
        };
        let mut replayed = discarded();
        replayed.replay_ack_report(&receipt, 30, false);
        for key in [&waived, &blocked] {
            let entry = replayed.entry(key).expect("imported");
            assert_eq!(entry.policy, EntryPolicy::Automatic);
            assert_eq!(entry.proof, ProofStatus::Unresolved);
        }
        assert_eq!(replayed.repairable().count(), 2);

        let mut fresh = discarded();
        for ledger in [&mut fresh, &mut replayed] {
            ledger.ingest(
                &InventoryCoverageReport::complete(CoverageDomain::full(scope())),
                g(1),
                40,
            );
        }
        assert!(fresh.completion_permitted(&scope()));
        assert!(
            !replayed.completion_permitted(&scope()),
            "a clean walk stamped below the receipt cannot discharge its debt"
        );
    }

    /// A spent budget stops automatic work and NOTHING else. It must never
    /// reach Waived or Discharged: a counter running out is evidence that
    /// retrying is not helping, not a decision about acceptable loss.
    #[test]
    fn an_expired_budget_blocks_rather_than_abandons() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            object("a"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let key = ObligationKey(b"a".to_vec());

        assert!(!ledger.record_attempt(&key, 3));
        assert!(!ledger.record_attempt(&key, 3));
        assert!(
            ledger.record_attempt(&key, 3),
            "the third attempt exhausts it"
        );

        let entry = ledger.entry(&key).expect("entry");
        assert_eq!(entry.policy, EntryPolicy::OperatorBlocked);
        assert!(entry.is_open(), "a spent budget proves nothing");
        assert!(
            entry.blocks_completion(),
            "blocked is not waived - it must still hold the sentinel"
        );
    }

    /// The budget follows the LINEAGE. An account that answers every pass by
    /// replacing an obligation with an equivalent one under a fresh key would
    /// otherwise never exhaust a budget.
    ///
    /// Rewritten when the budget moved off the discharged root into the
    /// per-lineage table: the rule is unchanged, only where the count lives.
    #[test]
    fn attempts_accrue_at_the_lineage_root() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let parent = ObligationKey(b"parent".to_vec());
        ledger.record_attempt(&parent, 10);

        ledger
            .replace_obligation(
                &parent,
                &[],
                &[replayable("child")],
                ledger.binding_at(&parent, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        let child = ObligationKey(b"child".to_vec());
        assert_eq!(ledger.lineage_root(&child), parent);

        // An attempt charged against the child lands on the lineage's budget.
        ledger.record_attempt(&child, 10);
        assert_eq!(
            ledger.lineages().get(&parent).map(|row| row.attempts),
            Some(2),
            "both attempts must accrue to the one lineage"
        );
        assert_eq!(ledger.lineage_budget(&child).expect("budget").attempts, 2);
        assert_eq!(
            ledger.entry(&child).expect("child").policy,
            EntryPolicy::Automatic,
            "the open member remains automatic"
        );
    }

    /// The defect the per-lineage budget closed: expiry used to block only the
    /// discharged root while the open child kept its own `Automatic` policy, so
    /// `repairable` went on planning it and the cap never bound after the
    /// first split.
    #[test]
    fn an_expired_lineage_stops_repairing_its_open_members() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let parent = ObligationKey(b"parent".to_vec());
        ledger
            .replace_obligation(
                &parent,
                &[],
                &[replayable("a"), replayable("b")],
                ledger.binding_at(&parent, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        let a = ObligationKey(b"a".to_vec());
        let b = ObligationKey(b"b".to_vec());

        assert!(!ledger.record_attempt(&a, 2));
        assert!(ledger.record_attempt(&b, 2), "the second charge spends it");

        assert_eq!(
            ledger.repairable().count(),
            0,
            "no member of a spent lineage may be planned again"
        );
        for key in [&a, &b] {
            let entry = ledger.entry(key).expect("member");
            assert_eq!(entry.policy, EntryPolicy::OperatorBlocked);
            assert!(entry.is_open(), "a spent budget proves nothing");
        }
    }

    /// Exhaustion is sticky: a sibling that was closed when the budget ran out
    /// and is later rediscovered rejoins the SPENT lineage, blocked, rather
    /// than coming back `Automatic`.
    #[test]
    fn a_member_reopened_into_a_spent_lineage_comes_back_blocked() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let parent = ObligationKey(b"parent".to_vec());
        ledger
            .replace_obligation(
                &parent,
                &[],
                &[replayable("a"), replayable("b")],
                ledger.binding_at(&parent, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        let a = ObligationKey(b"a".to_vec());
        let b = ObligationKey(b"b".to_vec());
        assert!(ledger.discharge_repaired(
            &b,
            ledger.binding_at(&b, crate::cursor::WalkGeneration::for_test(2)),
            DischargeEvidence::ProvedIrrelevant {
                detail: "covered".into(),
            },
        ));
        assert!(ledger.record_attempt(&a, 1));

        ingest_one(
            &mut ledger,
            replayable("b"),
            crate::cursor::WalkGeneration::for_test(2),
        );
        assert_eq!(
            ledger.entry(&b).expect("reopened").policy,
            EntryPolicy::OperatorBlocked
        );
        assert!(
            !ledger.record_attempt(&a, 100),
            "a larger budget on a later charge does not reopen a spent lineage"
        );
        assert_eq!(ledger.repairable().count(), 0);
    }

    /// Expiry never overwrites an operator decision on a member.
    #[test]
    fn expiry_leaves_a_waived_member_waived() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let parent = ObligationKey(b"parent".to_vec());
        ledger
            .replace_obligation(
                &parent,
                &[],
                &[replayable("a"), replayable("b")],
                ledger.binding_at(&parent, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        let a = ObligationKey(b"a".to_vec());
        let b = ObligationKey(b"b".to_vec());
        assert!(ledger.waive(&a, "op".into(), 500));
        assert!(ledger.record_attempt(&b, 1));

        assert!(ledger.entry(&a).expect("a").policy.is_waived());
        assert_eq!(
            ledger.entry(&b).expect("b").policy,
            EntryPolicy::OperatorBlocked
        );
    }

    /// A split that arrives after the operator blocked the parent must not
    /// move the debt onto fresh `Automatic` children and discharge the only
    /// entry carrying the block.
    #[test]
    fn a_replacement_against_an_operator_decision_is_refused() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let parent = ObligationKey(b"parent".to_vec());
        assert!(ledger.block(&parent));

        assert_eq!(
            ledger.replace_obligation(
                &parent,
                &[],
                &[replayable("child")],
                ledger.binding_at(&parent, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200
            ),
            Err(ReplacementRefusal::PolicyNoLongerRetrying)
        );
        let entry = ledger.entry(&parent).expect("parent");
        assert!(entry.is_open());
        assert_eq!(entry.policy, EntryPolicy::OperatorBlocked);
        assert!(ledger.entry(&ObligationKey(b"child".to_vec())).is_none());
    }

    /// A child named after its own parent or lineage root would mutate the
    /// parent in place and then discharge it, or name itself as its root.
    #[test]
    fn a_child_reusing_a_lineage_key_is_refused() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("root"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let root = ObligationKey(b"root".to_vec());
        assert_eq!(
            ledger.replace_obligation(
                &root,
                &[],
                &[replayable("root")],
                ledger.binding_at(&root, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200
            ),
            Err(ReplacementRefusal::ChildReusesLineageKey)
        );

        ledger
            .replace_obligation(
                &root,
                &[],
                &[replayable("a")],
                ledger.binding_at(&root, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        let a = ObligationKey(b"a".to_vec());
        assert_eq!(
            ledger.replace_obligation(
                &a,
                &[],
                &[replayable("a")],
                ledger.binding_at(&a, crate::cursor::WalkGeneration::for_test(2)),
                crate::cursor::WalkGeneration::for_test(3),
                200
            ),
            Err(ReplacementRefusal::ChildReusesLineageKey)
        );
        assert_eq!(
            ledger.replace_obligation(
                &a,
                &[],
                &[replayable("root")],
                ledger.binding_at(&a, crate::cursor::WalkGeneration::for_test(2)),
                crate::cursor::WalkGeneration::for_test(3),
                200
            ),
            Err(ReplacementRefusal::ChildReusesLineageKey)
        );
        assert!(ledger.entry(&a).expect("a").is_open());
    }

    /// A child whose key is another live lineage's id - here a discharged
    /// root whose own child is still open - would give that child a parent
    /// that itself has a parent.
    #[test]
    fn a_child_naming_another_live_lineage_is_refused() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("x"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ingest_one(
            &mut ledger,
            replayable("r"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ledger
            .replace_obligation(
                &ObligationKey(b"x".to_vec()),
                &[],
                &[replayable("y")],
                ledger.binding_at(
                    &ObligationKey(b"x".to_vec()),
                    crate::cursor::WalkGeneration::for_test(1),
                ),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");

        assert_eq!(
            ledger.replace_obligation(
                &ObligationKey(b"r".to_vec()),
                &[],
                &[replayable("x")],
                ledger.binding_at(
                    &ObligationKey(b"r".to_vec()),
                    crate::cursor::WalkGeneration::for_test(1)
                ),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            ),
            Err(ReplacementRefusal::ChildCollidesWithForeignLineage)
        );
        ledger.validate_lineages().expect("still flat");
    }

    /// A compacted lineage ROOT re-raised while its lineage still has a
    /// retained member rejoins that lineage's budget rather than starting
    /// fresh - the conservative direction, and the pre-compaction behaviour.
    #[test]
    fn a_compacted_root_re_raised_under_a_live_lineage_rejoins_it() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("root"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let root = ObligationKey(b"root".to_vec());
        ledger
            .replace_obligation(
                &root,
                &[],
                &[replayable("child")],
                ledger.binding_at(&root, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        assert!(ledger.record_attempt(&ObligationKey(b"child".to_vec()), 1));
        assert_eq!(ledger.compact_discharged(), 1, "the root folds");

        ingest_one(
            &mut ledger,
            replayable("root"),
            crate::cursor::WalkGeneration::for_test(2),
        );
        assert_eq!(
            ledger.entry(&root).expect("re-raised").policy,
            EntryPolicy::OperatorBlocked,
            "the spent lineage is not reset by folding and re-raising its root"
        );
    }

    /// A discharged entry of another lineage is refused as a child too:
    /// reopening it would carry that lineage's operator decision onto this
    /// residual without anyone deciding it.
    #[test]
    fn a_child_naming_a_discharged_foreign_entry_is_refused() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("x"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ingest_one(
            &mut ledger,
            replayable("r"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ledger
            .replace_obligation(
                &ObligationKey(b"x".to_vec()),
                &[],
                &[replayable("w")],
                ledger.binding_at(
                    &ObligationKey(b"x".to_vec()),
                    crate::cursor::WalkGeneration::for_test(1),
                ),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        let w = ObligationKey(b"w".to_vec());
        assert!(ledger.waive(&w, "op".into(), 500));
        assert!(ledger.discharge_repaired(
            &w,
            ledger.binding_at(&w, crate::cursor::WalkGeneration::for_test(2)),
            DischargeEvidence::ProvedIrrelevant {
                detail: "covered".into(),
            },
        ));

        assert_eq!(
            ledger.replace_obligation(
                &ObligationKey(b"r".to_vec()),
                &[],
                &[replayable("w")],
                ledger.binding_at(
                    &ObligationKey(b"r".to_vec()),
                    crate::cursor::WalkGeneration::for_test(1)
                ),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            ),
            Err(ReplacementRefusal::ChildCollidesWithForeignLineage)
        );
        assert!(!ledger.entry(&w).expect("w").is_open());
    }

    /// Replacement is a SWAP. Leaving the parent open alongside its children
    /// double-counts the extent and replays the parent forever.
    #[test]
    fn replacement_closes_the_parent() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let parent = ObligationKey(b"parent".to_vec());

        ledger
            .replace_obligation(
                &parent,
                &[],
                &[object("child")],
                ledger.binding_at(&parent, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");

        assert!(!ledger.entry(&parent).expect("parent retained").is_open());
        assert!(
            ledger
                .entry(&ObligationKey(b"child".to_vec()))
                .expect("child")
                .is_open()
        );
        assert_eq!(ledger.open_debt().count(), 1);
    }

    /// A split's residual barrier has nowhere honest to go: no walk stopped
    /// at it, and an entry for it would be debt nothing retries. Refused, the
    /// parent stays owed, whether the barrier stands alone or beside a
    /// repairable sibling.
    #[test]
    fn a_split_leaving_a_barrier_is_refused_and_the_parent_stays_owed() {
        for residual in [
            vec![region("b", RegionRecovery::barrier())],
            vec![object("c"), region("b", RegionRecovery::barrier())],
        ] {
            let mut ledger = DebtLedger::new();
            ingest_one(&mut ledger, replayable("parent"), g(1));
            let parent = ObligationKey(b"parent".to_vec());
            assert_eq!(
                ledger.replace_obligation(
                    &parent,
                    &[],
                    &residual,
                    ledger.binding_at(&parent, g(1)),
                    g(2),
                    200,
                ),
                Err(ReplacementRefusal::BarrierResidual)
            );
            assert!(ledger.entry(&parent).expect("parent").is_open());
            assert_eq!(ledger.open_debt().count(), 1);
        }
    }

    /// An empty residual claims the proofs accounted for everything. Proofs
    /// that leave a gap in the answered domain are refused; proofs whose
    /// union covers it, though none does alone, are accepted.
    #[test]
    fn an_empty_residual_must_be_covered_by_the_splits_own_proofs() {
        let parent = ObligationKey(b"parent".to_vec());
        let split = |proved: &[CoverageDomain]| {
            let mut ledger = DebtLedger::new();
            ledger.ingest(
                &InventoryCoverageReport::degraded(time_domain(0, 10), vec![replayable("parent")]),
                g(1),
                100,
            );
            let outcome = ledger.replace_obligation(
                &parent,
                proved,
                &[],
                ledger.binding_at(&parent, g(1)),
                g(2),
                200,
            );
            (outcome, ledger.entry(&parent).expect("parent").is_open())
        };
        assert_eq!(
            split(&[time_domain(0, 4), time_domain(6, 10)]),
            (Err(ReplacementRefusal::ResidueUnaccounted), true)
        );
        assert_eq!(
            split(&[]),
            (Err(ReplacementRefusal::ResidueUnaccounted), true)
        );
        assert_eq!(
            split(&[time_domain(0, 5), time_domain(5, 10)]),
            (Ok(ReplacementProgress::Progressed), false)
        );
    }

    /// A split answers one sighting in one scope. A proof naming another scope
    /// would enter the global sweep and discharge debt there that the request
    /// never named, so the whole split is refused and nothing is swept: the
    /// other scope's debt stays owed and the parent stays open.
    #[test]
    fn a_split_proving_another_scope_is_refused_whole() {
        let parent = ObligationKey(b"parent".to_vec());
        let other_scope = CursorScope::Folder(bifrost_types::FolderId("elsewhere".into()));
        let elsewhere = CoverageDomain::full(other_scope.clone());
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(0, 10), vec![replayable("parent")]),
            g(1),
            100,
        );
        ledger.ingest(
            &InventoryCoverageReport::degraded(elsewhere.clone(), vec![replayable("foreign")]),
            g(1),
            100,
        );
        let outcome = ledger.replace_obligation(
            &parent,
            &[time_domain(0, 10), elsewhere],
            &[],
            ledger.binding_at(&parent, g(1)),
            g(2),
            200,
        );
        assert_eq!(outcome, Err(ReplacementRefusal::ProofOutsideScope));
        assert!(ledger.entry(&parent).expect("parent").is_open());
        assert!(
            ledger
                .entry(&ObligationKey(b"foreign".to_vec()))
                .expect("foreign")
                .is_open(),
            "debt in a scope the request never named stays owed"
        );
    }

    /// The shared shape rules, as the repair pass runs them before publishing.
    #[test]
    fn region_proof_shapes_are_checked_against_the_answered_domain() {
        let answered = time_domain(0, 10);
        let elsewhere = CoverageDomain::full(CursorScope::Folder(bifrost_types::FolderId(
            "elsewhere".into(),
        )));
        let check = |proof| super::check_region_proof(&proof, &answered, g(1));
        assert_eq!(check(bifrost_types::RegionRepairProof::ExactReplay), Ok(()));
        assert_eq!(
            check(bifrost_types::RegionRepairProof::CoveredBy {
                domain: time_domain(0, 20)
            }),
            Ok(())
        );
        assert_eq!(
            check(bifrost_types::RegionRepairProof::CoveredBy {
                domain: time_domain(0, 5)
            }),
            Err(ReplacementRefusal::ProofDoesNotCover)
        );
        assert_eq!(
            check(bifrost_types::RegionRepairProof::CoveredBy {
                domain: elsewhere.clone()
            }),
            Err(ReplacementRefusal::ProofOutsideScope)
        );
        assert_eq!(
            check(bifrost_types::RegionRepairProof::Partitioned {
                proved: vec![elsewhere],
                residual: vec![replayable("child")],
                authority: "test".into(),
            }),
            Err(ReplacementRefusal::ProofOutsideScope)
        );
        assert_eq!(
            check(bifrost_types::RegionRepairProof::Partitioned {
                proved: vec![time_domain(0, 4)],
                residual: Vec::new(),
                authority: "test".into(),
            }),
            Err(ReplacementRefusal::ResidueUnaccounted)
        );
    }

    /// A result that closed nothing is charged only while its entry is still
    /// automatic: an entry an operator waived in flight must not spend the
    /// lineage budget its automatic siblings are still using.
    #[test]
    fn a_failed_result_charges_only_an_automatic_entry() {
        let mut ledger = DebtLedger::new();
        ingest_one(&mut ledger, replayable("owed"), g(1));
        let key = ObligationKey(b"owed".to_vec());
        let binding = ledger.binding_at(&key, g(1));
        let attempts = |ledger: &DebtLedger| ledger.lineage_budget(&key).expect("row").attempts;

        ledger.charge_result(&key, binding, 10);
        assert_eq!(attempts(&ledger), 1, "an automatic entry is charged");

        assert!(ledger.waive(&key, "operator".into(), 0));
        ledger.charge_result(&key, binding, 10);
        assert_eq!(attempts(&ledger), 1, "a waived entry is not");
    }

    /// Turning one opaque region into addressable objects is real progress even
    /// though the unresolved extent is unchanged - each piece is now
    /// independently retryable. Extent equality alone would call this a stall.
    #[test]
    fn a_region_becoming_objects_counts_as_progress() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let progress = ledger
            .replace_obligation(
                &ObligationKey(b"parent".to_vec()),
                &[],
                &[object("c1"), object("c2")],
                ledger.binding_at(
                    &ObligationKey(b"parent".to_vec()),
                    crate::cursor::WalkGeneration::for_test(1),
                ),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        assert_eq!(progress, ReplacementProgress::Progressed);
    }

    /// Repartitioning a region into equally opaque regions, recovering nothing
    /// and proving nothing, is not progress. Left uncharged it is an infinite
    /// loop with fresh keys each pass.
    #[test]
    fn repartitioning_into_equally_opaque_regions_is_a_stall() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let progress = ledger
            .replace_obligation(
                &ObligationKey(b"parent".to_vec()),
                &[],
                &[replayable("r1"), replayable("r2")],
                ledger.binding_at(
                    &ObligationKey(b"parent".to_vec()),
                    crate::cursor::WalkGeneration::for_test(1),
                ),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        assert_eq!(progress, ReplacementProgress::Stalled);
    }

    /// A partial proof beside a replayable residue is a stall, every time it
    /// is repeated. The residue takes the parent's whole domain, so nothing
    /// the ledger can see shrank; crediting the proof let an account answer
    /// every pass the same way, with a fresh child key, and never be charged.
    #[test]
    fn a_repeated_partial_proof_with_a_residue_is_a_stall() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(0, 10), vec![replayable("k0")]),
            g(1),
            100,
        );
        for pass in 0..3_u64 {
            let key = ObligationKey(format!("k{pass}").into_bytes());
            let child = format!("k{}", pass + 1);
            // The first parent was observed by the walk; every later one is
            // the previous split's residue, stamped at that split's residue
            // generation.
            let generation = if pass == 0 { g(1) } else { g(2 * pass) };
            let progress = ledger
                .replace_obligation(
                    &key,
                    &[time_domain(0, 2)],
                    &[replayable(&child)],
                    ledger.binding_at(&key, generation),
                    g(2 * pass + 2),
                    200,
                )
                .expect("replacement accepted");
            assert_eq!(progress, ReplacementProgress::Stalled, "pass {pass}");
        }
    }

    /// A result computed against an older view of an obligation must not close
    /// a version of it that has since been re-raised. Serializing through one
    /// writer orders the messages; it does not reject stale intent.
    #[test]
    fn a_stale_repair_result_cannot_discharge_a_reopened_obligation() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            object("a"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        // Rediscovered by a later walk: the obligation moves to generation 5.
        ingest_one(
            &mut ledger,
            object("a"),
            crate::cursor::WalkGeneration::for_test(5),
        );

        let discharged = ledger.discharge_repaired(
            &ObligationKey(b"a".to_vec()),
            ledger.binding_at(
                &ObligationKey(b"a".to_vec()),
                crate::cursor::WalkGeneration::for_test(1),
            ),
            DischargeEvidence::RepairedAndPublished {
                attempt: bifrost_types::RepairAttemptId(1),
            },
        );
        assert!(
            !discharged,
            "a generation-1 result must not close generation 5"
        );
        assert!(
            ledger
                .entry(&ObligationKey(b"a".to_vec()))
                .expect("entry")
                .is_open()
        );
    }

    /// A child already open under a different root would give one obligation
    /// two lineages, and a budget could then be reset by picking whichever root
    /// is convenient.
    #[test]
    fn a_child_colliding_with_a_foreign_lineage_is_refused() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent-a"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ingest_one(
            &mut ledger,
            replayable("parent-b"),
            crate::cursor::WalkGeneration::for_test(1),
        );

        let refusal = ledger.replace_obligation(
            &ObligationKey(b"parent-a".to_vec()),
            &[],
            &[replayable("parent-b")],
            ledger.binding_at(
                &ObligationKey(b"parent-a".to_vec()),
                crate::cursor::WalkGeneration::for_test(1),
            ),
            crate::cursor::WalkGeneration::for_test(2),
            200,
        );
        assert_eq!(
            refusal,
            Err(ReplacementRefusal::ChildCollidesWithForeignLineage)
        );
    }

    /// The ruling's line, in one test. `Discharged` is terminal, so it folds
    /// into a count and a root; `Unresolved` is not terminal even when waived,
    /// so it stays a live entry with its key intact - a later covering walk can
    /// still discharge it and an operator may still need to act on it.
    #[test]
    fn compaction_folds_the_proved_side_and_leaves_every_waived_entry_whole() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            object("proved"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ingest_one(
            &mut ledger,
            object("waived"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ingest_one(
            &mut ledger,
            object("owed"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        assert!(ledger.waive(&ObligationKey(b"waived".to_vec()), "op".into(), 500));
        assert!(ledger.discharge_repaired(
            &ObligationKey(b"proved".to_vec()),
            ledger.binding_at(
                &ObligationKey(b"proved".to_vec()),
                crate::cursor::WalkGeneration::for_test(1)
            ),
            DischargeEvidence::RepairedAndPublished {
                attempt: bifrost_types::RepairAttemptId(7),
            },
        ));

        assert_eq!(ledger.compact_discharged(), 1);
        assert!(
            ledger.entry(&ObligationKey(b"proved".to_vec())).is_none(),
            "a terminal entry does not survive as an entry"
        );

        let waived = ledger
            .entry(&ObligationKey(b"waived".to_vec()))
            .expect("a waived entry is never compacted");
        assert_eq!(waived.key, ObligationKey(b"waived".to_vec()));
        assert_eq!(
            waived.proof,
            ProofStatus::Unresolved,
            "a waiver proves nothing, so it is not terminal and cannot compact"
        );
        assert!(waived.policy.is_waived());
        assert!(
            ledger.entry(&ObligationKey(b"owed".to_vec())).is_some(),
            "open debt is untouched"
        );

        let audit = ledger.discharge_audit(&scope()).expect("audit recorded");
        assert_eq!(audit.count, 1);
        assert_eq!(
            audit.latest_generation,
            crate::cursor::WalkGeneration::for_test(1)
        );
    }

    /// PRESERVATION CHECK, not a demonstration of a defect: replace
    /// `compact_discharged` with a no-op and this still passes, because the
    /// waived entry was never a fold candidate. It pins the rule that a waived
    /// entry keeps its key - which is what a later covering walk needs - and it
    /// earns its place on that basis alone. The tests that bite the compaction
    /// logic itself are the lineage ones below.
    #[test]
    fn a_covering_walk_still_discharges_a_waived_entry_after_compaction() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(30, 90), vec![object("w")]),
            crate::cursor::WalkGeneration::for_test(4),
            100,
        );
        assert!(ledger.waive(&ObligationKey(b"w".to_vec()), "op".into(), 500));
        ledger.compact_discharged();

        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 180)),
            crate::cursor::WalkGeneration::for_test(5),
            200,
        );
        assert!(matches!(
            ledger
                .entry(&ObligationKey(b"w".to_vec()))
                .expect("entry")
                .proof,
            ProofStatus::Discharged { .. }
        ));
    }

    /// A discharged lineage root is no longer load-bearing: the budget lives in
    /// the lineage table, so compaction folds the root while its child is
    /// still open and the child's charges still reach the cap.
    ///
    /// Rewritten from the pin-era test, which asserted the root SURVIVED
    /// compaction and carried the counter; the rule it pinned (the cap binds
    /// through a live child) is unchanged.
    #[test]
    fn a_discharged_lineage_root_folds_while_its_child_keeps_the_budget() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let parent = ObligationKey(b"parent".to_vec());
        let child = ObligationKey(b"child".to_vec());
        ledger.record_attempt(&parent, 2);
        ledger
            .replace_obligation(
                &parent,
                &[],
                &[replayable("child")],
                ledger.binding_at(&parent, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");

        assert_eq!(ledger.compact_discharged(), 1, "the root folds");
        assert!(ledger.entry(&parent).is_none());
        assert_eq!(ledger.lineage_root(&child), parent);

        assert!(
            ledger.record_attempt(&child, 2),
            "the root's earlier charge still counts toward the cap"
        );
        assert_eq!(
            ledger.entry(&child).expect("child").policy,
            EntryPolicy::OperatorBlocked
        );
    }

    /// Once the child closes too, nothing names the root and both fold.
    #[test]
    fn a_lineage_folds_entirely_once_no_open_entry_names_the_root() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("parent"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        ledger
            .replace_obligation(
                &ObligationKey(b"parent".to_vec()),
                &[],
                &[replayable("child")],
                ledger.binding_at(
                    &ObligationKey(b"parent".to_vec()),
                    crate::cursor::WalkGeneration::for_test(1),
                ),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        assert!(ledger.discharge_repaired(
            &ObligationKey(b"child".to_vec()),
            ledger.binding_at(
                &ObligationKey(b"child".to_vec()),
                crate::cursor::WalkGeneration::for_test(2)
            ),
            DischargeEvidence::ProvedIrrelevant {
                detail: "not owed".into(),
            },
        ));

        assert_eq!(ledger.compact_discharged(), 2);
        assert_eq!(ledger.entries().count(), 0);
        assert_eq!(ledger.discharge_audit(&scope()).expect("audit").count, 2);
    }

    /// What the root PROMISES, and no more: fold a candidate history
    /// independently and the two agree regardless of order, and a history of
    /// the same SIZE over different keys is distinguished. Detection, not proof
    /// of exact history - a sum of digests can in principle collide, and the
    /// doc says so.
    #[test]
    fn audit_fold_is_order_independent_and_distinguishes_sample_histories() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            object("a"),
            crate::cursor::WalkGeneration::for_test(3),
        );
        ingest_one(
            &mut ledger,
            object("b"),
            crate::cursor::WalkGeneration::for_test(3),
        );
        let evidence = || DischargeEvidence::ProvedIrrelevant {
            detail: "not owed".into(),
        };
        assert!(ledger.discharge_repaired(
            &ObligationKey(b"a".to_vec()),
            ledger.binding_at(
                &ObligationKey(b"a".to_vec()),
                crate::cursor::WalkGeneration::for_test(3)
            ),
            evidence()
        ));
        assert!(ledger.discharge_repaired(
            &ObligationKey(b"b".to_vec()),
            ledger.binding_at(
                &ObligationKey(b"b".to_vec()),
                crate::cursor::WalkGeneration::for_test(3)
            ),
            evidence()
        ));
        assert_eq!(ledger.compact_discharged(), 2);
        let audit = *ledger.discharge_audit(&scope()).expect("audit");

        let mut rebuilt = super::DischargeAudit::default();
        rebuilt.fold(
            &ObligationKey(b"b".to_vec()),
            crate::cursor::WalkGeneration::for_test(3),
            &evidence(),
        );
        rebuilt.fold(
            &ObligationKey(b"a".to_vec()),
            crate::cursor::WalkGeneration::for_test(3),
            &evidence(),
        );
        assert_eq!(rebuilt, audit, "the fold is order-independent");

        let mut wrong = super::DischargeAudit::default();
        wrong.fold(
            &ObligationKey(b"a".to_vec()),
            crate::cursor::WalkGeneration::for_test(3),
            &evidence(),
        );
        wrong.fold(
            &ObligationKey(b"c".to_vec()),
            crate::cursor::WalkGeneration::for_test(3),
            &evidence(),
        );
        assert_eq!(wrong.count, audit.count, "same size, different history");
        assert_ne!(wrong.root, audit.root, "the root must see the difference");
    }

    /// The same key discharged, folded, rediscovered and folded again must
    /// count twice. Under an XOR fold the second would cancel the first and the
    /// root would claim the obligation was never discharged at all.
    #[test]
    fn folding_the_same_obligation_twice_does_not_cancel_it() {
        let evidence = DischargeEvidence::ProvedIrrelevant {
            detail: "not owed".into(),
        };
        let mut audit = super::DischargeAudit::default();
        audit.fold(
            &ObligationKey(b"a".to_vec()),
            crate::cursor::WalkGeneration::for_test(3),
            &evidence,
        );
        let once = audit.root;
        audit.fold(
            &ObligationKey(b"a".to_vec()),
            crate::cursor::WalkGeneration::for_test(3),
            &evidence,
        );
        assert_eq!(audit.count, 2);
        assert_ne!(audit.root, once);
        assert_ne!(
            audit.root, [0u8; 32],
            "an additive fold must not cancel a repeated obligation back to the empty root"
        );
    }

    /// The concrete collision the additive FNV-1a root admitted, kept as a
    /// regression: two histories of two ordinary short keys, same size, same
    /// generation, same evidence kind, folding to one identical root. Nobody
    /// chose these keys adversarially - they are two-byte decimal strings - so
    /// this was weakness in the construction, not the unavoidable fact that
    /// finite hashes collide.
    #[test]
    fn the_short_key_collision_that_sank_the_additive_fnv_root_is_gone() {
        let evidence = || DischargeEvidence::ProvedIrrelevant {
            detail: "not owed".into(),
        };
        let fold = |left: &[u8], right: &[u8]| {
            let mut audit = super::DischargeAudit::default();
            audit.fold(
                &ObligationKey(left.to_vec()),
                crate::cursor::WalkGeneration::for_test(3),
                &evidence(),
            );
            audit.fold(
                &ObligationKey(right.to_vec()),
                crate::cursor::WalkGeneration::for_test(3),
                &evidence(),
            );
            audit
        };
        let one = fold(b"00", b"05");
        let other = fold(b"01", b"04");
        assert_eq!(one.count, other.count, "same size, different history");
        assert_eq!(one.latest_generation, other.latest_generation);
        assert_ne!(
            one.root, other.root,
            "these two folded to the same 128-bit FNV sum, which is what made \
             the exactness claim false"
        );
    }

    fn lineage_entry(key: &str, parent: Option<&str>, discharged: bool) -> super::LedgerEntry {
        super::LedgerEntry {
            key: ObligationKey(key.as_bytes().to_vec()),
            generation: crate::cursor::WalkGeneration::for_test(1),
            observations: vec![super::Observation {
                domain: CoverageDomain::full(scope()),
                generation: crate::cursor::WalkGeneration::for_test(1),
                target: None,
                last_error: error().into(),
                revision: super::EntryRevision::fresh(),
                sightings: Vec::new(),
            }],
            proof: if discharged {
                ProofStatus::Discharged {
                    evidence: DischargeEvidence::ReplacedByChildren {
                        children: Vec::new(),
                    },
                }
            } else {
                ProofStatus::Unresolved
            },
            policy: EntryPolicy::Automatic,
            parent: parent.map(|key| ObligationKey(key.as_bytes().to_vec())),
            first_seen_unix_seconds: 100,
            repaired: Vec::new(),
        }
    }

    fn ledger_of(entries: Vec<super::LedgerEntry>, lineages: &[(&str, u32, bool)]) -> DebtLedger {
        let mut map = std::collections::BTreeMap::new();
        for entry in entries {
            map.insert(entry.key.clone(), entry);
        }
        let lineages = lineages
            .iter()
            .map(|(key, attempts, exhausted)| {
                (
                    ObligationKey(key.as_bytes().to_vec()),
                    super::LineageBudget {
                        attempts: *attempts,
                        exhausted: *exhausted,
                    },
                )
            })
            .collect();
        DebtLedger::from_parts(
            map,
            std::collections::BTreeMap::new(),
            Vec::new(),
            Vec::new(),
            lineages,
            Vec::new(),
            Vec::new(),
        )
    }

    /// Lineages are flat by construction, and restored state must be too: a
    /// chain (or a cycle, which is a chain that closes) is refused rather than
    /// resolved by guessing which ancestor is the root.
    #[test]
    fn a_restored_chain_or_self_parent_fails_validation() {
        let chain = ledger_of(
            vec![
                lineage_entry("root", None, true),
                lineage_entry("middle", Some("root"), true),
                lineage_entry("leaf", Some("middle"), false),
            ],
            &[("middle", 0, false)],
        );
        assert!(chain.validate_lineages().is_err());

        let cycle = ledger_of(
            vec![
                lineage_entry("a", Some("b"), false),
                lineage_entry("b", Some("a"), false),
            ],
            &[("a", 0, false), ("b", 0, false)],
        );
        assert!(cycle.validate_lineages().is_err());

        let own = ledger_of(
            vec![lineage_entry("a", Some("a"), false)],
            &[("a", 0, false)],
        );
        assert!(own.validate_lineages().is_err());
    }

    /// Every other lineage invariant, each broken once. A parent naming an
    /// absent key is the one shape that looks odd and is legal: its root was
    /// compacted.
    #[test]
    fn restored_lineage_rows_must_match_the_open_entries() {
        let open_child = || vec![lineage_entry("leaf", Some("gone"), false)];

        assert!(
            ledger_of(open_child(), &[("gone", 0, false)])
                .validate_lineages()
                .is_ok(),
            "a folded root is a legal lineage id"
        );
        assert!(
            ledger_of(open_child(), &[]).validate_lineages().is_err(),
            "an open member needs its budget row"
        );
        assert!(
            ledger_of(open_child(), &[("gone", 0, false), ("orphan", 0, false)])
                .validate_lineages()
                .is_err(),
            "a row with no retained member is stranded"
        );
        assert!(
            ledger_of(open_child(), &[("gone", 3, false)])
                .validate_lineages()
                .is_ok(),
            "the count is owned by the lineage alone"
        );
        assert!(
            ledger_of(open_child(), &[("gone", 0, true)])
                .validate_lineages()
                .is_err(),
            "no member of an exhausted lineage may still be retrying"
        );
    }

    /// A repair result for a key that a covering proof discharged while the
    /// attempt was in flight charges NOTHING, whether or not the entry has
    /// been folded since. Only an open entry is charged: a key with no open
    /// entry is never planned again, so no provider can collect free attempts
    /// against it, and its surviving sibling is charged by its own results.
    ///
    /// Inverted from the pin-era test, which required this charge to reach
    /// the lineage through a folded parent link. The owner's ruling that
    /// moved the budget off discharged entries also made `record_attempt` skip
    /// non-open ones, and this is that rule observed at its sharpest.
    #[test]
    fn a_result_for_a_key_discharged_in_flight_charges_nothing() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("root"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let root = ObligationKey(b"root".to_vec());
        ledger
            .replace_obligation(
                &root,
                &[],
                &[replayable("a"), replayable("b")],
                ledger.binding_at(&root, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        let a = ObligationKey(b"a".to_vec());
        assert!(ledger.discharge_repaired(
            &a,
            ledger.binding_at(&a, crate::cursor::WalkGeneration::for_test(2)),
            DischargeEvidence::ProvedIrrelevant {
                detail: "covered".into(),
            },
        ));

        assert!(!ledger.record_attempt(&a, 1), "discharged, not yet folded");
        assert_eq!(ledger.compact_discharged(), 2, "root and `a` fold");
        assert!(!ledger.record_attempt(&a, 1), "folded");
        assert_eq!(
            ledger
                .lineage_budget(&ObligationKey(b"b".to_vec()))
                .expect("budget")
                .attempts,
            0
        );
        assert_eq!(
            ledger
                .entry(&ObligationKey(b"b".to_vec()))
                .expect("b")
                .policy,
            EntryPolicy::Automatic,
            "the sibling's lineage was not charged"
        );
    }

    /// A lineage's budget row lives exactly while the ledger retains a member
    /// of it. Discharging every member keeps the row - a retained member can
    /// be rediscovered - and compaction folding the last one drops it, so the
    /// table stays bounded by the entry map.
    #[test]
    fn a_lineage_budget_lives_while_a_member_is_retained() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("root"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let root = ObligationKey(b"root".to_vec());
        ledger
            .replace_obligation(
                &root,
                &[],
                &[replayable("a"), replayable("b")],
                ledger.binding_at(&root, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        ledger.record_attempt(&ObligationKey(b"a".to_vec()), 10);
        let irrelevant = || DischargeEvidence::ProvedIrrelevant {
            detail: "covered".into(),
        };
        assert!(ledger.discharge_repaired(
            &ObligationKey(b"a".to_vec()),
            ledger.binding_at(
                &ObligationKey(b"a".to_vec()),
                crate::cursor::WalkGeneration::for_test(2)
            ),
            irrelevant()
        ));
        assert!(
            ledger.lineages().contains_key(&root),
            "`b` is still open, so the budget stays"
        );

        assert!(ledger.discharge_repaired(
            &ObligationKey(b"b".to_vec()),
            ledger.binding_at(
                &ObligationKey(b"b".to_vec()),
                crate::cursor::WalkGeneration::for_test(2)
            ),
            irrelevant()
        ));
        assert!(
            ledger.lineages().contains_key(&root),
            "every member is discharged but retained, so the budget stays"
        );
        ledger.validate_lineages().expect("settled state is valid");

        assert_eq!(ledger.compact_discharged(), 3);
        assert!(ledger.lineages().is_empty());
        ledger.validate_lineages().expect("settled state is valid");
    }

    /// Rediscovery keeps history, budget included. A provider alternating a
    /// covering walk with a rediscovery of the same retained obligation must
    /// not get a fresh budget each time, or no budget is ever reachable.
    #[test]
    fn a_discharged_obligation_rediscovered_keeps_its_budget() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(30, 90), vec![object("a")]),
            crate::cursor::WalkGeneration::for_test(4),
            100,
        );
        let a = ObligationKey(b"a".to_vec());
        assert!(!ledger.record_attempt(&a, 3));
        assert!(!ledger.record_attempt(&a, 3));

        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 180)),
            crate::cursor::WalkGeneration::for_test(5),
            200,
        );
        assert!(!ledger.entry(&a).expect("retained").is_open());

        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(30, 90), vec![object("a")]),
            crate::cursor::WalkGeneration::for_test(6),
            300,
        );
        assert_eq!(
            ledger.lineage_budget(&a).expect("retained budget").attempts,
            2
        );
        assert_eq!(
            ledger.entry(&a).expect("reopened").policy,
            EntryPolicy::Automatic
        );
        assert!(
            ledger.record_attempt(&a, 3),
            "the third charge exhausts it, across the discharge"
        );
    }

    /// A rediscovered CHILD key is a FRESH gap: no parent, budget from zero. A
    /// re-raise must not inherit the lineage it was folded out of and charge
    /// an old root for a new gap.
    #[test]
    fn a_rediscovered_key_does_not_inherit_its_folded_lineage() {
        let mut ledger = DebtLedger::new();
        ingest_one(
            &mut ledger,
            replayable("root"),
            crate::cursor::WalkGeneration::for_test(1),
        );
        let root = ObligationKey(b"root".to_vec());
        ledger
            .replace_obligation(
                &root,
                &[],
                &[replayable("a"), replayable("b")],
                ledger.binding_at(&root, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        assert!(ledger.discharge_repaired(
            &ObligationKey(b"a".to_vec()),
            ledger.binding_at(
                &ObligationKey(b"a".to_vec()),
                crate::cursor::WalkGeneration::for_test(2)
            ),
            DischargeEvidence::ProvedIrrelevant {
                detail: "covered".into(),
            },
        ));
        assert_eq!(ledger.compact_discharged(), 2, "root and `a` fold");

        ingest_one(
            &mut ledger,
            replayable("a"),
            crate::cursor::WalkGeneration::for_test(9),
        );
        let raised = ObligationKey(b"a".to_vec());
        assert_eq!(
            ledger.lineage_root(&raised),
            raised,
            "a re-raise starts its own lineage"
        );
        assert!(!ledger.record_attempt(&raised, 3), "and its own budget");
        assert_eq!(
            ledger.lineages().get(&root).map(|row| row.attempts),
            Some(0),
            "the old lineage must not be charged for a fresh gap"
        );
        assert_eq!(
            ledger.lineages().get(&raised).map(|row| row.attempts),
            Some(1)
        );
    }

    /// Compaction is not something a caller has to remember. An ingest that
    /// carries the entry map over the threshold folds terminal history on its
    /// own, which is what actually bounds the ledger.
    #[test]
    fn a_large_ingest_compacts_without_being_asked() {
        let mut ledger = DebtLedger::new();
        let obligations: Vec<_> = (0..super::COMPACTION_THRESHOLD)
            .map(|index| object(&format!("obj-{index}")))
            .collect();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(30, 90), obligations),
            crate::cursor::WalkGeneration::for_test(4),
            100,
        );
        assert_eq!(ledger.entries().count(), super::COMPACTION_THRESHOLD);
        assert!(
            ledger.discharge_audit(&scope()).is_none(),
            "nothing is terminal yet, so nothing folds"
        );

        ledger.ingest(
            &InventoryCoverageReport::complete(time_domain(0, 180)),
            crate::cursor::WalkGeneration::for_test(5),
            200,
        );
        assert_eq!(
            ledger.entries().count(),
            0,
            "a covering walk discharges them and the same fold reclaims them"
        );
        assert_eq!(
            ledger.discharge_audit(&scope()).expect("audit").count,
            u64::try_from(super::COMPACTION_THRESHOLD).expect("threshold fits a u64")
        );
        assert!(ledger.completion_permitted(&scope()));
    }

    #[test]
    fn debt_inspection_redacts_support_text_without_mutating_evidence() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &InventoryCoverageReport::degraded(time_domain(0, 1), vec![object("owed")]),
            crate::cursor::WalkGeneration::for_test(1),
            0,
        );
        let entry = ledger.entries.values_mut().next().expect("entry");
        entry.observations[0].last_error.diagnostics.text = vec![
            DiagnosticText::user_safe("user visible"),
            DiagnosticText::support_only("private support detail"),
        ];
        entry.proof = ProofStatus::Discharged {
            evidence: DischargeEvidence::ProvedIrrelevant {
                detail: "private repair detail".into(),
            },
        };
        let inspected = ledger.clone().without_support_text();
        let text = &inspected.entries().next().expect("entry").observations()[0]
            .last_error
            .diagnostics
            .text;
        assert_eq!(text, &[DiagnosticText::user_safe("user visible")]);
        assert!(matches!(
            &inspected.entries().next().expect("entry").proof,
            ProofStatus::Discharged {
                evidence: DischargeEvidence::ProvedIrrelevant { detail },
            } if detail.is_empty()
        ));
        assert!(matches!(
            &ledger.entries().next().expect("entry").proof,
            ProofStatus::Discharged {
                evidence: DischargeEvidence::ProvedIrrelevant { detail },
            } if detail == "private repair detail"
        ));
        assert_eq!(
            ledger.entries().next().expect("entry").observations()[0]
                .last_error
                .diagnostics
                .text
                .len(),
            2
        );
    }

    /// Hitting the same wall every attach must not accumulate incidents or
    /// reset the operator's decision about it.
    #[test]
    fn re_recording_a_barrier_is_idempotent_and_keeps_policy() {
        let mut ledger = DebtLedger::new();
        let incident = || BarrierIncident {
            key: ObligationKey(b"page-7".to_vec()),
            domain: CoverageDomain::full(scope()),
            generation: crate::cursor::WalkGeneration::for_test(1),
            failure_label: "unidentifiable-value".into(),
            evidence: error().into(),
            policy: BarrierPolicy::Undecided,
            resume_from: None,
        };
        ledger.record_barrier(incident());
        ledger.waive(&ObligationKey(b"page-7".to_vec()), "operator".into(), 500);
        ledger.record_barrier(incident());

        assert_eq!(ledger.barriers().count(), 1);
        assert!(
            ledger.barrier_waived(&ObligationKey(b"page-7".to_vec())),
            "re-hitting the wall must not silently revoke the waiver"
        );
    }

    /// A re-hit wall refreshes the WHOLE observation, not just its generation.
    /// Keeping the old domain beside the new generation let a proof over the
    /// old ground clear a wall that had moved, and left the scope gate on the
    /// wrong scope.
    #[test]
    fn re_recording_a_barrier_refreshes_domain_and_label_with_generation() {
        let mut ledger = DebtLedger::new();
        let key = ObligationKey(b"page-7".to_vec());
        let calendar = CursorScope::Type(ObjectType::CalendarEvent);
        ledger.record_barrier(BarrierIncident {
            key: key.clone(),
            domain: CoverageDomain::full(scope()),
            generation: crate::cursor::WalkGeneration::for_test(1),
            failure_label: "unidentifiable-value".into(),
            evidence: error().into(),
            policy: BarrierPolicy::Undecided,
            resume_from: None,
        });
        ledger.block(&key);
        ledger.record_barrier(BarrierIncident {
            key: key.clone(),
            domain: CoverageDomain::full(calendar.clone()),
            generation: crate::cursor::WalkGeneration::for_test(2),
            failure_label: "truncated".into(),
            evidence: error().into(),
            policy: BarrierPolicy::Undecided,
            resume_from: None,
        });
        // A proof over the OLD ground, newer than both observations.
        ledger.ingest(
            &InventoryCoverageReport::complete(CoverageDomain::full(scope())),
            crate::cursor::WalkGeneration::for_test(3),
            100,
        );

        let barrier = ledger
            .barriers()
            .next()
            .expect("a proof over ground the wall left must not clear it");
        assert_eq!(barrier.domain.scope, calendar);
        assert_eq!(barrier.failure_label, "truncated");
        assert_eq!(barrier.policy, BarrierPolicy::OperatorBlocked);
        assert!(ledger.completion_permitted(&scope()));
        assert!(!ledger.completion_permitted(&calendar));
        assert!(ledger.scope_has_blocked_barrier(&calendar));
    }

    /// A ledger holding only a retained proof is not empty: the proof is
    /// durable state and feeds `latest_generation`.
    #[test]
    fn a_ledger_holding_only_a_proof_is_not_empty() {
        let mut ledger = DebtLedger::new();
        assert!(ledger.is_empty());
        ledger.ingest_report_evidence(
            &crate::cursor::coverage::StampedReport::unidentified(
                InventoryCoverageReport::complete(CoverageDomain::full(scope())),
                crate::cursor::WalkGeneration::for_test(7),
            ),
            100,
        );
        assert_eq!(ledger.entries().count(), 0);
        assert_eq!(ledger.barriers().count(), 0);
        assert!(ledger.compacted().is_empty());
        assert_eq!(ledger.proved().len(), 1);
        assert!(!ledger.is_empty());
    }

    /// The proof-retention rule as it was written before the sweep was
    /// indexed: every proof scans every target.
    fn retain_contributing_proofs_by_scan(ledger: &mut DebtLedger) {
        let entries = &ledger.entries;
        let barriers = &ledger.barriers;
        ledger.proved.retain(|(proof_generation, proof)| {
            entries.values().any(|entry| {
                entry.is_open()
                    && entry.observations().iter().any(|observation| {
                        *proof_generation >= observation.generation
                            && super::domains_may_join(proof, &observation.domain)
                    })
            }) || barriers.values().any(|barrier| {
                *proof_generation >= barrier.generation
                    && super::domains_may_join(proof, &barrier.domain)
            })
        });
    }

    #[test]
    fn indexed_proof_retention_matches_the_scan_on_a_mixed_workload() {
        use bifrost_types::{PageWindow, UidWindow};

        let generation = crate::cursor::WalkGeneration::for_test;
        let calendar = CursorScope::Type(ObjectType::CalendarEvent);
        use bifrost_types::ImapMessageView::{Accept, Rev2};
        let uid = |scope: CursorScope, view, validity: u32| CoverageDomain {
            scope,
            coordinate: CoverageCoordinate::UidRange(
                UidWindow::new(view, validity, 10, 20).expect("window"),
            ),
            snapshot: SnapshotIdentity::unstable(),
        };
        let legacy = |scope: CursorScope, uid_validity: u32| CoverageDomain {
            scope,
            coordinate: CoverageCoordinate::LegacyUidRange(
                bifrost_types::LegacyUidWindow::new(uid_validity, 10, 20).expect("window"),
            ),
            snapshot: SnapshotIdentity::unstable(),
        };
        let page = |scope: CursorScope, snapshot: Option<&[u8]>| CoverageDomain {
            scope,
            coordinate: CoverageCoordinate::PageRange(PageWindow::new(0, 5).expect("window")),
            snapshot: SnapshotIdentity(snapshot.map(<[u8]>::to_vec)),
        };
        let time = |scope: CursorScope| CoverageDomain {
            scope,
            coordinate: CoverageCoordinate::TimeRange(
                bifrost_types::TimeWindow::new(Some(0), Some(10)).expect("window"),
            ),
            snapshot: SnapshotIdentity::unstable(),
        };
        let domains = vec![
            CoverageDomain::full(scope()),
            CoverageDomain::full(calendar.clone()),
            time(scope()),
            time(calendar.clone()),
            uid(scope(), Accept, 1),
            uid(scope(), Accept, 2),
            uid(scope(), Rev2, 1),
            uid(calendar.clone(), Accept, 1),
            legacy(scope(), 1),
            legacy(scope(), 2),
            page(scope(), Some(b"snap-a")),
            page(scope(), Some(b"snap-b")),
            page(scope(), None),
            page(calendar.clone(), Some(b"snap-a")),
        ];

        let mut ledger = DebtLedger::new();
        for (index, domain) in domains.iter().enumerate() {
            let at = u64::try_from(index).expect("small") * 3 + 2;
            let open = format!("open-{index}");
            let closed = format!("closed-{index}");
            ledger.ingest_debt_only(
                &InventoryCoverageReport::degraded(
                    domain.clone(),
                    vec![object(&open), object(&closed)],
                ),
                generation(at),
                100,
            );
            // A discharged entry is not a target: its domain must not keep a
            // proof alive.
            assert!(ledger.discharge_repaired(
                &ObligationKey(closed.clone().into_bytes()),
                ledger.binding_at(&ObligationKey(closed.into_bytes()), generation(at)),
                DischargeEvidence::ProvedIrrelevant {
                    detail: String::new(),
                },
            ));
            if index % 3 == 0 {
                ledger.block(&ObligationKey(open.clone().into_bytes()));
            }
            if index % 2 == 0 {
                ledger.discharge_repaired(
                    &ObligationKey(open.clone().into_bytes()),
                    ledger.binding_at(&ObligationKey(open.into_bytes()), generation(at)),
                    DischargeEvidence::ProvedIrrelevant {
                        detail: String::new(),
                    },
                );
            }
            if index % 4 == 1 {
                ledger.record_barrier(BarrierIncident {
                    key: ObligationKey(format!("wall-{index}").into_bytes()),
                    domain: domain.clone(),
                    generation: generation(at + 1),
                    failure_label: "truncated".into(),
                    evidence: error().into(),
                    policy: BarrierPolicy::Undecided,
                    resume_from: None,
                });
            }
        }
        for proof_generation in [1, 4, 9, 16, 25, 40] {
            for domain in &domains {
                ledger
                    .proved
                    .push((generation(proof_generation), domain.clone()));
            }
        }

        let mut scanned = ledger.clone();
        retain_contributing_proofs_by_scan(&mut scanned);
        ledger.retain_contributing_proofs();

        assert_eq!(
            format!("{:?}", ledger.proved),
            format!("{:?}", scanned.proved)
        );
        let total = 6 * domains.len();
        assert!(
            !ledger.proved.is_empty() && ledger.proved.len() < total,
            "the workload must exercise both outcomes, kept {} of {total}",
            ledger.proved.len()
        );
    }

    /// The discharge test as it was written before it was indexed: every
    /// target scans every retained proof, then collects and sorts the
    /// joinable ones for the union.
    fn proof_union_covers_by_scan(
        proofs: &[(crate::cursor::WalkGeneration, CoverageDomain)],
        minimum_generation: crate::cursor::WalkGeneration,
        target: &CoverageDomain,
    ) -> bool {
        fn union<K: Ord + Copy>(intervals: impl Iterator<Item = (K, K)>, target: (K, K)) -> bool {
            let mut intervals: Vec<_> = intervals.collect();
            intervals.sort_unstable();
            super::sorted_union_covers(intervals.into_iter(), target)
        }
        /// One time endpoint, ordered so an unbounded lower end sorts before
        /// every finite value and an unbounded upper end after every one. An
        /// encoding of its own rather than a call to `time_key`, so a
        /// regression in the production normalization cannot pass both sides.
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
        enum End {
            Below,
            At(i64),
            Above,
        }
        fn time_key(from: Option<i64>, to: Option<i64>) -> (End, End) {
            (
                from.map_or(End::Below, End::At),
                to.map_or(End::Above, End::At),
            )
        }
        if proofs
            .iter()
            .any(|(generation, proof)| *generation >= minimum_generation && proof.covers(target))
        {
            return true;
        }
        let joinable = || {
            proofs.iter().filter(|(generation, proof)| {
                *generation >= minimum_generation && super::domains_may_join(proof, target)
            })
        };
        match &target.coordinate {
            CoverageCoordinate::TimeRange(window) => union(
                joinable().filter_map(|(_, proof)| match proof.coordinate {
                    CoverageCoordinate::TimeRange(w) => Some(time_key(w.from(), w.to())),
                    _ => None,
                }),
                time_key(window.from(), window.to()),
            ),
            CoverageCoordinate::UidRange(window) => union(
                joinable().filter_map(|(_, proof)| match proof.coordinate {
                    CoverageCoordinate::UidRange(w) => Some((w.from(), w.to())),
                    _ => None,
                }),
                (window.from(), window.to()),
            ),
            CoverageCoordinate::PageRange(window) => union(
                joinable().filter_map(|(_, proof)| match proof.coordinate {
                    CoverageCoordinate::PageRange(w) => {
                        Some((u64::from(w.from()), u64::from(w.to())))
                    }
                    _ => None,
                }),
                (u64::from(window.from()), u64::from(window.to())),
            ),
            _ => false,
        }
    }

    /// The indexed discharge test agrees with the full scan on every pairing
    /// the index splits on: scope, coordinate kind, UIDVALIDITY, named versus
    /// unnamed page snapshots, provider regions, a newer `Full` in ANOTHER
    /// scope beside an older one in the target's, empty intervals (which pass
    /// `covers` but not the frontier scan), finite `i64` extremes beside
    /// unbounded time ends, and generation cutoffs on both sides of every
    /// proof.
    #[test]
    fn indexed_discharge_matches_the_scan_on_a_mixed_workload() {
        use bifrost_types::{PageWindow, TimeWindow, UidWindow};

        let generation = crate::cursor::WalkGeneration::for_test;
        let calendar = CursorScope::Type(ObjectType::CalendarEvent);
        let unstable = SnapshotIdentity::unstable;
        let domain = |scope: CursorScope, coordinate, snapshot| CoverageDomain {
            scope,
            coordinate,
            snapshot,
        };
        let time = |scope: CursorScope, from, to| {
            domain(
                scope,
                CoverageCoordinate::TimeRange(TimeWindow::new(from, to).expect("window")),
                unstable(),
            )
        };
        use bifrost_types::ImapMessageView::{Accept, Legacy};
        let viewed = |scope: CursorScope, view, validity, from, to| {
            domain(
                scope,
                CoverageCoordinate::UidRange(
                    UidWindow::new(view, validity, from, to).expect("window"),
                ),
                unstable(),
            )
        };
        let uid =
            |scope: CursorScope, validity, from, to| viewed(scope, Accept, validity, from, to);
        let legacy = |scope: CursorScope, uid_validity, from, to| {
            domain(
                scope,
                CoverageCoordinate::LegacyUidRange(
                    bifrost_types::LegacyUidWindow::new(uid_validity, from, to).expect("window"),
                ),
                unstable(),
            )
        };
        let page = |scope: CursorScope, snapshot: Option<&[u8]>, from, to| {
            domain(
                scope,
                CoverageCoordinate::PageRange(PageWindow::new(from, to).expect("window")),
                SnapshotIdentity(snapshot.map(<[u8]>::to_vec)),
            )
        };
        let region = |scope: CursorScope, name: &[u8]| {
            domain(
                scope,
                CoverageCoordinate::ProviderRegion {
                    namespace: "ns".into(),
                    region: name.to_vec(),
                },
                unstable(),
            )
        };

        let proofs = vec![
            (generation(3), CoverageDomain::full(scope())),
            (generation(9), CoverageDomain::full(calendar.clone())),
            (generation(4), time(scope(), Some(0), Some(5))),
            (generation(6), time(scope(), Some(5), Some(10))),
            (generation(8), time(scope(), Some(7), Some(7))),
            (generation(5), time(scope(), Some(i64::MIN), Some(0))),
            (generation(7), time(scope(), Some(10), None)),
            (generation(6), time(scope(), Some(-5), Some(i64::MAX))),
            (generation(5), time(calendar.clone(), None, Some(3))),
            (generation(4), uid(scope(), 1, 10, 20)),
            (generation(6), uid(scope(), 1, 20, 30)),
            (generation(6), uid(scope(), 2, 20, 30)),
            (generation(8), uid(scope(), 1, 15, 15)),
            // Another view, and unknown view, over the same UIDVALIDITY and
            // bounds: neither may prove an Accept target.
            (generation(7), viewed(scope(), Legacy, 1, 0, 40)),
            (generation(7), legacy(scope(), 1, 0, 40)),
            (generation(4), page(scope(), Some(b"a"), 0, 5)),
            (generation(6), page(scope(), Some(b"a"), 5, 9)),
            (generation(6), page(scope(), Some(b"b"), 0, 9)),
            (generation(7), page(scope(), None, 0, 9)),
            (generation(8), page(scope(), Some(b"a"), 3, 3)),
            (generation(5), region(scope(), b"r1")),
            (generation(5), region(calendar.clone(), b"r2")),
        ];
        let targets = vec![
            CoverageDomain::full(scope()),
            CoverageDomain::full(calendar.clone()),
            time(scope(), Some(0), Some(10)),
            time(scope(), Some(2), Some(8)),
            time(scope(), Some(7), Some(7)),
            time(scope(), None, Some(0)),
            time(scope(), Some(i64::MIN), Some(0)),
            time(scope(), Some(12), None),
            time(scope(), Some(-3), Some(i64::MAX)),
            time(scope(), Some(-3), None),
            time(scope(), None, None),
            time(calendar.clone(), Some(0), Some(2)),
            uid(scope(), 1, 10, 30),
            uid(scope(), 1, 15, 15),
            uid(scope(), 2, 10, 30),
            uid(scope(), 3, 20, 30),
            viewed(scope(), Legacy, 1, 5, 35),
            legacy(scope(), 1, 5, 35),
            page(scope(), Some(b"a"), 0, 9),
            page(scope(), Some(b"a"), 3, 3),
            page(scope(), Some(b"b"), 1, 8),
            page(scope(), None, 0, 9),
            region(scope(), b"r1"),
            region(scope(), b"r2"),
            region(calendar.clone(), b"r2"),
        ];

        let index = super::ProofIndex::new(&proofs);
        let mut outcomes = [0_usize; 2];
        for target in &targets {
            for cutoff in 0..=10 {
                let expected = proof_union_covers_by_scan(&proofs, generation(cutoff), target);
                assert_eq!(
                    index.covers(generation(cutoff), target),
                    expected,
                    "target {target:?} at cutoff {cutoff}"
                );
                outcomes[usize::from(expected)] += 1;
            }
        }
        assert!(
            outcomes.iter().all(|count| *count > 0),
            "the workload must exercise both outcomes: {outcomes:?}"
        );
        // Pinned directly, not only against the scan, which shares the
        // epoch rule: past the full proof's generation, the Legacy-view and
        // unknown-view proofs over [0, 40) leave an Accept debt open, a
        // Legacy-view proof clears a Legacy-view debt, and an unknown-view
        // debt stays open.
        assert!(!index.covers(generation(5), &uid(scope(), 1, 10, 30)));
        assert!(index.covers(generation(5), &viewed(scope(), Legacy, 1, 5, 35)));
        assert!(!index.covers(generation(5), &legacy(scope(), 1, 5, 35)));
        assert!(index.covers(generation(3), &legacy(scope(), 1, 5, 35)));
    }

    #[test]
    fn proof_interval_index_skips_large_irrelevant_subtrees() {
        use std::{cell::Cell, cmp::Ordering};

        thread_local! {
            static COMPARISONS: Cell<usize> = const { Cell::new(0) };
        }

        #[derive(Clone, Copy, Eq, PartialEq)]
        struct Endpoint(u32);
        impl Ord for Endpoint {
            fn cmp(&self, other: &Self) -> Ordering {
                COMPARISONS.set(COMPARISONS.get() + 1);
                self.0.cmp(&other.0)
            }
        }
        impl PartialOrd for Endpoint {
            fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                Some(self.cmp(other))
            }
        }

        let generation = crate::cursor::WalkGeneration::for_test;
        let mut bucket = super::IntervalBucket::default();
        for from in 0..4096 {
            bucket
                .intervals
                .push((Endpoint(from * 2), Endpoint(from * 2 + 1), generation(1)));
        }
        bucket.build();

        COMPARISONS.set(0);
        assert!(bucket.covers(generation(1), (Endpoint(8188), Endpoint(8189))));
        assert!(!bucket.covers(generation(1), (Endpoint(8188), Endpoint(8190))));
        assert!(!bucket.covers(generation(2), (Endpoint(8188), Endpoint(8189))));
        assert!(
            COMPARISONS.get() < 200,
            "three queries made {} interval comparisons",
            COMPARISONS.get()
        );
    }

    /// A union of finite windows reaching the `i64` extremes is still finite:
    /// it covers neither an unbounded end nor a window unbounded on both, as
    /// the single-proof [`CoverageDomain::covers`] never does. Genuinely
    /// unbounded proofs joined at a finite seam do cover the whole line.
    #[test]
    fn a_union_reaching_the_i64_extremes_does_not_cover_an_unbounded_window() {
        use bifrost_types::TimeWindow;

        let generation = crate::cursor::WalkGeneration::for_test;
        let time = |from, to| CoverageDomain {
            scope: scope(),
            coordinate: CoverageCoordinate::TimeRange(TimeWindow::new(from, to).expect("window")),
            snapshot: SnapshotIdentity::unstable(),
        };
        let finite = vec![
            (generation(1), time(Some(i64::MIN), Some(0))),
            (generation(1), time(Some(0), Some(i64::MAX))),
        ];
        let index = super::ProofIndex::new(&finite);
        assert!(index.covers(generation(1), &time(Some(i64::MIN), Some(i64::MAX))));
        assert!(!index.covers(generation(1), &time(None, None)));
        assert!(!index.covers(generation(1), &time(None, Some(5))));
        assert!(!index.covers(generation(1), &time(Some(-5), None)));

        let unbounded = vec![
            (generation(1), time(None, Some(0))),
            (generation(1), time(Some(0), None)),
        ];
        let index = super::ProofIndex::new(&unbounded);
        assert!(index.covers(generation(1), &time(None, None)));
    }
}

//! What an enumeration PROVED, and about which part of which snapshot.
//!
//! The load-bearing rule for inventory is not that failures are visible, it is
//! that no accepted checkpoint may certify coverage it does not have:
//!
//! > Any accepted inventory progress checkpoint must certify that every
//! > provider result before that checkpoint was either materialized as an
//! > `InventoryEntry` or proved irrelevant to the inventory snapshot.
//!
//! A checkpoint advances a cursor past the objects behind it, and the changes
//! stream only reports SUBSEQUENT changes - so an object the walk skipped
//! without recording becomes permanently invisible to that account. Surfacing
//! the failure to a consumer does not fix that; the checkpoint has to carry the
//! unresolved obligations with it, atomically, or not advance.
//!
//! A report therefore has to say what it is a report ABOUT. "Complete" is not a
//! fact about a scope, it is a fact about a region of one enumeration snapshot,
//! and discharging debt on the strength of an unrelated region's success is how
//! a proof ledger starts lying in the other direction.

use crate::cursor::CursorScope;
use crate::error::AccountError;
use crate::ids::ObjectId;

/// A half-open time window. Missing bounds mean negative/positive infinity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeWindow {
    from: Option<i64>,
    to: Option<i64>,
}

impl TimeWindow {
    #[must_use]
    pub fn new(from: Option<i64>, to: Option<i64>) -> Option<Self> {
        if matches!((from, to), (Some(a), Some(b)) if a > b) {
            return None;
        }
        Some(Self { from, to })
    }
    #[must_use]
    pub const fn from(self) -> Option<i64> {
        self.from
    }
    #[must_use]
    pub const fn to(self) -> Option<i64> {
        self.to
    }
}

/// The RFC 6855 message view an IMAP session was in.
///
/// RFC 6855 Section 7 lets a server show a session without `UTF8=ACCEPT` a
/// different message set than one with it, under the same UIDVALIDITY, and asks
/// a client that changes view to discard its cache. A UID therefore names a
/// message only within one (view, UIDVALIDITY) epoch, so the view travels with
/// every UID coordinate ([`UidWindow`]) beside the UIDVALIDITY. IMAP4rev2
/// without `UTF8=ACCEPT` is its own view: nothing guarantees it sees what an
/// `UTF8=ACCEPT` session sees (RFC 9755 Section 8 names a BODYSTRUCTURE
/// difference).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ImapMessageView {
    /// Modified UTF-7 mailbox names, `UTF8=ACCEPT` not enabled.
    Legacy,
    /// IMAP4rev2 active without `UTF8=ACCEPT`.
    Rev2,
    /// `UTF8=ACCEPT` enabled.
    Accept,
}

impl ImapMessageView {
    /// The persisted code, in ids, cursors, generations, checkpoint keys and
    /// ledger rows. Never reuse a code.
    #[must_use]
    pub const fn code(self) -> u8 {
        match self {
            Self::Legacy => 1,
            Self::Rev2 => 2,
            Self::Accept => 3,
        }
    }

    /// Inverse of [`Self::code`]; `None` for a code no view has.
    #[must_use]
    pub const fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::Legacy),
            2 => Some(Self::Rev2),
            3 => Some(Self::Accept),
            _ => None,
        }
    }
}

/// A half-open UID window within one (message view, UIDVALIDITY) epoch.
/// u64 permits the exclusive end u32::MAX + 1.
///
/// The view is mandatory: a window is an executable request, and an IMAP
/// account refuses one of another view than its own exactly as it refuses
/// one of another UIDVALIDITY. Coverage written before views were recorded
/// decodes as [`CoverageCoordinate::LegacyUidRange`], never as a window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UidWindow {
    view: ImapMessageView,
    uid_validity: u32,
    from: u64,
    to: u64,
}

impl UidWindow {
    #[must_use]
    pub fn new(view: ImapMessageView, uid_validity: u32, from: u64, to: u64) -> Option<Self> {
        valid_uid_bounds(from, to).then_some(Self {
            view,
            uid_validity,
            from,
            to,
        })
    }
    #[must_use]
    pub const fn view(self) -> ImapMessageView {
        self.view
    }
    #[must_use]
    pub const fn uid_validity(self) -> u32 {
        self.uid_validity
    }
    /// Whether two windows number UIDs the same way: same view and same
    /// UIDVALIDITY. Bounds compare only within one epoch.
    #[must_use]
    pub fn same_epoch(self, other: Self) -> bool {
        self.view == other.view && self.uid_validity == other.uid_validity
    }
    #[must_use]
    pub const fn from(self) -> u64 {
        self.from
    }
    #[must_use]
    pub const fn to(self) -> u64 {
        self.to
    }
}

/// A half-open UID window of unknown message view, as UID coverage persisted
/// before the view was recorded reads back. Validated like [`UidWindow`], so a
/// coordinate the ledger writes always decodes again. Not an executable
/// request: no partition carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LegacyUidWindow {
    uid_validity: u32,
    from: u64,
    to: u64,
}

impl LegacyUidWindow {
    #[must_use]
    pub fn new(uid_validity: u32, from: u64, to: u64) -> Option<Self> {
        valid_uid_bounds(from, to).then_some(Self {
            uid_validity,
            from,
            to,
        })
    }
    #[must_use]
    pub const fn uid_validity(self) -> u32 {
        self.uid_validity
    }
    #[must_use]
    pub const fn from(self) -> u64 {
        self.from
    }
    #[must_use]
    pub const fn to(self) -> u64 {
        self.to
    }
}

/// Whether `[from, to)` is an ordered UID window that fits a u32 UID space.
#[must_use]
fn valid_uid_bounds(from: u64, to: u64) -> bool {
    from <= to && to <= u64::from(u32::MAX) + 1
}

/// A half-open positional page window. Empty windows are valid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageWindow {
    from: u32,
    to: u32,
}

impl PageWindow {
    #[must_use]
    pub fn new(from: u32, to: u32) -> Option<Self> {
        (from <= to).then_some(Self { from, to })
    }
    #[must_use]
    pub const fn from(self) -> u32 {
        self.from
    }
    #[must_use]
    pub const fn to(self) -> u32 {
        self.to
    }
}

/// Stable, account-defined identity for one obligation.
///
/// Deliberately separate from the repair or replay token. A token may rotate
/// while naming the same gap, and if identity rode the token an account could
/// evade any retry budget by minting a fresh token each pass. Equally
/// deliberately separate from the `AccountError`: classifications and messages
/// change between revisions, and identity must not.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ObligationKey(pub Vec<u8>);

/// Which provider state an enumeration observed.
///
/// Value equality is deliberately retained for persisted ledger round trips and
/// record deduplication. It does not establish a coverage proof: use
/// `same_snapshot_as`, which refuses two unnamed snapshots. Making PartialEq
/// non-reflexive would violate Eq and corrupt derived ledger equality.
///
/// `None` means the account cannot name a stable snapshot for this walk. That
/// is not a defect - most delta APIs cannot - but it makes positional
/// coordinates from this walk incomparable with any other walk's, because
/// "page 500" over a mutating query denotes different objects each time.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SnapshotIdentity(pub Option<Vec<u8>>);

impl SnapshotIdentity {
    /// No stable snapshot. Positional coordinates cannot cross walks.
    #[must_use]
    pub fn unstable() -> Self {
        Self(None)
    }

    #[must_use]
    pub fn is_stable(&self) -> bool {
        self.0.is_some()
    }

    /// Whether two observations describe the same provider state. Two unstable
    /// identities are never the same snapshot, even though they compare equal
    /// as values - which is exactly why this is not `==`.
    #[must_use]
    pub fn same_snapshot_as(&self, other: &Self) -> bool {
        match (&self.0, &other.0) {
            (Some(a), Some(b)) => a == b,
            _ => false,
        }
    }
}

/// The semantic extent a coverage report speaks for.
///
/// This is NOT the durable `Partition` key. That key names an execution unit
/// and indexes resume state; it says nothing about what range of the provider's
/// objects the unit covered, so it cannot decide whether a later walk's success
/// covers an earlier walk's debt. Repartitioning makes the difference concrete:
/// debt raised under a `30d..90d` window is covered by the union of `7d..60d`
/// and `60d..180d` and by neither alone, and an opaque key comparison sees
/// three unrelated strings.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum CoverageCoordinate {
    /// The whole scope.
    Full,
    /// Half-open Unix epoch-second window.
    TimeRange(crate::TimeWindow),
    /// Half-open UID window within one (message view, UIDVALIDITY) epoch.
    UidRange(crate::UidWindow),
    /// A half-open UID window recorded before the message view was part of a
    /// UID coordinate, so the view it was observed in is unknown.
    ///
    /// Read from persisted rows only; nothing produces it. It neither covers
    /// nor is covered by any UID coordinate, a viewed one or another legacy
    /// one: two views may show different message sets under one UIDVALIDITY
    /// (RFC 6855 Section 7), so a proof of unknown view could discharge debt
    /// raised in a view it never walked. Only a `Full` walk covers it.
    LegacyUidRange(crate::coverage::LegacyUidWindow),
    /// Half-open positional window, comparable only within one stable snapshot.
    PageRange(crate::PageWindow),
    /// A provider-defined region that is not positional. `namespace` scopes the
    /// opaque `region` bytes so two providers cannot collide.
    ProviderRegion { namespace: String, region: Vec<u8> },
}

/// What one coverage report speaks for: a region of a snapshot of a scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageDomain {
    pub scope: CursorScope,
    pub coordinate: CoverageCoordinate,
    pub snapshot: SnapshotIdentity,
}

impl CoverageDomain {
    /// The whole of `scope`, with no stable snapshot.
    #[must_use]
    pub fn full(scope: CursorScope) -> Self {
        Self {
            scope,
            coordinate: CoverageCoordinate::Full,
            snapshot: SnapshotIdentity::unstable(),
        }
    }

    /// The extent an [`crate::InventoryPartition`] request covers.
    ///
    #[must_use]
    pub fn for_partition(scope: CursorScope, partition: &crate::InventoryPartition) -> Self {
        let coordinate = match partition {
            crate::InventoryPartition::Full => CoverageCoordinate::Full,
            crate::InventoryPartition::Time(window) => CoverageCoordinate::TimeRange(*window),
            crate::InventoryPartition::Uid(window) => CoverageCoordinate::UidRange(*window),
            crate::InventoryPartition::Page(window) => CoverageCoordinate::PageRange(*window),
        };
        Self {
            scope,
            coordinate,
            snapshot: SnapshotIdentity::unstable(),
        }
    }

    #[must_use]
    pub fn with_snapshot(mut self, snapshot: SnapshotIdentity) -> Self {
        self.snapshot = snapshot;
        self
    }

    /// Whether proving `self` complete also proves `other` complete.
    ///
    /// Conservative by construction: an unrepresentable relation answers
    /// `false`, because the cost of a wrong `true` is discharging debt nothing
    /// re-enumerated - silent loss with a proof record attached - while the
    /// cost of a wrong `false` is a scope that stays degraded until a wider
    /// walk covers it.
    #[must_use]
    pub fn covers(&self, other: &Self) -> bool {
        if self.scope != other.scope {
            return false;
        }
        match (&self.coordinate, &other.coordinate) {
            // A full-scope walk covers anything in that scope, in any snapshot:
            // it re-enumerated the whole space, so whatever the older region
            // held was either seen again or is genuinely gone.
            (CoverageCoordinate::Full, _) => true,
            (_, CoverageCoordinate::Full) => false,
            (CoverageCoordinate::TimeRange(a), CoverageCoordinate::TimeRange(b)) => {
                lower_bound_covers(a.from(), b.from()) && upper_bound_covers(a.to(), b.to())
            }
            (CoverageCoordinate::UidRange(a), CoverageCoordinate::UidRange(b)) => {
                a.same_epoch(*b) && a.from() <= b.from() && a.to() >= b.to()
            }
            (CoverageCoordinate::PageRange(a), CoverageCoordinate::PageRange(b)) => {
                self.snapshot.same_snapshot_as(&other.snapshot)
                    && a.from() <= b.from()
                    && a.to() >= b.to()
            }
            (
                CoverageCoordinate::ProviderRegion {
                    namespace: self_namespace,
                    region: self_region,
                },
                CoverageCoordinate::ProviderRegion {
                    namespace: other_namespace,
                    region: other_region,
                },
            ) => self_namespace == other_namespace && self_region == other_region,
            // Mixed coordinate kinds have no defined relation.
            _ => false,
        }
    }
}

fn lower_bound_covers(covering: Option<i64>, covered: Option<i64>) -> bool {
    match (covering, covered) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(covering), Some(covered)) => covering <= covered,
    }
}

fn upper_bound_covers(covering: Option<i64>, covered: Option<i64>) -> bool {
    match (covering, covered) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(covering), Some(covered)) => covering >= covered,
    }
}

/// Whether a region can be re-read once the walk that found it has moved on.
///
/// Two variants, not three. A finite-horizon token - "this page link works for
/// another thirty minutes" - is not durable coverage: the engine cannot
/// guarantee repair before a deadline across crashes, offline periods, disabled
/// accounts or operator blocking, so at the moment the checkpoint is considered
/// it has exactly the same safe disposition as no token at all. Encoding the
/// deadline in the discriminant only invites a future scheduler to read "not
/// expired yet" as permission to advance.
///
/// Converting a perishable continuation into a durable artifact is the
/// ACCOUNT's job, done before it hands the obligation over. If it cannot, it
/// says [`RegionRecovery::CheckpointBarrier`] and the walk stops there.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum RegionRecovery {
    /// The token re-reads this region independently of the walk that produced
    /// it. Not a claim of immortality - credentials expire and providers
    /// disappear - but a claim that replay does not depend on the uncommitted
    /// walk session, the superseded cursor, or a provider continuation whose
    /// ordinary lifetime is shorter than retained engine state.
    DurableReplay { token: Vec<u8> },
    /// This region cannot be replayed once the cursor moves past it, so the
    /// cursor must not move past it. Taints the walk: no checkpoint whose
    /// certified prefix includes any part of this region may be accepted.
    ///
    /// `transient_replay` is diagnostics only. It exists so an operator can see
    /// "this was replayable for another few minutes" without any code path
    /// being able to mistake it for advancement authority - which is precisely
    /// why it is a field on the barrier rather than a variant beside it.
    CheckpointBarrier {
        transient_replay: Option<TransientReplayHint>,
    },
}

impl RegionRecovery {
    /// A barrier with nothing to say about transient replay.
    #[must_use]
    pub fn barrier() -> Self {
        Self::CheckpointBarrier {
            transient_replay: None,
        }
    }

    #[must_use]
    pub fn is_barrier(&self) -> bool {
        matches!(self, Self::CheckpointBarrier { .. })
    }
}

/// Non-authoritative note that a region was briefly replayable. Never consulted
/// by any advancement decision.
#[derive(Debug, Clone)]
pub struct TransientReplayHint {
    pub token: Vec<u8>,
    pub note: String,
}

/// One thing an enumeration pass could not account for.
///
/// Split by what is KNOWN, because that decides what repair is possible.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum InventoryObligation {
    /// A discovered object with a stable identity that could not be
    /// represented. Repairable by id: a later read either produces the entry
    /// or proves the object absent.
    Object {
        key: ObligationKey,
        id: ObjectId,
        error: AccountError,
        /// Account-owned opaque repair token. The engine persists and returns
        /// it without interpreting it - only the protocol crate knows what a
        /// provider-native re-read of this object requires. Empty is legal and
        /// means the id alone suffices.
        repair: Vec<u8>,
    },
    /// A provider result that could not even be assigned an identity, or a page
    /// whose completeness could not be established.
    ///
    /// Deliberately NOT an `Object` with a synthetic id. An absent id may mean
    /// one malformed object, a schema mismatch affecting many, a truncated
    /// page, or a response that cannot be correlated with pagination at all -
    /// so calling it a single-object loss overstates what is known, and there
    /// is nothing to name, retry, or reconcile against. The obligation is
    /// therefore scoped to a replayable REGION instead.
    Region {
        key: ObligationKey,
        /// Account-defined label naming the failure CLASS, for deduplicated
        /// operator reporting. Not an identity: several distinct regions may
        /// share one label, which is why waiver targets `key`.
        failure_label: String,
        error: AccountError,
        recovery: RegionRecovery,
    },
}

impl InventoryObligation {
    #[must_use]
    pub fn key(&self) -> &ObligationKey {
        match self {
            Self::Object { key, .. } | Self::Region { key, .. } => key,
        }
    }

    /// Whether this obligation forbids the cursor advancing past it.
    #[must_use]
    pub fn is_barrier(&self) -> bool {
        match self {
            Self::Object { .. } => false,
            Self::Region { recovery, .. } => recovery.is_barrier(),
        }
    }

    #[must_use]
    pub fn error(&self) -> &AccountError {
        match self {
            Self::Object { error, .. } | Self::Region { error, .. } => error,
        }
    }
}

/// What an enumeration pass proved about the region it walked.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum CoverageOutcome {
    /// Every result in this domain was materialized or definitively
    /// discharged.
    Complete,
    /// The walk left obligations open.
    Degraded {
        obligations: NonEmptyInventoryObligations,
    },
}

/// A non-empty obligation ledger. Its private storage prevents callers from
/// constructing a degraded coverage claim with nothing to repair.
#[derive(Debug, Clone)]
pub struct NonEmptyInventoryObligations(Vec<InventoryObligation>);

impl NonEmptyInventoryObligations {
    #[must_use]
    pub fn new(first: InventoryObligation, rest: Vec<InventoryObligation>) -> Self {
        let mut obligations = Vec::with_capacity(rest.len() + 1);
        obligations.push(first);
        obligations.extend(rest);
        Self(obligations)
    }

    #[must_use]
    pub fn as_slice(&self) -> &[InventoryObligation] {
        &self.0
    }
}

/// An account's report about one enumeration, and the extent it speaks for.
///
/// Renamed from the older `InventoryCoverage` to keep it distinct from the
/// engine's durable debt ledger. This is a per-walk observation crossing the
/// Account boundary; the ledger is accumulated lifecycle state the engine owns.
/// Calling both "coverage" hid the seam, and the seam is where the interesting
/// mistakes live.
#[derive(Debug, Clone)]
pub struct InventoryCoverageReport {
    pub domain: CoverageDomain,
    pub outcome: CoverageOutcome,
}

impl InventoryCoverageReport {
    /// A clean walk over the stated domain.
    #[must_use]
    pub fn complete(domain: CoverageDomain) -> Self {
        Self {
            domain,
            outcome: CoverageOutcome::Complete,
        }
    }

    #[must_use]
    pub fn degraded(domain: CoverageDomain, obligations: Vec<InventoryObligation>) -> Self {
        Self::from_obligations(domain, &obligations)
    }

    /// Build from a running obligation list: `Complete` exactly when it is
    /// empty. The common shape in every protocol crate's walk loop.
    #[must_use]
    pub fn from_obligations(domain: CoverageDomain, obligations: &[InventoryObligation]) -> Self {
        match obligations.split_first() {
            None => Self {
                domain,
                outcome: CoverageOutcome::Complete,
            },
            Some((first, rest)) => Self {
                domain,
                outcome: CoverageOutcome::Degraded {
                    obligations: NonEmptyInventoryObligations::new(first.clone(), rest.to_vec()),
                },
            },
        }
    }

    #[must_use]
    pub fn is_complete(&self) -> bool {
        matches!(self.outcome, CoverageOutcome::Complete)
    }

    #[must_use]
    pub fn obligations(&self) -> &[InventoryObligation] {
        match &self.outcome {
            CoverageOutcome::Complete => &[],
            CoverageOutcome::Degraded { obligations } => obligations.as_slice(),
        }
    }

    /// Whether any obligation in this report forbids advancing the cursor.
    #[must_use]
    pub fn has_barrier(&self) -> bool {
        self.obligations()
            .iter()
            .any(InventoryObligation::is_barrier)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CoverageCoordinate, CoverageDomain, InventoryCoverageReport, InventoryObligation,
        ObligationKey, RegionRecovery, SnapshotIdentity,
    };
    use crate::ObjectType;
    use crate::cursor::CursorScope;
    use crate::error::{
        AccountError, AccountErrorBuilder, DiagnosticText, PrimaryCause, RequestCause,
    };

    fn scope() -> CursorScope {
        CursorScope::Type(ObjectType::Email)
    }

    fn error() -> AccountError {
        AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::Malformed {
            detail: DiagnosticText::support_only("unrepresentable inventory result"),
        }))
        .try_build()
        .expect("valid account error classification")
    }

    fn page_domain(from: u32, to: u32, snapshot: SnapshotIdentity) -> CoverageDomain {
        CoverageDomain {
            scope: scope(),
            coordinate: CoverageCoordinate::PageRange(
                crate::PageWindow::new(from, to).expect("ordered window"),
            ),
            snapshot,
        }
    }

    #[test]
    fn a_full_walk_covers_any_region_of_its_scope() {
        let full = CoverageDomain::full(scope());
        assert!(full.covers(&page_domain(0, 100, SnapshotIdentity::unstable())));
        assert!(!page_domain(0, 100, SnapshotIdentity::unstable()).covers(&full));
    }

    /// The repartitioning case: neither new window covers the old one alone,
    /// and nothing may pretend otherwise. Union coverage is the engine's job,
    /// but each individual comparison has to answer honestly first.
    #[test]
    fn a_narrower_time_window_does_not_cover_a_wider_one() {
        let wide = CoverageDomain {
            scope: scope(),
            coordinate: CoverageCoordinate::TimeRange(
                crate::TimeWindow::new(Some(30), Some(90)).expect("ordered window"),
            ),
            snapshot: SnapshotIdentity::unstable(),
        };
        let narrow = CoverageDomain {
            scope: scope(),
            coordinate: CoverageCoordinate::TimeRange(
                crate::TimeWindow::new(Some(7), Some(60)).expect("ordered window"),
            ),
            snapshot: SnapshotIdentity::unstable(),
        };
        assert!(!narrow.covers(&wide));

        let wider = CoverageDomain {
            scope: scope(),
            coordinate: CoverageCoordinate::TimeRange(
                crate::TimeWindow::new(Some(0), None).expect("ordered window"),
            ),
            snapshot: SnapshotIdentity::unstable(),
        };
        assert!(wider.covers(&wide));
    }

    /// Page indices over a mutable query name different objects each walk, so
    /// repeating the coordinate proves nothing across snapshots. Getting this
    /// wrong discharges debt nothing re-read.
    #[test]
    fn page_ranges_are_incomparable_across_snapshots() {
        let first = page_domain(0, 500, SnapshotIdentity(Some(b"snap-1".to_vec())));
        let second = page_domain(0, 500, SnapshotIdentity(Some(b"snap-2".to_vec())));
        assert!(!second.covers(&first));

        let same = page_domain(0, 500, SnapshotIdentity(Some(b"snap-1".to_vec())));
        assert!(same.covers(&first));
    }

    /// Two walks that cannot name their snapshot are not the same snapshot,
    /// even though `SnapshotIdentity(None) == SnapshotIdentity(None)`.
    #[test]
    fn an_unstable_snapshot_never_matches_itself() {
        let first = page_domain(0, 500, SnapshotIdentity::unstable());
        let second = page_domain(0, 500, SnapshotIdentity::unstable());
        assert!(!second.covers(&first));
    }

    fn uid_domain(coordinate: CoverageCoordinate) -> CoverageDomain {
        CoverageDomain {
            scope: scope(),
            coordinate,
            snapshot: SnapshotIdentity::unstable(),
        }
    }

    fn uid(view: crate::ImapMessageView, validity: u32, from: u64, to: u64) -> CoverageDomain {
        uid_domain(CoverageCoordinate::UidRange(
            crate::UidWindow::new(view, validity, from, to).expect("ordered window"),
        ))
    }

    #[test]
    fn a_uid_range_does_not_cross_a_uidvalidity_change() {
        let old = uid(crate::ImapMessageView::Legacy, 1, 1, 100);
        let renumbered = uid(crate::ImapMessageView::Legacy, 2, 1, 1000);
        assert!(!renumbered.covers(&old));
        assert!(uid(crate::ImapMessageView::Legacy, 1, 1, 1000).covers(&old));
    }

    /// RFC 6855 Section 7: a view may hide messages another view shows under
    /// the same UIDVALIDITY, so a walk in one view proves nothing about a UID
    /// range observed in another.
    #[test]
    fn a_uid_range_does_not_cross_a_message_view_change() {
        use crate::ImapMessageView::{Accept, Legacy, Rev2};
        let accept = uid(Accept, 1, 1, 101);
        assert!(!uid(Legacy, 1, 1, 101).covers(&accept));
        assert!(!uid(Rev2, 1, 1, 101).covers(&accept));
        assert!(uid(Accept, 1, 1, 101).covers(&accept));
    }

    /// Coverage of unknown view joins nothing but a full walk.
    #[test]
    fn a_legacy_uid_range_is_covered_only_by_a_full_walk() {
        let legacy = || {
            uid_domain(CoverageCoordinate::LegacyUidRange(
                crate::LegacyUidWindow::new(1, 1, 101).unwrap(),
            ))
        };
        assert!(crate::LegacyUidWindow::new(1, 400, 100).is_none());
        assert!(!uid(crate::ImapMessageView::Legacy, 1, 1, 101).covers(&legacy()));
        assert!(!legacy().covers(&legacy()));
        assert!(!legacy().covers(&uid(crate::ImapMessageView::Legacy, 1, 1, 101)));
        assert!(CoverageDomain::full(scope()).covers(&legacy()));
    }

    #[test]
    fn a_report_with_a_barrier_region_is_flagged() {
        let report = InventoryCoverageReport::degraded(
            CoverageDomain::full(scope()),
            vec![InventoryObligation::Region {
                key: ObligationKey(b"region-1".to_vec()),
                failure_label: "unidentifiable-value".into(),
                error: error(),
                recovery: RegionRecovery::barrier(),
            }],
        );
        assert!(report.has_barrier());

        let replayable = InventoryCoverageReport::degraded(
            CoverageDomain::full(scope()),
            vec![InventoryObligation::Region {
                key: ObligationKey(b"region-1".to_vec()),
                failure_label: "unidentifiable-value".into(),
                error: error(),
                recovery: RegionRecovery::DurableReplay {
                    token: b"tok".to_vec(),
                },
            }],
        );
        assert!(!replayable.has_barrier());
    }

    /// `from_obligations` splits the head off the caller's list and
    /// `NonEmptyInventoryObligations::new` puts it back in front. Both halves
    /// of that round trip have to agree, and a single-element list cannot tell
    /// an order-preserving reassembly from an order-reversing one - so this
    /// pins the order with a list long enough to distinguish them.
    #[test]
    fn a_degraded_report_preserves_the_caller_obligation_order() {
        let keys: [&[u8]; 3] = [b"region-1", b"region-2", b"region-3"];
        let report = InventoryCoverageReport::degraded(
            CoverageDomain::full(scope()),
            keys.iter()
                .map(|key| InventoryObligation::Region {
                    key: ObligationKey((*key).to_vec()),
                    failure_label: "unidentifiable-value".into(),
                    error: error(),
                    recovery: RegionRecovery::barrier(),
                })
                .collect(),
        );

        let super::CoverageOutcome::Degraded { obligations } = &report.outcome else {
            panic!("expected a degraded report");
        };
        let observed: Vec<&[u8]> = obligations
            .as_slice()
            .iter()
            .map(|obligation| match obligation {
                InventoryObligation::Region { key, .. } => key.0.as_slice(),
                other => panic!("expected a Region obligation, got {other:?}"),
            })
            .collect();
        assert_eq!(observed, keys);
    }

    #[test]
    fn an_empty_obligation_list_reports_complete() {
        let report = InventoryCoverageReport::from_obligations(CoverageDomain::full(scope()), &[]);
        assert!(report.is_complete());
        // `degraded` is the sibling that used to build the unresolvable
        // "degraded with nothing to repair" state directly. It now funnels
        // through the same rule, so both doors give the same answer.
        let sibling = InventoryCoverageReport::degraded(CoverageDomain::full(scope()), vec![]);
        assert!(sibling.is_complete());
        assert!(sibling.obligations().is_empty());
    }
}

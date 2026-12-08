//! The ordered report sequence a `CoverageClaim` carries, stored so that
//! receipts share the evidence they have in common.
//!
//! Backfill supersession folds each superseded page's live claim into the
//! survivor, and every page's receipt freezes the claim it was published with.
//! Stored flat, page k's receipt held its own copy of every report folded into
//! it, so a partition whose pages each carry debt retained a quadratic number
//! of reports while the consumer read without acknowledging (every superseded
//! page's receipt stays retained for the departure sweep). Here the survivor's
//! list is a new segment whose parent IS the folded live list, so a receipt
//! costs only the reports its own publication added and retained evidence is
//! linear in the partition's pages.
//!
//! Only memory is shared. Each saved token still encodes its whole cumulative
//! claim, because any saved page may be acknowledged alone after a restart:
//! that standalone restart contract is what makes the serialized size
//! cumulative, and bounding it would need a durable evidence owner or a new
//! acknowledgement contract (see `reference/sync/backfill.md`).

use std::sync::Arc;

use super::StampedReport;

/// Whether `later`, directly after `earlier`, is the same proof again: two
/// `Complete` reports over the same `CoverageDomain` (snapshot included) at
/// the same walk generation. Ingesting it twice in a row changes no debt,
/// barrier, policy, lineage or discharge, so the sequence never stores it.
/// A `Complete` report carries no obligations, so dropping the later copy
/// drops no sighting identity.
fn repeats(later: &StampedReport, earlier: &StampedReport) -> bool {
    later.is_complete()
        && earlier.is_complete()
        && later.domain == earlier.domain
        && later.generation == earlier.generation
}

struct Segment {
    parent: Option<Arc<Segment>>,
    /// Never empty.
    items: Vec<StampedReport>,
    /// Reports in this segment and every ancestor.
    len: usize,
    /// `Complete` reports in this segment and every ancestor. Zero means the
    /// whole chain is debt, which is what lets `debt_only` share it.
    proofs: usize,
}

impl Drop for Segment {
    // A partition's chain can be as deep as its page count. The default drop
    // recurses once per segment; unlink the uniquely owned parents in a loop
    // instead. `Arc::into_inner` (not `try_unwrap`) guarantees that of two
    // owners dropping concurrently, exactly one continues the loop.
    fn drop(&mut self) {
        let mut next = self.parent.take();
        while let Some(parent) = next {
            next = Arc::into_inner(parent).and_then(|mut segment| segment.parent.take());
        }
    }
}

/// An immutable-prefix sequence of stamped reports. Cloning is O(1) and
/// shares every segment; appending adds one segment.
///
/// Invariant: no two adjacent reports `repeats` each other. Every
/// construction applies the collapse `CoverageClaim::absorb` documents, so
/// the sequence is exactly what the flat `dedup_by` fold produced.
#[derive(Clone, Default)]
pub(crate) struct ReportList {
    tip: Option<Arc<Segment>>,
}

impl ReportList {
    #[cfg(test)]
    #[must_use]
    pub(crate) fn len(&self) -> usize {
        self.tip.as_ref().map_or(0, |tip| tip.len)
    }

    #[must_use]
    pub(crate) fn is_empty(&self) -> bool {
        self.tip.is_none()
    }

    /// Whether `prefix`'s storage IS a prefix of this list's: the two share
    /// memory rather than holding equal copies.
    #[cfg(test)]
    pub(crate) fn shares_storage_with(&self, prefix: &Self) -> bool {
        let Some(target) = prefix.tip.as_ref() else {
            return true;
        };
        let mut next = self.tip.as_ref();
        while let Some(segment) = next {
            if Arc::ptr_eq(segment, target) {
                return true;
            }
            next = segment.parent.as_ref();
        }
        false
    }

    /// Whether any report is a `Complete` proof.
    #[must_use]
    pub(crate) fn proves(&self) -> bool {
        self.tip.as_ref().is_some_and(|tip| tip.proofs > 0)
    }

    fn last(&self) -> Option<&StampedReport> {
        self.tip.as_ref().and_then(|tip| tip.items.last())
    }

    /// Segments oldest first.
    fn segments(&self) -> Vec<&Segment> {
        let mut out = Vec::new();
        let mut next = self.tip.as_deref();
        while let Some(segment) = next {
            out.push(segment);
            next = segment.parent.as_deref();
        }
        out.reverse();
        out
    }

    /// Oldest first, the order the writer ingests.
    pub(crate) fn iter(&self) -> impl Iterator<Item = &StampedReport> {
        self.segments()
            .into_iter()
            .flat_map(|segment| segment.items.iter())
    }

    /// Append `suffix` after everything here, collapsing at the seam and
    /// within the suffix. The existing segments are shared, never copied.
    pub(crate) fn extend(&mut self, suffix: impl IntoIterator<Item = StampedReport>) {
        let mut items: Vec<StampedReport> = Vec::new();
        for report in suffix {
            let previous = items.last().or_else(|| self.last());
            if previous.is_some_and(|previous| repeats(&report, previous)) {
                continue;
            }
            items.push(report);
        }
        if items.is_empty() {
            return;
        }
        let (len, proofs) = self
            .tip
            .as_ref()
            .map_or((0, 0), |tip| (tip.len, tip.proofs));
        let added = items.iter().filter(|report| report.is_complete()).count();
        self.tip = Some(Arc::new(Segment {
            parent: self.tip.take(),
            len: len + items.len(),
            proofs: proofs + added,
            items,
        }));
    }

    /// The same sequence without its `Complete` reports.
    ///
    /// Shares the deepest proof-free ancestor chain and copies only what
    /// follows it, so a list that is already all debt comes back shared.
    /// Copying it flat instead made each departure-sweep demotion of a
    /// partition's survivor freeze a fresh full copy into the next page's
    /// receipt, which is quadratic again over staggered departures.
    #[must_use]
    pub(crate) fn debt_only(&self) -> Self {
        let segments = self.segments();
        let shared = segments
            .iter()
            .rposition(|segment| segment.proofs == 0)
            .map_or(0, |index| index + 1);
        let mut out = Self {
            tip: shared.checked_sub(1).map(|index| {
                // The segment at `index` is proof-free with all its ancestors.
                let mut node = self.tip.clone().expect("non-empty chain");
                for _ in index + 1..segments.len() {
                    node = node.parent.clone().expect("ancestor exists");
                }
                node
            }),
        };
        // Removing every proof cannot make two proofs adjacent.
        out.extend(
            segments[shared..]
                .iter()
                .flat_map(|segment| segment.items.iter())
                .filter(|report| !report.is_complete())
                .cloned(),
        );
        out
    }

    /// Split by `keep`, preserving order on both sides.
    pub(crate) fn partition(self, mut keep: impl FnMut(&StampedReport) -> bool) -> (Self, Self) {
        let mut yes = Vec::new();
        let mut no = Vec::new();
        for report in self.iter() {
            if keep(report) {
                yes.push(report.clone());
            } else {
                no.push(report.clone());
            }
        }
        (yes.into(), no.into())
    }
}

impl From<Vec<StampedReport>> for ReportList {
    fn from(reports: Vec<StampedReport>) -> Self {
        let mut list = Self::default();
        list.extend(reports);
        list
    }
}

impl FromIterator<StampedReport> for ReportList {
    fn from_iter<I: IntoIterator<Item = StampedReport>>(iter: I) -> Self {
        let mut list = Self::default();
        list.extend(iter);
        list
    }
}

impl std::ops::Index<usize> for ReportList {
    type Output = StampedReport;

    fn index(&self, index: usize) -> &StampedReport {
        self.iter().nth(index).expect("report index in bounds")
    }
}

impl<'a> IntoIterator for &'a ReportList {
    type Item = &'a StampedReport;
    type IntoIter = Box<dyn Iterator<Item = &'a StampedReport> + 'a>;

    fn into_iter(self) -> Self::IntoIter {
        Box::new(self.iter())
    }
}

impl IntoIterator for ReportList {
    type Item = StampedReport;
    type IntoIter = std::vec::IntoIter<StampedReport>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter().cloned().collect::<Vec<_>>().into_iter()
    }
}

impl std::fmt::Debug for ReportList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.iter()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::ReportList;
    use crate::cursor::coverage::StampedReport;
    use bifrost_types::{CoverageDomain, InventoryCoverageReport};

    fn stamped(report: InventoryCoverageReport) -> StampedReport {
        StampedReport::unidentified(report, crate::cursor::WalkGeneration::for_test(1))
    }

    fn debt(key: &str) -> StampedReport {
        stamped(super::super::tests::degraded(key))
    }

    fn proof() -> StampedReport {
        stamped(InventoryCoverageReport::complete(CoverageDomain::full(
            super::super::tests::scope(),
        )))
    }

    #[test]
    fn a_proof_free_chain_is_shared_by_its_debt_projection() {
        let mut list = ReportList::from(vec![debt("a")]);
        list.extend([debt("b")]);
        let projected = list.debt_only();
        assert!(std::sync::Arc::ptr_eq(
            projected.tip.as_ref().unwrap(),
            list.tip.as_ref().unwrap()
        ));
        let mut mixed = list.clone();
        mixed.extend([proof(), debt("c")]);
        let projected = mixed.debt_only();
        assert_eq!(projected.len(), 3);
        assert!(!projected.proves());
        assert!(std::sync::Arc::ptr_eq(
            projected.tip.as_ref().unwrap().parent.as_ref().unwrap(),
            list.tip.as_ref().unwrap()
        ));
    }

    #[test]
    fn a_deep_chain_drops_without_recursion() {
        let mut list = ReportList::default();
        for _ in 0..200_000 {
            list.extend([debt("k")]);
        }
        assert_eq!(list.len(), 200_000);
        drop(list);
    }

    #[test]
    fn the_seam_collapses_a_repeated_proof() {
        let mut list = ReportList::from(vec![proof(), proof()]);
        assert_eq!(list.len(), 1);
        list.extend([proof()]);
        assert_eq!(list.len(), 1);
        list.extend([debt("a"), proof()]);
        assert_eq!(list.len(), 3);
    }
}

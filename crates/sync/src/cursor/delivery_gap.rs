//! Live delivery gaps: live change data that no committing consumer can ever
//! take, while the scope's installed cursor and a later acknowledgement step
//! past it.
//!
//! Two doors lead there. A numbered receiver departs holding live data it never
//! committed, and every receiver still live subscribed after that data was sent
//! (it starts with an empty queue, so it never sees it); a successor's
//! acknowledgement of a later position then certifies a prefix that misses the
//! data. Or a live batch carrying changes is sent while no numbered receiver is
//! live at all. Either way a deletion (or any change) the user expects to see is
//! silently skipped.
//!
//! Neither restarting the scope (a provider whose fresh establishment is `Ready`
//! samples a head past the lost data) nor replaying from the last durable row
//! (a snapshot-diff cursor cannot replay a deletion) recovers it. The recovery is
//! the rebaseline sweep: the gap becomes a scope rebaseline demand (reason
//! `DeliveryGap`), whose sweep re-enumerates the scope and has the consumer
//! delete every edge the enumeration does not hold. This module only DETECTS
//! gaps; the writer makes them durable (`engine/writer/rebaseline.rs`).
//!
//! # Exposure
//!
//! Per scope, the live data sent and not yet certified by an acknowledgement,
//! as a deque of entries in send order. Each entry is the delivery gate's
//! receiver count when it was sent (`issued`: only receivers numbered below it
//! can hold it) and its certifier: the number of the first change publication of
//! the scope sent at or after it (a checkpoint-free page is certified by the
//! checkpoint that follows it), unset until one is sent. Recorded inside the
//! delivery lock, so departures and subscriptions are ordered against it.
//!
//! An acknowledgement of a change publication of the scope numbered `n`,
//! judged when the consumer SUBMITS it, certifies every entry whose certifier
//! is at or below `n`: an acknowledgement certifies that the shared consumer
//! store holds the scope's complete prefix through it, pages without a
//! checkpoint included (`reference/sync/stream.md`, numbered receivers). That is a
//! contract dependency, stated rather than checked: a consumer that
//! acknowledges a later position while the receiver holding the earlier data
//! has not committed it yet erases the evidence before the departure can see
//! it, and the engine cannot tell that history from one where the data was
//! committed. A complete rebaseline End sets every unset certifier to its own
//! number when it is minted: the scope lease keeps live sends out of the
//! attempt, so all of them predate its enumeration.
//!
//! Exposure is kept across scope and account fences on purpose. A fence
//! revokes a producer's authority; it does not relieve the obligation to the
//! consumer (a failed reset leaves the old row, a quarantine or a cutover
//! omission of an `Unknown` scope proves no absence), so old exposure is still
//! judged by departures and certified only by acknowledgements, whose numbers
//! are monotonic across fences within one ledger.
//!
//! # Gaps
//!
//! When a departure leaves the front entries beyond every live receiver, or a
//! send carrying changes reaches no numbered receiver, the scope gets a gap
//! record with a fresh revision. The writer reads `(scope, revision)` pairs,
//! makes the demand durable, and then removes only the revision it wrote, so a
//! gap raised while the write was in flight survives it.
//!
//! # Absence proofs
//!
//! Every exposure entry carries a sequence number, increasing across the
//! ledger, and a pending gap remembers the newest sequence it covers. A
//! targeted topology cut that proves a scope absent stamps it with the next
//! sequence inside the delivery critical section that enqueues its marker, so
//! everything below the stamp was sent before the marker. Once an
//! acknowledgement of that marker lands, the consumer has committed the
//! scope's removal, and the data below the stamp has nothing left to land in:
//! its exposure and any gap covering only it are retired. Data sent at or
//! after the stamp (none is admitted while the scope stays fenced) and gaps
//! raised over it survive.

use std::collections::{HashMap, VecDeque};

use bifrost_types::CursorScope;

use crate::delivery::ReceiverSequence;

/// Entries kept per scope before the oldest are folded together.
const MAX_EXPOSURE_ENTRIES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Exposure {
    issued: ReceiverSequence,
    certifier: Option<u64>,
    /// The newest send folded into this entry (`DeliveryGaps::next_seq`).
    seq: u64,
}

/// One pending gap: its revision, and the newest send sequence it covers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Gap {
    revision: u64,
    covers: u64,
}

#[derive(Debug, Default)]
pub(super) struct DeliveryGaps {
    exposure: HashMap<CursorScope, VecDeque<Exposure>>,
    pub(super) armed: std::collections::HashSet<CursorScope>,
    gaps: HashMap<CursorScope, Gap>,
    next_revision: u64,
    /// The sequence the next live data send takes. An absence stamp reads it
    /// without consuming it, so every send recorded before the stamp is
    /// strictly below it.
    next_seq: u64,
}

impl DeliveryGaps {
    /// A fenced live send of `scope` went out under the delivery lock.
    ///
    /// `issued` is the gate's receiver count at the send, `publication` the
    /// number of its change publication (a checkpoint-bearing send), `data`
    /// whether it carries changes (a checkpoint-only `Done` certifies but adds
    /// nothing), and `reached` whether a numbered receiver was live. Answers
    /// whether a gap was raised.
    pub(super) fn sent(
        &mut self,
        scope: &CursorScope,
        issued: ReceiverSequence,
        publication: Option<u64>,
        data: bool,
        reached: bool,
    ) -> bool {
        if let Some(number) = publication {
            self.certify_suffix(scope, number);
        }
        if !data {
            return false;
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        if !reached {
            // Nobody numbered can ever hold it: a gap at once, and nothing to
            // track (no acknowledgement can certify what no consumer has).
            self.raise(scope, seq);
            return true;
        }
        let entries = self.exposure.entry(scope.clone()).or_default();
        let entry = Exposure {
            issued,
            certifier: publication,
            seq,
        };
        match entries.back_mut() {
            // Same readers: merge, keeping the later (or unset) certifier, so the
            // merged entry is certified only once all of it is.
            Some(back) if back.issued == issued => {
                back.certifier = match (back.certifier, publication) {
                    (Some(old), Some(new)) => Some(old.max(new)),
                    _ => publication,
                };
                back.seq = seq;
            }
            _ => entries.push_back(entry),
        }
        // Bounded per scope: a reader that drains without acknowledging while
        // other receivers churn adds an entry per receiver count. Folding the
        // two oldest keeps the older `issued` and the later certifier, which
        // only errs toward a gap (a spurious sweep), never past one.
        if entries.len() > MAX_EXPOSURE_ENTRIES
            && let Some(oldest) = entries.pop_front()
            && let Some(next) = entries.front_mut()
        {
            next.issued = oldest.issued;
            next.seq = next.seq.max(oldest.seq);
            next.certifier = match (oldest.certifier, next.certifier) {
                (Some(old), Some(new)) => Some(old.max(new)),
                _ => None,
            };
        }
        false
    }

    /// Every entry of `scope` still waiting for a certifier gets `number`.
    pub(super) fn certify_suffix(&mut self, scope: &CursorScope, number: u64) {
        if let Some(entries) = self.exposure.get_mut(scope) {
            for entry in entries.iter_mut().rev() {
                if entry.certifier.is_some() {
                    break;
                }
                entry.certifier = Some(number);
            }
        }
    }

    /// The consumer submitted an acknowledgement of change publication
    /// `number` of `scope`: the shared store holds everything it certifies.
    pub(super) fn certified(&mut self, scope: &CursorScope, number: u64) {
        let Some(entries) = self.exposure.get_mut(scope) else {
            return;
        };
        while entries
            .front()
            .is_some_and(|entry| entry.certifier.is_some_and(|c| c <= number))
        {
            entries.pop_front();
        }
        if entries.is_empty() {
            self.exposure.remove(scope);
        }
    }

    /// A numbered receiver departed; `min_live` is the lowest one still live.
    /// Every entry no live receiver can hold is lost: a gap for its scope.
    /// Answers whether any gap was raised.
    pub(super) fn departed(&mut self, min_live: Option<ReceiverSequence>) -> bool {
        let mut lost = Vec::new();
        self.exposure.retain(|scope, entries| {
            let mut newest = None;
            // Sorted by `issued`, so the unreachable entries are a prefix.
            while entries
                .front()
                .is_some_and(|entry| min_live.is_none_or(|min| min >= entry.issued))
            {
                newest = entries.pop_front().map(|entry| entry.seq);
            }
            if let Some(newest) = newest {
                lost.push((scope.clone(), newest));
            }
            !entries.is_empty()
        });
        for (scope, newest) in &lost {
            self.raise(scope, *newest);
        }
        !lost.is_empty()
    }

    fn raise(&mut self, scope: &CursorScope, covers: u64) {
        self.next_revision += 1;
        let revision = self.next_revision;
        let gap = self
            .gaps
            .entry(scope.clone())
            .or_insert(Gap { revision, covers });
        gap.revision = revision;
        gap.covers = gap.covers.max(covers);
    }

    pub(super) fn pending(&self) -> Vec<(CursorScope, u64)> {
        let mut gaps: Vec<_> = self
            .gaps
            .iter()
            .map(|(scope, gap)| (scope.clone(), gap.revision))
            .collect();
        gaps.sort_by_key(|(_, revision)| *revision);
        gaps
    }

    pub(super) fn unresolved(&self, scope: &CursorScope) -> bool {
        self.exposure.contains_key(scope) || self.gaps.contains_key(scope)
    }

    pub(super) fn pending_for(&self, scope: &CursorScope) -> Option<u64> {
        self.gaps.get(scope).map(|gap| gap.revision)
    }

    pub(super) fn any_pending(&self) -> bool {
        !self.gaps.is_empty()
    }

    /// Whether a gap is pending that `proofs` would not retire: one of a
    /// scope without a stamp there, or one covering a send at or past its
    /// scope's stamp.
    pub(super) fn any_pending_beyond(&self, proofs: &[(CursorScope, u64)]) -> bool {
        self.gaps.iter().any(|(scope, gap)| {
            !proofs
                .iter()
                .any(|(proved, stamp)| proved == scope && gap.covers < *stamp)
        })
    }

    /// A stamp for an absence proof: every send recorded so far is below it.
    pub(super) fn stamp(&self) -> u64 {
        self.next_seq
    }

    /// An acknowledgement of a marker proving `scope` absent, stamped
    /// `stamp`, landed: retire the exposure below the stamp, and a pending
    /// gap that covers only data below it.
    pub(super) fn absence_proved(&mut self, scope: &CursorScope, stamp: u64) {
        if let Some(entries) = self.exposure.get_mut(scope) {
            entries.retain(|entry| entry.seq >= stamp);
            if entries.is_empty() {
                self.exposure.remove(scope);
            }
        }
        if self.gaps.get(scope).is_some_and(|gap| gap.covers < stamp) {
            self.gaps.remove(scope);
        }
    }

    /// The writer made `revision` of `scope`'s gap durable. A newer revision
    /// raised meanwhile stays.
    pub(super) fn recorded(&mut self, scope: &CursorScope, revision: u64) {
        if self
            .gaps
            .get(scope)
            .is_some_and(|gap| gap.revision == revision)
        {
            self.gaps.remove(scope);
        }
    }
}

#[cfg(test)]
mod tests {
    use bifrost_types::FolderId;

    use super::*;

    fn inbox() -> CursorScope {
        CursorScope::Folder(FolderId("inbox".into()))
    }

    fn seq(n: u64) -> ReceiverSequence {
        ReceiverSequence::for_test(n)
    }

    /// R (0) takes a page, S (1) subscribes, R departs: S never had it.
    #[test]
    fn a_departure_leaving_only_later_receivers_raises_a_gap() {
        let mut gaps = DeliveryGaps::default();
        assert!(!gaps.sent(&inbox(), seq(1), Some(10), true, true));
        assert!(gaps.departed(Some(seq(1))));
        assert!(gaps.pending_for(&inbox()).is_some());
    }

    /// An older receiver still live holds the page: no gap.
    #[test]
    fn a_departure_with_an_eligible_reader_left_raises_nothing() {
        let mut gaps = DeliveryGaps::default();
        gaps.sent(&inbox(), seq(2), Some(10), true, true);
        assert!(!gaps.departed(Some(seq(0))));
        assert!(!gaps.any_pending());
    }

    /// A checkpoint-free page is certified by the checkpoint after it, and an
    /// acknowledgement of that checkpoint clears both.
    #[test]
    fn an_acknowledgement_certifies_the_prefix_through_it() {
        let mut gaps = DeliveryGaps::default();
        gaps.sent(&inbox(), seq(1), None, true, true);
        gaps.sent(&inbox(), seq(1), Some(10), true, true);
        gaps.sent(&inbox(), seq(1), None, true, true);
        gaps.certified(&inbox(), 10);
        // The page after the checkpoint is still exposed.
        assert!(gaps.departed(None));
        let mut gaps = DeliveryGaps::default();
        gaps.sent(&inbox(), seq(1), None, true, true);
        gaps.sent(&inbox(), seq(1), Some(10), false, true);
        gaps.certified(&inbox(), 10);
        assert!(!gaps.departed(None));
    }

    /// An acknowledgement of an EARLIER publication certifies nothing later.
    #[test]
    fn an_older_acknowledgement_leaves_later_data_exposed() {
        let mut gaps = DeliveryGaps::default();
        gaps.sent(&inbox(), seq(1), Some(10), true, true);
        gaps.sent(&inbox(), seq(2), Some(12), true, true);
        gaps.certified(&inbox(), 10);
        assert!(gaps.departed(Some(seq(2))));
    }

    #[test]
    fn a_readerless_send_of_changes_is_a_gap_at_once() {
        let mut gaps = DeliveryGaps::default();
        assert!(gaps.sent(&inbox(), seq(0), Some(10), true, false));
        assert!(gaps.any_pending());
        // A checkpoint-only Done that reached nobody carries no changes.
        let mut gaps = DeliveryGaps::default();
        assert!(!gaps.sent(&inbox(), seq(0), Some(10), false, false));
        assert!(!gaps.any_pending());
    }

    /// Receiver churn under an unacknowledging reader stays bounded, and the
    /// fold keeps the oldest reader set, so the departure of the reader that
    /// held the first page is still a gap.
    #[test]
    fn exposure_is_bounded_and_folding_keeps_the_oldest_readers() {
        let mut gaps = DeliveryGaps::default();
        for n in 1..=200 {
            gaps.sent(&inbox(), seq(n), None, true, true);
        }
        assert_eq!(gaps.exposure[&inbox()].len(), MAX_EXPOSURE_ENTRIES);
        assert!(gaps.departed(Some(seq(1))));
    }

    /// A landed absence proof retires the exposure and the gap below its
    /// stamp; a gap over data sent at or after the stamp survives it.
    #[test]
    fn an_absence_proof_retires_only_what_preceded_its_stamp() {
        let mut gaps = DeliveryGaps::default();
        gaps.sent(&inbox(), seq(0), Some(10), true, false);
        gaps.sent(&inbox(), seq(1), None, true, true);
        let stamp = gaps.stamp();
        assert!(gaps.any_pending_beyond(&[]));
        assert!(!gaps.any_pending_beyond(&[(inbox(), stamp)]));
        gaps.absence_proved(&inbox(), stamp);
        assert!(!gaps.any_pending());
        assert!(!gaps.exposure.contains_key(&inbox()));
        let stamp = gaps.stamp();
        gaps.sent(&inbox(), seq(0), Some(11), true, false);
        assert!(gaps.any_pending_beyond(&[(inbox(), stamp)]));
        gaps.absence_proved(&inbox(), stamp);
        assert!(gaps.any_pending());
    }

    /// Only the revision the writer recorded is removed.
    #[test]
    fn a_gap_raised_during_the_write_survives_it() {
        let mut gaps = DeliveryGaps::default();
        gaps.sent(&inbox(), seq(0), Some(10), true, false);
        let first = gaps.pending_for(&inbox()).expect("gap");
        gaps.sent(&inbox(), seq(0), Some(11), true, false);
        gaps.recorded(&inbox(), first);
        assert!(gaps.pending_for(&inbox()).is_some());
    }
}

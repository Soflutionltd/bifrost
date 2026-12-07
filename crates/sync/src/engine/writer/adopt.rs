//! Writer operations: adopt a consumer's saved change receipts at attach.
//!
//! See `cursor::chain` for why a prior attachment's receipt may become durable
//! here and nowhere else. Adoption runs before any producer of the attachment
//! exists, inside one writer turn per scope, against a fresh read of the
//! stored row: nothing can rest on the stored row yet, so writing a position
//! descended from it is the forward move its live acknowledgement would have
//! made. A late acknowledgement through `SyncEngine::ack` keeps the foreign
//! receipt withhold (`acknowledge::persist_ack_request`): by then a drive may
//! already have published from the stored row, and a sibling written over its
//! successor would rewind the scope.
//!
//! Accepted limits, each recovering nothing rather than writing a wrong row: a
//! chain with no durable root (a fusion whose `Done` acknowledgement never
//! landed, even when its final page's did; an untagged stored row; a reattach
//! insert that kept another row; a custom drive) adopts nothing until a live
//! acknowledgement writes one of its rows; a handoff missing the token that
//! bridges two chains stops at the bridge; and a retirement a prior attachment
//! decided (a raised fence) but died before making durable is invisible here,
//! so its position can be adopted and the restart it wanted is asked again by
//! the provider at the first poll.

use super::*;

impl Writer {
    /// Adopt the deepest eligible receipt, re-read, and repeat until none is
    /// eligible. Answers the receipts adopted. A store failure ends the turn
    /// with the error; what was adopted before it stays durable.
    ///
    /// Eligible: a change receipt of this scope and account that this ledger
    /// did not mint (a receipt this attachment minted is acknowledged the
    /// ordinary way), bound to its own checkpoint, of the scope's current
    /// lineage, issued under the stored lane generation, whose chain position
    /// descends from the stored row's tag. The scope must owe no durable
    /// change-lane retirement or purge and hold no provisional row: a row
    /// whose removal is owed is no ancestor. Candidates on more than one chain
    /// are branches nothing orders, and adopt nothing.
    ///
    /// Adoption reads and writes only the change lane, so it is fenced on
    /// that lane's ingress retirement gate alone: admitted at entry and
    /// revalidated after each row read and before each write. A backfill
    /// retirement holds nothing back, which is what lets a scope whose
    /// establishment is deferred on its backfill lane adopt at the attach
    /// that defers it. A change retirement registered before the durable mark
    /// lands is invisible to [`Self::row_condemned`]; the gate is what sees
    /// it. Losing the gate stops adoption with `lost_authority` set, keeping
    /// what already committed.
    pub(super) async fn adopt_saved(
        &mut self,
        scope: &CursorScope,
        receipts: Vec<crate::cursor::AckToken>,
    ) -> Result<SavedAdoption, Error> {
        let mut answer = SavedAdoption::default();
        let retirements = Arc::clone(self.control.lane_retirements());
        let Ok(admission) = retirements.admit(scope, &[PurgeLane::Change]) else {
            answer.lost_authority = true;
            return Ok(answer);
        };
        let adopted = &mut answer.adopted;
        let mut admitted = self.admit_saved(scope, receipts).await?;
        loop {
            if self.row_condemned(scope) {
                break;
            }
            let stored = self
                .store
                .read_change_metadata(&self.account_id, scope)
                .await?;
            if retirements.validate(scope, &admission).is_err() {
                answer.lost_authority = true;
                break;
            }
            let Some(tag) = stored.tag.filter(|_| stored.present) else {
                break;
            };
            let current = |request: &AckRequest| {
                request.publication.1.claim.lane_generation == Some(stored.generation)
            };
            // A receipt whose position IS the stored row was already made
            // durable (its acknowledgement landed and the reply was lost):
            // settled, with nothing written and no debt replayed, or its
            // replay could reopen debt that acknowledgement discharged.
            let mut index = 0;
            while index < admitted.len() {
                if current(&admitted[index]) && covered_by(&admitted[index], tag) {
                    adopted.push(admitted.swap_remove(index).publication);
                } else {
                    index += 1;
                }
            }
            let candidates: Vec<usize> = admitted
                .iter()
                .enumerate()
                .filter(|(_, request)| {
                    current(request)
                        && request
                            .publication
                            .1
                            .chain
                            .is_some_and(|chain| chain.descends_from(tag))
                })
                .map(|(index, _)| index)
                .collect();
            let chains: HashSet<u64> = candidates
                .iter()
                .filter_map(|&index| admitted[index].publication.1.chain)
                .map(|chain| chain.tag.epoch)
                .collect();
            if chains.len() > 1 {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?self.account_id,
                    scope = ?scope,
                    "saved acknowledgements name more than one branch from the stored \
                     position; none is adopted"
                );
                break;
            }
            let Some(&deepest) = candidates.iter().max_by_key(|&&index| {
                admitted[index]
                    .publication
                    .1
                    .chain
                    .map_or(0, crate::cursor::ChainPosition::depth)
            }) else {
                break;
            };
            let request = admitted.swap_remove(deepest);
            if retirements.validate(scope, &admission).is_err() {
                answer.lost_authority = true;
                break;
            }
            match self
                .adopt_one(scope, &request, stored.generation, &admission)
                .await
            {
                Ok(true) => adopted.push(request.publication),
                Ok(false) => {}
                // The generation compare refused the write because a
                // retirement won the race to the store: lost authority, not
                // a store failure.
                Err(_) if retirements.validate(scope, &admission).is_err() => {
                    answer.lost_authority = true;
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(answer)
    }

    /// Sort the saved change receipts of a scope this attach did not
    /// establish, with no side effect: which a later attach could still adopt,
    /// and which the stored row already covers.
    ///
    /// The scope has no producer, so its row moves only by deletion, purge or
    /// reset, each of which leaves a receipt less adoptable, never more; a
    /// receipt kept now that becomes unadoptable is dropped at the attach
    /// that finds it so. Kept: receipts admitted as `adopt_saved` admits them
    /// that are reachable from the stored row at its generation, directly or
    /// through other kept receipts (a later adoption re-reads the row after
    /// each write, so a receipt rooted at another saved receipt's position is
    /// a bridge, not a stranger). Competing reachable branches are all kept;
    /// the adopting attach refuses them as it refuses any. Covered: admitted
    /// receipts at or shallower than the stored row on its own chain, settled
    /// as adoption settles them, with nothing replayed. Nothing is kept or
    /// covered while the row is absent, untagged or condemned by an owed
    /// purge or retirement: nothing can descend from a row whose removal is
    /// owed. A token of a retired lane generation (a lane retirement, or the
    /// account-wide schema reset) fails the generation test and is not kept,
    /// so it is not handed back, its debt replayed, at every later attach.
    pub(super) async fn classify_saved(
        &mut self,
        scope: &CursorScope,
        receipts: Vec<crate::cursor::AckToken>,
    ) -> Result<SavedClassification, Error> {
        let mut verdict = SavedClassification::default();
        let admitted = self.admit_saved(scope, receipts).await?;
        if self.row_condemned(scope) {
            return Ok(verdict);
        }
        let stored = self
            .store
            .read_change_metadata(&self.account_id, scope)
            .await?;
        let Some(tag) = stored.tag.filter(|_| stored.present) else {
            return Ok(verdict);
        };
        let (current, _): (Vec<AckRequest>, Vec<AckRequest>) =
            admitted.into_iter().partition(|request| {
                request.publication.1.claim.lane_generation == Some(stored.generation)
            });
        let (covered, mut pending): (Vec<AckRequest>, Vec<AckRequest>) = current
            .into_iter()
            .partition(|request| covered_by(request, tag));
        verdict.covered = covered
            .into_iter()
            .map(|request| request.publication)
            .collect();
        let mut reached = vec![tag];
        loop {
            let (bridged, rest): (Vec<AckRequest>, Vec<AckRequest>) =
                pending.into_iter().partition(|request| {
                    request
                        .publication
                        .1
                        .chain
                        .is_some_and(|chain| reached.iter().any(|&from| chain.descends_from(from)))
                });
            pending = rest;
            if bridged.is_empty() {
                break;
            }
            for request in bridged {
                reached.extend(request.publication.1.chain.map(|chain| chain.tag));
                verdict.keep.push(request.publication);
            }
        }
        Ok(verdict)
    }

    /// Whether `scope`'s change row is condemned: an owed change-lane
    /// retirement or purge, or a provisional row an abort can still remove.
    /// A row whose removal is owed is no ancestor.
    fn row_condemned(&self, scope: &CursorScope) -> bool {
        let ledger = self.ledger.as_ref().expect("ledger loaded before dispatch");
        ledger.owed_retirement(scope, PurgeLane::Change).is_some()
            || ledger.purge_owed(scope, PurgeLane::Change)
            || self.provisional.rows.contains_key(scope)
    }

    /// Admission of saved receipts that does not depend on the stored row: a
    /// change receipt of this scope and account that this ledger did not mint
    /// (a receipt this attachment minted is acknowledged the ordinary way),
    /// with a chain position, bound to its own checkpoint, of the scope's
    /// current lineage. A lineage the store could not read fails, never a
    /// verdict, or a transient read would cost the token for good.
    async fn admit_saved(
        &mut self,
        scope: &CursorScope,
        mut receipts: Vec<crate::cursor::AckToken>,
    ) -> Result<Vec<AckRequest>, Error> {
        let mut admitted = Vec::new();
        for receipt in receipts.drain(..) {
            let Some(Checkpoint::Change(cursor)) = receipt.checkpoint().cloned() else {
                continue;
            };
            // A receipt with no position is never a candidate, and is not
            // treated as a rival either: inventory pages carry none, and
            // letting them veto would cost every IMAP folder its recovery.
            // The positionless live receipts it leaves unordered (an older
            // codec, which needs no handling, and a custom drive) are an
            // accepted limit.
            if &cursor.scope != scope
                || receipt.1.chain.is_none()
                || self.coverage.minted_here(&receipt)
            {
                continue;
            }
            let request = AckRequest {
                scope: scope.clone(),
                checkpoint: Checkpoint::Change(cursor),
                publication: receipt,
                admitted_whole: true,
                complete: None,
            };
            if acknowledge::validate_ack_request(&self.coverage, &request).is_err() {
                continue;
            }
            // A receipt of another lineage is not a candidate; a lineage the
            // store could not read is a failed adoption, never a verdict, or a
            // transient read would cost the token its adoption for good.
            match self
                .lineage_mismatch(scope, request.publication.1.lineage)
                .await
            {
                None => {}
                Some(Error::Superseded) => continue,
                Some(error) => return Err(error),
            }
            admitted.push(request);
        }
        Ok(admitted)
    }

    /// Write one eligible receipt's position under its chain tag, with the
    /// receipt's debt imported into the live ledger (never its proof, as for
    /// every receipt from a prior attachment). `false` when the coverage
    /// ledger cannot answer for it (a raised fence): such a receipt is
    /// refused its position as it is on the ordinary path.
    async fn adopt_one(
        &mut self,
        scope: &CursorScope,
        request: &AckRequest,
        generation: crate::LaneGeneration,
        admission: &crate::cursor::retirements::LaneAdmission,
    ) -> Result<bool, Error> {
        let chain = request
            .publication
            .1
            .chain
            .expect("only receipts with a position are candidates");
        let Some(lookup) = self.coverage.claim_checkpoint_unless_void(
            request.publication.clone(),
            &request.checkpoint,
            true,
        ) else {
            return Ok(false);
        };
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let mut accrue = self.store.accrue(ledger);
        let now = jiff::Timestamp::now().as_second();
        match lookup {
            // A token handed back in memory, never encoded, still carries its
            // live claim rather than codec-restored reports.
            ClaimLookup::Apply(claim) => {
                for stamped in &claim.reports {
                    accrue.ingest_debt_only(&stamped.report, stamped.generation, now);
                }
            }
            ClaimLookup::Replay(reports) => {
                for report in &reports {
                    accrue.replay_ack_debt(report, now);
                }
            }
            ClaimLookup::Folded(reports) => accrue.admit_folded_debt(&reports, now),
            // Behind a reset or discard fence the position is refused, as a
            // fenced foreign receipt is on the ordinary path; its debt reaches
            // the ledger there.
            ClaimLookup::Unknown => return Ok(false),
            // Only this ledger's own ids are answered from its watermarks.
            ClaimLookup::AlreadyPersisted => return Ok(false),
        }
        self.coverage
            .raise_generation_floor(ledger.latest_generation());
        let mut staged = ledger.stage();
        // A saved receipt is foreign, so it cannot vouch for a live cutover.
        // First-load recovery already unwound the preceding attachment's
        // unconfirmed records before adoption could read their change lanes.
        self.coverage.confirm_rebaseline_row(
            &mut staged,
            scope,
            crate::cursor::coverage::RebaselineRowEvidence::Receipt(&request.publication),
        );
        self.store
            .apply_transition(
                &self.account_id,
                CheckpointTransition {
                    row_tag: Some(chain.tag),
                    expected_generation: Some(generation),
                    checkpoint: request.checkpoint.clone(),
                    ledger: (*staged).clone(),
                },
            )
            .await?;
        staged.commit(ledger);
        tracing::info!(
            target: "bifrost.sync.changes",
            account = ?self.account_id,
            scope = ?scope,
            depth = chain.depth(),
            "a saved acknowledgement from a prior attachment made its position durable"
        );
        // Committed either way; announced only while no change retirement
        // registered during the write, whose purge now owns the row.
        if let Ok(_admitted) = self.control.lane_retirements().validate(scope, admission) {
            self.control.announce_durable(request.checkpoint.clone());
        }
        Ok(true)
    }
}

/// The stored row tagged `tag` already covers this receipt: it is the
/// receipt's own position, or a deeper one of the receipt's chain.
fn covered_by(request: &AckRequest, tag: crate::RowTag) -> bool {
    request
        .publication
        .1
        .chain
        .is_some_and(|chain| chain.tag.epoch == tag.epoch && chain.tag.sequence <= tag.sequence)
}

/// `Writer::adopt_saved`'s answer for one scope.
#[derive(Debug, Default)]
pub(crate) struct SavedAdoption {
    /// Receipts whose position is now durable, or was already.
    pub(crate) adopted: Vec<crate::cursor::AckToken>,
    /// A change-lane retirement took adoption's authority before it finished:
    /// the scope is not established in this attachment, and every receipt not
    /// in `adopted` takes the path of a scope this attach did not establish.
    pub(crate) lost_authority: bool,
}

/// `Writer::classify_saved`'s answer for one scope. A receipt in neither list
/// can never be adopted: it is acknowledged the ordinary way, for its debt,
/// and dropped.
#[derive(Debug, Default)]
pub(crate) struct SavedClassification {
    /// A later attach could still adopt these: handed back unsettled.
    pub(crate) keep: Vec<crate::cursor::AckToken>,
    /// The stored row already covers these: settled, nothing replayed.
    pub(crate) covered: Vec<crate::cursor::AckToken>,
}

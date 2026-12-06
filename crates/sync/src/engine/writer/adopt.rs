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
    pub(super) async fn adopt_saved(
        &mut self,
        scope: &CursorScope,
        mut receipts: Vec<crate::cursor::AckToken>,
    ) -> Result<Vec<crate::cursor::AckToken>, Error> {
        let mut adopted = Vec::new();
        // Admission that does not depend on the stored row: decided once.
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
        loop {
            let ledger = self.ledger.as_ref().expect("ledger loaded before dispatch");
            if ledger.owed_retirement(scope, PurgeLane::Change).is_some()
                || ledger.purge_owed(scope, PurgeLane::Change)
                || self.provisional.rows.contains_key(scope)
            {
                break;
            }
            let stored = self
                .store
                .read_change_metadata(&self.account_id, scope)
                .await?;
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
                // The stored row's own position, or a shallower one of its
                // chain, which the stored row already covers.
                if current(&admitted[index])
                    && admitted[index].publication.1.chain.is_some_and(|chain| {
                        chain.tag.epoch == tag.epoch && chain.tag.sequence <= tag.sequence
                    })
                {
                    adopted.push(admitted.swap_remove(index).publication);
                } else {
                    index += 1;
                }
            }
            let candidates: Vec<usize> = admitted
                .iter()
                .enumerate()
                .filter(|(_, request)| {
                    request.publication.1.claim.lane_generation == Some(stored.generation)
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
            if !self.adopt_one(scope, &request, stored.generation).await? {
                continue;
            }
            adopted.push(request.publication);
        }
        Ok(adopted)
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
        let now = jiff::Timestamp::now().as_second();
        match lookup {
            // A token handed back in memory, never encoded, still carries its
            // live claim rather than codec-restored reports.
            ClaimLookup::Apply(claim) => {
                for stamped in &claim.reports {
                    ledger
                        .accrue()
                        .ingest_debt_only(&stamped.report, stamped.generation, now);
                }
            }
            ClaimLookup::Replay(reports) => {
                for report in &reports {
                    ledger.accrue().replay_ack_debt(report, now);
                }
            }
            ClaimLookup::Folded(reports) => ledger.accrue().admit_folded_debt(&reports, now),
            // Behind a reset or discard fence the position is refused, as a
            // fenced foreign receipt is on the ordinary path; its debt reaches
            // the ledger there.
            ClaimLookup::Unknown => return Ok(false),
            // Only this ledger's own ids are answered from its watermarks.
            ClaimLookup::AlreadyPersisted => return Ok(false),
        }
        self.coverage
            .raise_generation_floor(ledger.latest_generation());
        let staged = ledger.clone();
        self.store
            .apply_transition(
                &self.account_id,
                CheckpointTransition {
                    row_tag: Some(chain.tag),
                    expected_generation: Some(generation),
                    checkpoint: request.checkpoint.clone(),
                    ledger: staged,
                },
            )
            .await?;
        tracing::info!(
            target: "bifrost.sync.changes",
            account = ?self.account_id,
            scope = ?scope,
            depth = chain.depth(),
            "a saved acknowledgement from a prior attachment made its position durable"
        );
        self.control.announce_durable(request.checkpoint.clone());
        Ok(true)
    }
}

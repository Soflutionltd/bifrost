//! Backfill checkpoint writer.
//!
//! The runner emits a `BackfillCheckpoint` at every partition boundary and a
//! finer-grained partial checkpoint at each `Batch` boundary inside a
//! partition. This module wraps the `CheckpointStore` calls so the runner
//! doesn't need to know the persistence shape.

use std::sync::Arc;

use crate::cursor::store::{AttachmentFence, CheckpointTransition, DynCheckpointStore};
use crate::engine::writer::{BackfillPermit, WeakWriter};
use crate::error::Error;
use crate::{AckOutcome, CompletionRefusal};
use bifrost_types::{AccountId, BackfillCheckpoint, Checkpoint, CursorScope};

/// Where a `BackfillCheckpointWriter` sends its durable writes.
///
/// `attached` sends writes through the task that owns the account's debt
/// ledger. Its permit covers one attempt on one scope and records both local
/// revocation and the durable generation of the resume position.
/// `direct` uses the caller's attachment fence and the generation the caller
/// read before starting its attempt. The caller owns the ledger writes and
/// serializes them under that fence.
#[derive(Clone)]
pub struct BackfillCheckpointTarget {
    inner: TargetRoute,
}

#[derive(Clone)]
enum TargetRoute {
    Writer(WeakWriter, BackfillPermit),
    Store(
        Arc<DynCheckpointStore>,
        AttachmentFence,
        CursorScope,
        crate::LaneGeneration,
    ),
}

impl BackfillCheckpointTarget {
    /// Route writes through the account's single durable writer under a permit
    /// that writer issued. The route holds the writer weakly (see
    /// `WeakWriter`), so a retained helper never holds detach open.
    pub(crate) fn attached(tx: WeakWriter, permit: BackfillPermit) -> Self {
        Self {
            inner: TargetRoute::Writer(tx, permit),
        }
    }

    /// Route writes straight at a checkpoint store, read-modify-write, under
    /// `fence` (from `CheckpointStore::claim_attachment` for the account).
    ///
    /// For a caller with no attached engine. The fence makes it the account's
    /// sole writer: a later claim (an engine attaching) refuses its writes
    /// with `Error::AttachmentFenced`, and its own claim refuses an earlier
    /// owner's, so the read-modify-write cannot interleave with another
    /// writer's ledger. With an engine attached, use
    /// `SyncEngine::backfill_checkpoint_writer` instead; claiming here would
    /// end that engine's writer.
    ///
    /// Supply the scope and generation captured by `CheckpointStore::read_backfill_lane`
    /// when the attempt began. Retirement after that read makes a write return
    /// `Error::Superseded`. A completion partition is still refused against
    /// the ledger it reads.
    #[must_use]
    pub fn direct(
        store: Arc<DynCheckpointStore>,
        fence: AttachmentFence,
        scope: CursorScope,
        generation: crate::LaneGeneration,
    ) -> Self {
        Self {
            inner: TargetRoute::Store(store, fence, scope, generation),
        }
    }
}

/// Backfill checkpoint writer.
pub struct BackfillCheckpointWriter {
    pub account_id: AccountId,
    pub store: BackfillCheckpointTarget,
}

impl BackfillCheckpointWriter {
    /// Build a writer against any target. `SyncEngine::backfill_checkpoint_writer`
    /// is the route that cannot race the account's ledger.
    #[must_use]
    pub fn new(account_id: AccountId, store: BackfillCheckpointTarget) -> Self {
        Self { account_id, store }
    }

    /// The backfill lane generation this helper's resume position was read
    /// under, captured in the same writer turn (or, for the direct route,
    /// supplied by the caller from its own read). A caller that publishes its
    /// pages itself stamps this onto its publisher
    /// (`PagePublisher::with_lane_generation`); a position acknowledged with
    /// no lane generation is never written.
    #[must_use]
    pub fn lane_generation(&self) -> crate::LaneGeneration {
        match &self.store.inner {
            TargetRoute::Writer(_, permit) => permit.generation(),
            TargetRoute::Store(_, _, _, generation) => *generation,
        }
    }

    /// The scope's undelivered-page watermark the resume position was
    /// validated against, for the attached route. A caller driving
    /// `BackfillRunner::run_partition` passes this as its `undelivered_before`
    /// for the whole walk, never a watermark sampled later: a loss recorded
    /// after the read condemns the row the walk resumes from. `None` on the
    /// direct route, which tracks no delivery loss.
    #[must_use]
    pub fn loss_baseline(&self) -> Option<crate::cursor::UndeliveredMark> {
        match &self.store.inner {
            TargetRoute::Writer(_, permit) => Some(permit.loss_baseline()),
            TargetRoute::Store(..) => None,
        }
    }

    /// Persist `checkpoint`, PRESERVING the account's debt ledger.
    ///
    /// It used to write a record asserting complete coverage, which was a
    /// convenience constructor quietly manufacturing a proof: a write that
    /// carries no coverage report means "leave the ledger unchanged", never
    /// "everything is accounted for". The distinction is the whole point of the
    /// ledger, because a spurious `Complete` discharges debt nothing re-read.
    ///
    /// `AckOutcome::Withheld(CompletionRefusal::OpenDebt)` with nothing written
    /// answers a completion partition while the scope still owes obligations:
    /// the marker is what makes the next attach skip the scope, and an Outlook
    /// user expects owed mail to be fetched, not hidden behind it.
    ///
    /// On the attached route, `Error::Superseded` answers a write for a scope
    /// whose backfill rows a reset set out to delete after this helper was
    /// built - provider deletion of the folder, a lost-page discard, or an
    /// account schema reset. Revocation happens when the reset is admitted,
    /// so it holds even if that reset's store work then fails. The position
    /// was derived from rows the reset invalidated; landing it would undo the
    /// reset. Start the attempt again from a fresh helper. A
    /// change-cursor-only restart revokes nothing, since the rows survive it.
    ///
    /// On the attached route, `Error::ShuttingDown` answers a write once the
    /// account has been detached or removed (or, for the standalone door, once
    /// every `WriterHandle` is dropped): the helper does not keep the writer
    /// alive, so holding one never delays a detach.
    pub async fn persist(&self, checkpoint: BackfillCheckpoint) -> Result<AckOutcome, Error> {
        match &self.store.inner {
            TargetRoute::Writer(writer, permit) => {
                writer.persist_backfill(permit.clone(), checkpoint).await
            }
            TargetRoute::Store(store, fence, scope, generation) => {
                if &checkpoint.scope != scope {
                    return Err(Error::CursorScopeMismatch {
                        expected: scope.clone(),
                        actual: checkpoint.scope,
                    });
                }
                let mut ledger = store.get_ledger(&self.account_id).await?;
                let mut settled = false;
                for lane in crate::PurgeLane::ALL {
                    if let Some(op) = ledger
                        .retirements_owed(lane)
                        .iter()
                        .find(|(owed, _)| owed == scope)
                        .map(|(_, op)| *op)
                    {
                        store
                            .invalidate_scope(
                                &self.account_id,
                                *fence,
                                op,
                                std::slice::from_ref(scope),
                                &[lane],
                            )
                            .await?;
                        ledger.settle_retirement(scope, lane, op);
                        settled = true;
                    }
                    if ledger.purge_owed(scope, lane) {
                        store
                            .retire_lane(
                                &self.account_id,
                                *fence,
                                scope,
                                lane,
                                crate::RetireExpect::Current,
                            )
                            .await?;
                        ledger.settle_purge(scope, lane);
                        settled = true;
                    }
                }
                if settled {
                    store.put_ledger(&self.account_id, *fence, ledger).await?;
                    return Err(Error::Superseded);
                }
                if crate::backfill::marker::BackfillKey::decode(&checkpoint.partition)
                    .is_completion()
                    && !ledger.completion_permitted(&checkpoint.scope)
                {
                    return Ok(AckOutcome::Withheld(CompletionRefusal::OpenDebt));
                }
                store
                    .apply_transition(
                        &self.account_id,
                        *fence,
                        CheckpointTransition {
                            row_tag: None,
                            expected_generation: Some(*generation),
                            checkpoint: Checkpoint::Backfill(checkpoint),
                            ledger,
                        },
                    )
                    .await?;
                Ok(AckOutcome::Durable)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CheckpointStore, InMemoryCheckpointStore, PurgeLane};

    #[tokio::test]
    async fn ckpt_l2b_direct_write_settles_a_mark_and_requires_a_new_read() {
        let account = AccountId("direct-purge".into());
        let scope = CursorScope::Account;
        let store = Arc::new(InMemoryCheckpointStore::new());
        let fence = store.claim_attachment(&account).await.unwrap();
        let checkpoint = BackfillCheckpoint {
            scope: scope.clone(),
            partition: bifrost_types::Partition(b"page:0:10".to_vec()),
            progress_marker: None,
            progress: bifrost_types::BackfillProgress {
                items_done: 10,
                items_estimated: None,
            },
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        };
        let mut ledger = crate::DebtLedger::default();
        ledger.owe_purge(&scope, PurgeLane::Backfill);
        store
            .apply_transition(
                &account,
                fence,
                CheckpointTransition {
                    row_tag: None,
                    expected_generation: None,
                    checkpoint: Checkpoint::Backfill(checkpoint.clone()),
                    ledger,
                },
            )
            .await
            .unwrap();
        let lane = store.read_backfill_lane(&account, &scope).await.unwrap();
        let writer = BackfillCheckpointWriter::new(
            account.clone(),
            BackfillCheckpointTarget::direct(
                Arc::clone(&store) as Arc<DynCheckpointStore>,
                fence,
                scope.clone(),
                lane.generation,
            ),
        );
        assert!(matches!(
            writer.persist(checkpoint).await,
            Err(Error::Superseded)
        ));
        assert!(
            store
                .read_backfill_lane(&account, &scope)
                .await
                .unwrap()
                .checkpoint
                .is_none()
        );
        assert!(
            !store
                .get_ledger(&account)
                .await
                .unwrap()
                .purge_owed(&scope, PurgeLane::Backfill)
        );
    }

    #[tokio::test]
    async fn ckpt_direct_replays_owed_retirement_without_deleting_replacement() {
        let account = AccountId("direct-retirement".into());
        let scope = CursorScope::Account;
        let store = Arc::new(InMemoryCheckpointStore::new());
        let original = store.claim_attachment(&account).await.unwrap();
        let op = crate::RetirementOp::new(original, 1);
        let pending = crate::RetirementOp::new(original, 2);
        store
            .invalidate_scope(
                &account,
                original,
                op,
                std::slice::from_ref(&scope),
                &[PurgeLane::Backfill],
            )
            .await
            .unwrap();
        let fence = store.claim_attachment(&account).await.unwrap();
        let generation = store
            .read_backfill_lane(&account, &scope)
            .await
            .unwrap()
            .generation;
        let change_generation = store
            .read_change_metadata(&account, &scope)
            .await
            .unwrap()
            .generation;
        let checkpoint = BackfillCheckpoint {
            scope: scope.clone(),
            partition: bifrost_types::Partition(b"page:0:10".to_vec()),
            progress_marker: None,
            progress: bifrost_types::BackfillProgress {
                items_done: 10,
                items_estimated: None,
            },
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        };
        let mut ledger = crate::DebtLedger::default();
        ledger.owe_retirement(scope.clone(), PurgeLane::Backfill, op);
        ledger.owe_retirement(scope.clone(), PurgeLane::Change, pending);
        store
            .apply_transition(
                &account,
                fence,
                CheckpointTransition {
                    row_tag: None,
                    expected_generation: Some(generation),
                    checkpoint: Checkpoint::Backfill(checkpoint.clone()),
                    ledger,
                },
            )
            .await
            .unwrap();

        let writer = BackfillCheckpointWriter::new(
            account.clone(),
            BackfillCheckpointTarget::direct(
                Arc::clone(&store) as Arc<DynCheckpointStore>,
                fence,
                scope.clone(),
                generation,
            ),
        );
        let mut progress = checkpoint;
        progress.progress.items_done = 20;
        assert!(matches!(
            writer.persist(progress).await,
            Err(Error::Superseded)
        ));
        let row = store.read_backfill_lane(&account, &scope).await.unwrap();
        assert_eq!(row.generation, generation);
        assert_eq!(row.checkpoint.unwrap().progress.items_done, 10);
        let change_after = store.read_change_metadata(&account, &scope).await.unwrap();
        assert_ne!(change_after.generation, change_generation);
        let ledger = store.get_ledger(&account).await.unwrap();
        assert!(ledger.retirements_owed(PurgeLane::Backfill).is_empty());
        assert!(ledger.retirements_owed(PurgeLane::Change).is_empty());
    }
}

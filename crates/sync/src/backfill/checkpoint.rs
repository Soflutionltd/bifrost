//! Backfill checkpoint writer.
//!
//! The runner emits a `BackfillCheckpoint` at every partition boundary and a
//! finer-grained partial checkpoint at each `Batch` boundary inside a
//! partition. This module wraps the `CheckpointStore` calls so the runner
//! doesn't need to know the persistence shape.

use std::sync::Arc;

use crate::cursor::store::{CheckpointTransition, DynCheckpointStore};
use crate::engine::writer::{BackfillPermit, WeakWriter};
use crate::error::Error;
use crate::{AckOutcome, CompletionRefusal};
use bifrost_types::{AccountId, BackfillCheckpoint, Checkpoint};

/// Where a `BackfillCheckpointWriter` sends its durable writes.
///
/// Two routes, and the difference is not cosmetic. `attached` funnels the write
/// through the account's single writer task, which owns the authoritative debt
/// ledger in memory; that is the only route with no lost update, because a
/// helper that reads the ledger itself, awaits, and writes it back will clobber
/// whatever the writer committed in between. It is also the only route a
/// reset can revoke: it carries a writer-issued permit for ONE backfill attempt
/// on ONE scope. `direct` is the older read-modify-write shape against a bare
/// store, preserved because it is what externally-constructed writers had
/// before the writer task existed - it carries that race, no reset can revoke
/// it, and it is not what an attached engine should use.
#[derive(Clone)]
pub struct BackfillCheckpointTarget {
    inner: TargetRoute,
}

#[derive(Clone)]
enum TargetRoute {
    Writer(WeakWriter, BackfillPermit),
    Store(Arc<DynCheckpointStore>),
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

    /// Route writes straight at a checkpoint store, read-modify-write.
    ///
    /// Prefer `SyncEngine::backfill_checkpoint_writer`: this route cannot see
    /// the writer task's in-memory ledger and can therefore overwrite debt the
    /// writer raised concurrently.
    ///
    /// The race is disclosed rather than closed, on purpose. Every engine path
    /// routes through the single account writer; this constructor exists so
    /// external code can still build the type from what it can actually
    /// supply: a `CheckpointStore` is consumer-implemented, so an outside
    /// caller holds a store and nothing else. Closing the race properly means
    /// a compare-and-swap on the `CheckpointStore` TRAIT, which is a change to
    /// a published consumer-implemented interface and therefore the repository
    /// owner's call, not a fix to make here. Do not re-file the
    /// read-modify-write as an unnoticed defect.
    ///
    /// The same missing primitive makes this the consumer-assertion route for
    /// resets: nothing here can tell that an account or scope reset deleted the
    /// rows the caller's position was derived from, so a stale position lands.
    /// A completion partition is still refused against the ledger it reads.
    #[must_use]
    pub fn direct(store: Arc<DynCheckpointStore>) -> Self {
        Self {
            inner: TargetRoute::Store(store),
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
            TargetRoute::Store(store) => {
                let ledger = store.get_ledger(&self.account_id).await?;
                if crate::backfill::marker::BackfillKey::decode(&checkpoint.partition)
                    .is_completion()
                    && !ledger.completion_permitted(&checkpoint.scope)
                {
                    return Ok(AckOutcome::Withheld(CompletionRefusal::OpenDebt));
                }
                store
                    .apply_transition(
                        &self.account_id,
                        CheckpointTransition {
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

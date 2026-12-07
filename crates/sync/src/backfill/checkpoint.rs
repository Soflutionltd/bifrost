//! Backfill checkpoint writer.
//!
//! The runner emits a `BackfillCheckpoint` at every partition boundary and a
//! finer-grained partial checkpoint at each `Batch` boundary inside a
//! partition. This module wraps the durable write so the runner doesn't need
//! to know the persistence shape.

use crate::AckOutcome;
use crate::engine::writer::{BackfillPermit, WeakWriter};
use crate::error::Error;
use bifrost_types::{AccountId, BackfillCheckpoint};

/// Where a `BackfillCheckpointWriter` sends its durable writes: through the
/// task that owns the account's debt ledger, under a permit that writer issued
/// for one attempt on one scope. The permit records both local revocation and
/// the durable generation of the resume position.
///
/// Only the writer builds one (`SyncEngine::backfill_checkpoint_writer`, or
/// `WriterHandle::backfill_checkpoint_writer` for a caller running the writer
/// without an engine). A public route straight at a bare store under the
/// caller's attachment fence (`direct`) was removed by owner ruling
/// (2026-12-06): it was a second door to the same capability that bypassed
/// the writer's lineage bookkeeping, and the standalone writer handle already
/// gives an engine-less caller a helper that settles owed marks and tracks
/// delivery loss.
#[derive(Clone)]
pub struct BackfillCheckpointTarget {
    writer: WeakWriter,
    permit: BackfillPermit,
}

impl BackfillCheckpointTarget {
    /// The route holds the writer weakly (see `WeakWriter`), so a retained
    /// helper never holds detach open.
    pub(crate) fn attached(writer: WeakWriter, permit: BackfillPermit) -> Self {
        Self { writer, permit }
    }
}

/// Backfill checkpoint writer.
pub struct BackfillCheckpointWriter {
    pub account_id: AccountId,
    pub store: BackfillCheckpointTarget,
}

impl BackfillCheckpointWriter {
    /// Build a writer over the target a writer-issued helper carried.
    #[must_use]
    pub fn new(account_id: AccountId, store: BackfillCheckpointTarget) -> Self {
        Self { account_id, store }
    }

    /// The backfill lane generation this helper's resume position was read
    /// under, captured in the same writer turn. A caller that publishes its
    /// pages itself stamps this onto its publisher
    /// (`PagePublisher::with_lane_generation`); a position acknowledged with
    /// no lane generation is never written.
    #[must_use]
    pub fn lane_generation(&self) -> crate::LaneGeneration {
        self.store.permit.generation()
    }

    /// The scope's undelivered-page watermark the resume position was
    /// validated against. A caller driving `BackfillRunner::run_partition`
    /// passes this as its `undelivered_before` for the whole walk, never a
    /// watermark sampled later: a loss recorded after the read condemns the row
    /// the walk resumes from.
    #[must_use]
    pub fn loss_baseline(&self) -> crate::cursor::UndeliveredMark {
        self.store.permit.loss_baseline()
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
    /// `Error::Superseded` answers a write for a scope whose backfill rows a
    /// reset set out to delete after this helper was built - provider deletion
    /// of the folder, a lost-page discard, or an account schema reset.
    /// Revocation happens when the reset is admitted, so it holds even if that
    /// reset's store work then fails. The position was derived from rows the
    /// reset invalidated; landing it would undo the reset. Start the attempt
    /// again from a fresh helper. A change-cursor-only restart revokes nothing,
    /// since the rows survive it.
    ///
    /// `Error::ShuttingDown` answers a write once the account has been detached
    /// or removed (or, for the standalone door, once every `WriterHandle` is
    /// dropped): the helper does not keep the writer alive, so holding one never
    /// delays a detach.
    pub async fn persist(&self, checkpoint: BackfillCheckpoint) -> Result<AckOutcome, Error> {
        self.store
            .writer
            .persist_backfill(self.store.permit.clone(), checkpoint)
            .await
    }
}

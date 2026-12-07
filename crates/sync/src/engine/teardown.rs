//! Writer-last worker drains and bounded teardown waits.

use super::*;

/// Remove the account's single ack-writer worker from a drained worker list.
///
/// Detach must wait on the stream workers FIRST: every one of them holds a
/// clone of the writer's `WriterRequest` sender, and the writer only sees its
/// channel close (and only then drains and persists what it already received)
/// once the last clone is gone. Waiting on the writer first therefore hits the
/// detach timeout and aborts a writer with unpersisted work.
///
/// The writer is identified by ROLE, not by position. It happens to be
/// spawned first, and the predecessor of this function read `drained[0]` on
/// that basis - a coupling between spawn order and teardown order that
/// nothing announced and that any future reordering of the spawn block would
/// have silently broken, mistaking a stream worker for the writer and then
/// waiting on the real writer in the wrong phase.
pub(super) fn take_ack_writer(workers: &mut Vec<WorkerTask>) -> Option<WorkerTask> {
    workers
        .iter()
        .position(|worker| worker.role == crate::engine::context::WorkerRole::AckWriter)
        .map(|position| workers.remove(position))
}

/// Await one stream worker's exit on the worker phase's shared deadline.
///
/// Takes the account id purely so the timeout line can name it. Detach is
/// per-account but the log stream is not: in a multi-account process an
/// unattributed "worker exceeded detach timeout" says only that some worker
/// somewhere wedged, which is not actionable. Every other teardown line in
/// `DetachingAccount::run` carries `account = ?account_id`; this one matches them.
///
/// The ROLE rides every line for the same reason. It is captured before the
/// match because `worker.join` moves into the timeout call.
///
/// The phase's deadline is SHARED by every stream worker, so once one
/// straggler has spent it, each later worker arrives here with nothing left
/// and is aborted without being awaited at all. That branch warns too, and
/// names its role. The repair worker is joined even after that deadline
/// because it witnesses the cancellation of its provider streams.
pub(super) async fn await_worker_until(
    deadline: tokio::time::Instant,
    worker: WorkerTask,
    account_id: &AccountId,
) {
    let role = worker.role;
    let mut join = worker.join;
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    let repair = role == crate::engine::context::WorkerRole::Rebaseline;
    if remaining.is_zero() && !repair {
        worker.abort.abort();
        tracing::warn!(
            target: "bifrost.sync.changes",
            account = ?account_id,
            role = ?role,
            "worker phase detach deadline already spent by an earlier worker; aborted \
             without waiting"
        );
        return;
    }
    let result = match tokio::time::timeout_at(deadline, &mut join).await {
        Ok(result) => result,
        Err(_) if repair => {
            // Shutdown cancels the repair drive even if the writer stalls.
            // Keep its child-drain witness alive after the deadline so an
            // account close cannot race the release of a repair stream.
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?account_id,
                "repair worker is still draining at the detach deadline"
            );
            join.await
        }
        Err(_) => {
            worker.abort.abort();
            tracing::warn!(
                target: "bifrost.sync.changes",
                account = ?account_id,
                role = ?role,
                "worker exceeded detach timeout; aborted"
            );
            return;
        }
    };
    if let Err(error) = result
        && !error.is_cancelled()
    {
        tracing::warn!(
            target: "bifrost.sync.changes",
            account = ?account_id,
            role = ?role,
            error = ?error,
            "worker panic during detach"
        );
    }
}

/// How the ack writer's task ended, published by its exit witness.
pub(super) enum WriterEnd {
    Finished,
    Panicked(String),
    Cancelled,
}

/// The ack writer as the detach owner holds it across `run`'s panic boundary.
///
/// The writer's `JoinHandle` belongs to a witness task spawned by the owner
/// BEFORE `run` starts, not to `run`: a handle held by `run` dies with it if
/// it unwinds, and an aborted writer whose exit nobody can observe may still
/// be inside a store call when the id is released. The witness awaits the
/// join and only then publishes the end on `exited`, so `Some` on that watch
/// is proof the writer's future has been dropped.
#[derive(Clone)]
pub(super) struct WriterWitness {
    pub(super) abort: tokio::task::AbortHandle,
    pub(super) exited: tokio::sync::watch::Receiver<Option<WriterEnd>>,
}

impl WriterWitness {
    /// Hand the writer's join to a witness task. The returned handle
    /// completes after the writer's exit has been published.
    pub(super) fn spawn(worker: WorkerTask) -> (Self, tokio::task::JoinHandle<()>) {
        let (published, exited) = tokio::sync::watch::channel(None);
        let join = worker.join;
        let witness = tokio::spawn(async move {
            let end = match join.await {
                Ok(()) => WriterEnd::Finished,
                Err(join) if join.is_cancelled() => WriterEnd::Cancelled,
                Err(join) => WriterEnd::Panicked(join.to_string()),
            };
            published.send_replace(Some(end));
        });
        (
            Self {
                abort: worker.abort,
                exited,
            },
            witness,
        )
    }

    /// Whether the writer's exit has been observed.
    pub(super) fn has_exited(&self) -> bool {
        self.exited.borrow().is_some()
    }
}

/// Await the ack writer's final drain on the writer phase's own deadline.
///
/// This waits for and, on timeout, aborts the writer; it does NOT observe the
/// abort taking effect. The detach owner does that through the witness before
/// it releases the id.
///
/// Split from [`await_worker_until`] for the log line, not the mechanics. A
/// stream worker that misses its deadline was asked to stop and would not; a
/// writer that misses its own full budget is carrying acknowledged work the
/// drain exists to persist, which is a different operator story.
///
/// The engine's own senders are gone by this point, and the published
/// `BackfillCheckpointWriter` holds the writer only weakly (see `WeakWriter`),
/// so a consumer retaining one does not keep the channel open. What remains is
/// a writer blocked in the `CheckpointStore`, or a consumer call in flight at
/// detach: an `ack` or a backfill persist suspended on a full queue holds a
/// sender for that call. The outcome is the same and bounded either
/// way - abort is the only thing available, since the account is gone and
/// nothing can reach the writer for a retry - and the consequence is
/// redelivery, not loss.
pub(super) async fn await_ack_writer_until(
    deadline: tokio::time::Instant,
    writer: &WriterWitness,
    account_id: &AccountId,
) {
    let mut exited = writer.exited.clone();
    let timed_out = match tokio::time::timeout_at(deadline, exited.wait_for(Option::is_some)).await
    {
        Ok(Ok(end)) => {
            if let Some(WriterEnd::Panicked(error)) = &*end {
                tracing::warn!(
                    target: "bifrost.sync.changes",
                    account = ?account_id,
                    error = %error,
                    "the ack writer panicked during detach; checkpoints it had \
                     accepted but not yet persisted are forfeited and the account \
                     resumes from an older checkpoint on the next attach"
                );
            }
            false
        }
        // The witness is owned by the detach owner and only ends after
        // publishing, so a closed channel cannot happen; abort to be safe, the
        // owner's join still observes the exit.
        Ok(Err(_)) | Err(_) => true,
    };
    if timed_out {
        writer.abort.abort();
        tracing::warn!(
            target: "bifrost.sync.changes",
            account = ?account_id,
            "the ack writer did not finish its final drain within its own detach \
             budget: it is blocked in the checkpoint store or still serving a \
             caller that holds its request channel open. Aborting it forfeits the checkpoints it had accepted but not \
             persisted: the account resumes from an older checkpoint on the next \
             attach and redelivers, it does not lose changes"
        );
    }
}

#[cfg(test)]
#[path = "teardown_tests.rs"]
mod tests;

//! The scheduled retrier for push subscriptions whose teardown failed.
//!
//! A handle whose `push_unsubscribe` the provider refused is kept in the
//! registry as an orphan (`teardown_unconfirmed`, not `desired`) so the
//! server-side subscription stays reachable. Before this worker existed,
//! only the next reopen or the consumer's next `unsubscribe_push` retried
//! it, so an account that never reopened kept its orphan delivering until
//! the provider expired it (about a day for Graph). This worker retries on
//! a timer instead.

use super::context::SlotContext;
use super::*;

/// Retry every pure orphan's teardown each `interval` until the slot shuts
/// down.
///
/// Only pure orphans are retried. A record that is still `desired` is the
/// consumer's live coverage - even when its teardown is unconfirmed, which is
/// an aborted reopen's mark on a handle the old, still-installed account
/// serves - and deleting it here would end push the consumer still wants.
///
/// The pass deliberately does NOT take the slot's reopen lock, unlike
/// `unsubscribe_push` and reattach. It holds that lock's reason for
/// existing - a take / restore or a snapshot / replace interleaving with
/// another writer - nowhere: nothing is taken out of the registry, and the
/// only write is removing a record after its teardown succeeded. Every
/// interleaving therefore costs at most one redundant `push_unsubscribe`:
/// a reopen or consumer teardown that re-registers a handle this pass just
/// deleted hands it to the next pass, whose DELETE the provider answers as
/// already gone. Holding the lock across provider calls, on the other hand,
/// let one stalled attempt - the `Account` contract gives `push_unsubscribe`
/// no deadline - block every reattach, `subscribe_push` and
/// `unsubscribe_push` on the account, and a per-attempt bound tight enough to
/// prevent that would truncate a provider teardown that walks several ids
/// (Graph's) before it reached the later ones, every pass.
///
/// So the bound, `ATTEMPT_TIMEOUT`, is only a backstop against a future that
/// never resolves, generous enough for a multi-id teardown made of ordinary
/// requests. A timed-out attempt is a failure like any other. A pass cut
/// short by shutdown (detach cancels the token, then awaits and aborts its
/// workers) strands nothing: the record is still registered, for detach to
/// discard with the rest of the incarnation.
///
/// The interval is floored at `MIN_INTERVAL`, so a configured zero cannot
/// turn the worker into a hot loop.
pub(super) async fn run_orphan_teardown_retrier(ctx: SlotContext, interval: Duration) {
    const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(5 * 60);
    const MIN_INTERVAL: Duration = Duration::from_secs(1);
    let interval = interval.max(MIN_INTERVAL);
    loop {
        tokio::select! {
            () = ctx.shutdown.cancelled() => return,
            () = tokio::time::sleep(interval) => {}
        }
        for record in ctx.subscriptions.orphans() {
            let gate = super::maintenance::MaintenanceGate {
                control: &ctx.control,
                scheduler: &ctx.scheduler,
                current: &ctx.current,
                throttles: &ctx.throttles,
                account_id: &ctx.account_id,
                shutdown: &ctx.shutdown,
                boundary: ctx.boundary.subscribe(),
                // Timer-driven: refuse and retry on the next tick.
                wait_for_run: false,
            };
            // MaintenanceGate delegates wire admission to the slot's
            // DriveStart. The registry retains the scopes behind this opaque
            // handle, so cleanup honors their declared budgets and account holds.
            // No further await separates that gate from the provider call.
            let Ok((account, _activity, _admission)) = gate.acquire(&record.scopes).await else {
                break;
            };
            let teardown = ctx.subscriptions.teardown(&ctx.account_id, &ctx.throttles);
            let result = tokio::select! {
                biased;
                () = ctx.shutdown.cancelled() => return,
                result = tokio::time::timeout(
                    ATTEMPT_TIMEOUT,
                    teardown.delete(account.as_ref().as_ref(), &record.handle),
                ) => result,
            };
            // Detach cancels before it takes the registry, so a removal that
            // observes the cancellation could land on a later incarnation's
            // entry; stop instead.
            if ctx.shutdown.is_cancelled() {
                return;
            }
            match result {
                Ok(result) => {
                    teardown.settle_registered(&record, &result);
                    // Wake parked push lanes only on a confirmed delete, and
                    // only after the registry has settled it. A refused or
                    // timed-out delete changed nothing this pass can vouch
                    // for, and bumping on it reopened a lane parked on, say,
                    // a revoked permission every interval, re-sending the
                    // refused request and re-broadcasting `PushDegraded`.
                    // A user who lost push to a refusal expects it to stay
                    // reported until something changes, not to be nagged on
                    // a timer. A delete the provider completed but answered
                    // late wakes them on the pass that sees it confirmed,
                    // where the provider answers a gone subscription's
                    // delete as success (Graph's 404 and 410 do).
                    if result.is_ok() {
                        ctx.push_topology_tx
                            .send_modify(super::PushTopologyGeneration::changed);
                    }
                }
                Err(_elapsed) => {
                    tracing::debug!(
                        target: "bifrost.sync.push",
                        account = ?ctx.account_id,
                        "scheduled orphan teardown timed out; retrying next pass"
                    );
                }
            }
        }
    }
}

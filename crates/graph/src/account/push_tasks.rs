//! Account-owned push effects, and the `close()` that certifies them.
//!
//! Every push effect that talks to the server after its caller may have gone
//! (a webhook subscribe transaction, a release, a renewal step, a scope
//! reconciliation pass, an EWS Subscribe and its Unsubscribe) runs in a task
//! registered here. `close()` seals the registry and waits for all of it, so
//! an `Ok` from `close()` means every cleanup the account admitted has run to
//! completion. That is completion, not success: a DELETE or Unsubscribe that
//! failed is logged (and, for webhook rows, kept as condemned debt another
//! account of the factory retries) rather than failing the close, because the
//! engine has no recovery for "the server kept a subscription we asked it to
//! drop".
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bifrost_types::{AccountError, AccountOperation};
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};

use super::graph_error::{GraphErrorContext, into_account_error};

type TrackedTask = Shared<BoxFuture<'static, ()>>;

/// How long `close()` waits for the account's push cleanup.
const CLOSE_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

#[derive(Default)]
struct Registry {
    tasks: Vec<TrackedTask>,
    /// The webhook producers among `tasks` that can install a lease (a
    /// subscribe transaction, a withdrawal pass): the close walk starts only
    /// once every one admitted before the seal has finished, since each can
    /// still commit a lease on a resource the walk would not otherwise lock.
    /// Releases and renewal steps install none and are not waited for, so
    /// one stalled on a slow request does not hold the walk off other rows.
    webhook: Vec<TrackedTask>,
    /// Set by the first close, in the same critical section that publishes
    /// the retirement root. A sealed registry admits no new producer.
    sealed: bool,
}

/// One shared task registry across all metered views of an opened account.
///
/// Two doors, on purpose:
/// - `admit` is for PRODUCERS: work that may create or touch server state on
///   its own initiative. It refuses once the registry is sealed, atomically
///   with the seal, so nothing a close cannot see starts after it.
/// - `track` is for CHILDREN: cleanup owed by work that is already counted (an
///   EWS release claimed under the ledger lock, the release of a late
///   Subscribe answer). It always succeeds, and each child is published
///   before its parent can finish, so a join that rescans until nothing is
///   unfinished cannot miss one.
///
/// Entries are shared wrappers over each task's `JoinHandle`, and `join`
/// clones them rather than taking them out. Concurrent closes therefore all
/// wait on the same cleanup tasks, and a close future dropped mid-join
/// detaches nothing another close is still waiting on: an enterprise client
/// that awaits any close before exiting must not exit while a sibling close
/// alone holds the EWS releases.
#[derive(Clone, Default)]
pub(crate) struct PushTasks {
    registry: Arc<Mutex<Registry>>,
    /// Latched by a tracked task that panicked, before its entry can be
    /// pruned, so every later close sees the failure too.
    failed: Arc<AtomicBool>,
}

impl PushTasks {
    fn lock(&self) -> std::sync::MutexGuard<'_, Registry> {
        self.registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn wrap(&self, task: tokio::task::JoinHandle<()>) -> TrackedTask {
        let failed = Arc::clone(&self.failed);
        async move {
            if let Err(error) = task.await {
                failed.store(true, Ordering::SeqCst);
                tracing::warn!(target: "bifrost_graph::push", %error, "push cleanup task failed");
            }
        }
        .boxed()
        .shared()
    }

    fn push(&self, registry: &mut Registry, task: tokio::task::JoinHandle<()>) -> TrackedTask {
        prune(&mut registry.tasks);
        prune(&mut registry.webhook);
        let task = self.wrap(task);
        registry.tasks.push(task.clone());
        task
    }

    /// Register a child of already-counted work. Never refused.
    pub(crate) fn track(&self, task: tokio::task::JoinHandle<()>) {
        let mut registry = self.lock();
        drop(self.push(&mut registry, task));
    }

    /// `admit`, for a webhook producer that can install a lease (see
    /// `Registry::webhook`).
    pub(crate) fn admit_webhook(
        &self,
        spawn: impl FnOnce() -> tokio::task::JoinHandle<()>,
    ) -> bool {
        let mut registry = self.lock();
        if registry.sealed {
            return false;
        }
        let task = spawn();
        let task = self.push(&mut registry, task);
        registry.webhook.push(task);
        true
    }

    /// Start a producer, unless the account is closing. `spawn` runs under
    /// the registry lock, so a seal cannot fall between the check and the
    /// registration. Returns false, having spawned nothing, once sealed.
    pub(crate) fn admit(&self, spawn: impl FnOnce() -> tokio::task::JoinHandle<()>) -> bool {
        let mut registry = self.lock();
        if registry.sealed {
            return false;
        }
        let task = spawn();
        drop(self.push(&mut registry, task));
        true
    }

    /// Seal the registry and publish a retirement root, in one critical
    /// section. Every close publishes one: a repeated close must retry the
    /// webhook rows an earlier walk failed to DELETE (they stay condemned
    /// debt), and the walk and the EWS retirement are both idempotent.
    ///
    /// The root is handed the webhook producers admitted before the seal
    /// (the set is final once sealed), to await before its walk.
    fn retire(&self, spawn_root: impl FnOnce(Vec<TrackedTask>) -> tokio::task::JoinHandle<()>) {
        let mut registry = self.lock();
        registry.sealed = true;
        prune(&mut registry.webhook);
        let producers = registry.webhook.clone();
        let root = spawn_root(producers);
        drop(self.push(&mut registry, root));
    }

    /// Wait, under one bound, until no tracked task is unfinished. The list is
    /// re-read after every pass: a child tracked while this waits is waited
    /// for too. A task still running at the bound keeps running (aborting
    /// would strand the server-side cleanup it owns) and stays registered,
    /// so a later close waits for it again; only this join stops waiting.
    pub(crate) async fn join(&self) -> Result<(), AccountError> {
        let deadline = tokio::time::Instant::now() + CLOSE_BUDGET;
        loop {
            let pending: Vec<TrackedTask> = {
                let mut registry = self.lock();
                prune(&mut registry.tasks);
                registry.tasks.clone()
            };
            if pending.is_empty() {
                break;
            }
            let mut left_running = 0_usize;
            for task in pending {
                if tokio::time::timeout_at(deadline, task).await.is_err() {
                    left_running += 1;
                }
            }
            if left_running > 0 {
                tracing::warn!(target: "bifrost_graph::push", left_running, "push cleanup tasks outlived the close() budget; still running");
                return Err(close_error(crate::error::GraphError::LimitExceeded {
                    message: format!(
                        "close() budget reached with {left_running} push cleanup task(s) \
                         still running; a later close waits for them again"
                    ),
                }));
            }
        }
        if self.failed.load(Ordering::SeqCst) {
            return Err(close_error(crate::error::GraphError::RuntimeFailure {
                message: "a push cleanup task panicked before close() could certify it".to_string(),
            }));
        }
        Ok(())
    }
}

/// Drop every entry whose task has finished. Each entry is POLLED once here
/// rather than peeked: between closes nobody else polls the shared wrappers,
/// so a peek would never see a finished task and the registry would grow for
/// the account's whole life. Polling a finished one also runs its wrapper to
/// completion, which latches a panic before the entry goes.
fn prune(tasks: &mut Vec<TrackedTask>) {
    tasks.retain(|task| task.clone().now_or_never().is_none());
}

fn close_error(error: crate::error::GraphError) -> AccountError {
    into_account_error(error, GraphErrorContext::graph(AccountOperation::Close))
}

#[cfg(test)]
pub(crate) fn track(account: &super::GraphAccount, task: tokio::task::JoinHandle<()>) {
    account.push_tasks.track(task);
}

/// The account's whole `close()`.
///
/// Everything before the final join runs without an await, so a close future
/// dropped at any point after its first poll has still published the
/// retirement (one never polled has started nothing): the shutdown
/// cancel, the seal and the root are one step from the caller's view. The
/// root retires the EWS ledger (claiming a release for every live or orphaned
/// streaming subscription) and walks this account's webhook leases; both
/// publish their children before the root finishes.
///
/// `Ok` certifies that every push effect this account admitted has settled.
/// `Err(Internal(LimitExceeded))` says the budget ran out with cleanup still
/// running (it keeps running, and a later close waits for it); `Err(Internal(RuntimeFailure))` says a
/// cleanup task panicked.
pub(crate) async fn close_account(account: &super::GraphAccount) -> Result<(), AccountError> {
    // Cancel first: a webhook subscribe checks the token under its lifecycle
    // locks and again right before its commit, so its leases either precede
    // the walk (and are released by it) or are refused.
    account.shutdown.cancel();
    let root_account = account.clone();
    account.push_tasks.retire(move |webhook_producers| {
        tokio::spawn(async move {
            root_account.ews.retire(&root_account.push_tasks);
            // Every lease-installing webhook producer admitted before the
            // seal either commits its lease (which the walk then sees) or
            // refuses on the token; a withdrawal pass may install one with no
            // later check. Waiting for them here is what lets the walk lock
            // one resource at a time without missing a lease committed on a
            // resource it never enumerated. Releases, renewal steps and EWS
            // work are not waited for: they cannot change the walk's answer.
            futures::future::join_all(webhook_producers).await;
            super::push::retire_walk(&root_account).await;
        })
    });
    account.push_tasks.join().await
}

#[cfg(test)]
mod tests {
    use super::PushTasks;

    /// A second join waits on the same task the first is waiting on, and
    /// dropping the first waiter does not let the second return early.
    #[tokio::test]
    async fn concurrent_joins_share_the_tracked_tasks() {
        let tasks = PushTasks::default();
        let (release, gate) = tokio::sync::oneshot::channel::<()>();
        tasks.track(tokio::spawn(async move {
            let _ = gate.await;
        }));

        let mut first = Box::pin(tasks.join());
        assert!(futures::poll!(&mut first).is_pending());
        let mut second = Box::pin(tasks.join());
        assert!(
            futures::poll!(&mut second).is_pending(),
            "a concurrent join must wait for the task the first join holds",
        );
        drop(first);
        tokio::task::yield_now().await;
        assert!(futures::poll!(&mut second).is_pending());

        release.send(()).unwrap();
        second.await.unwrap();
        assert!(tasks.lock().tasks.is_empty());
    }

    /// A child tracked while a join is already waiting is waited for too: the
    /// join rescans rather than certifying its first snapshot.
    #[tokio::test]
    async fn a_join_waits_for_a_child_tracked_after_it_started() {
        let tasks = PushTasks::default();
        let (child_release, child_gate) = tokio::sync::oneshot::channel::<()>();
        let (parent_release, parent_gate) = tokio::sync::oneshot::channel::<()>();
        let parent_tasks = tasks.clone();
        tasks.track(tokio::spawn(async move {
            let _ = parent_gate.await;
            parent_tasks.track(tokio::spawn(async move {
                let _ = child_gate.await;
            }));
        }));
        let mut join = Box::pin(tasks.join());
        assert!(futures::poll!(&mut join).is_pending());
        parent_release.send(()).unwrap();
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(
            futures::poll!(&mut join).is_pending(),
            "the child tracked after the join began must hold it",
        );
        child_release.send(()).unwrap();
        join.await.unwrap();
    }

    /// Finished tasks leave the registry as new ones arrive, without any
    /// close polling them: an open account's push traffic must not grow it.
    #[tokio::test]
    async fn finished_tasks_are_pruned_between_closes() {
        let tasks = PushTasks::default();
        for _ in 0..3 {
            let done = tokio::spawn(async {});
            while !done.is_finished() {
                tokio::task::yield_now().await;
            }
            tasks.track(done);
        }
        assert_eq!(tasks.lock().tasks.len(), 1);
    }

    /// Once sealed, no producer is admitted; children still are.
    #[tokio::test]
    async fn a_sealed_registry_refuses_producers_but_tracks_children() {
        let tasks = PushTasks::default();
        tasks.retire(|_| tokio::spawn(async {}));
        assert!(!tasks.admit(|| panic!("a sealed registry must not spawn")));
        tasks.track(tokio::spawn(async {}));
        tasks.join().await.unwrap();
    }

    /// A panicked task fails every close that follows, even after its entry
    /// was pruned by an earlier join.
    #[tokio::test]
    async fn a_panicked_cleanup_task_fails_every_close() {
        let tasks = PushTasks::default();
        tasks.track(tokio::spawn(async { panic!("cleanup panicked") }));
        assert!(tasks.join().await.is_err());
        assert!(tasks.lock().tasks.is_empty());
        assert!(tasks.join().await.is_err());
    }

    /// Work outliving the budget is an explicit outcome, not a silent `Ok`.
    #[tokio::test(start_paused = true)]
    async fn cleanup_outliving_the_budget_fails_the_close() {
        let tasks = PushTasks::default();
        tasks.track(tokio::spawn(std::future::pending::<()>()));
        let error = tasks.join().await.unwrap_err();
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Internal(
                bifrost_types::InternalErrorKind::LimitExceeded
            )
        );
    }
}

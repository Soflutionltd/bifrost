//! Provider deletion and settlement of one attachment's push obligations.

use bifrost_types::{Account, AccountError, AccountId, SubscriptionHandle};
use tokio::time::Instant;

use super::subscription::{RegisteredSubscription, SubscriptionRegistry};
use crate::throttle::ThrottleBucket;

/// Refusal retains both the provider error and any operation-local hold. Shared
/// holds are recorded by `delete` exactly once, even for detached cleanup.
pub(crate) struct TeardownRefusal {
    pub(crate) error: AccountError,
    pub(crate) local_deadline: Option<Instant>,
}

pub(crate) struct SubscriptionTeardown<'a> {
    registry: &'a SubscriptionRegistry,
    account_id: &'a AccountId,
    throttles: &'a ThrottleBucket,
}

impl SubscriptionRegistry {
    pub(crate) fn teardown<'a>(
        &'a self,
        account_id: &'a AccountId,
        throttles: &'a ThrottleBucket,
    ) -> SubscriptionTeardown<'a> {
        SubscriptionTeardown {
            registry: self,
            account_id,
            throttles,
        }
    }
}

impl SubscriptionTeardown<'_> {
    /// The caller keeps its record until this future returns. Cancellation must
    /// leave that obligation with its existing guard or registered orphan.
    /// No timeout here: each caller bounds its own wait. A reattach unwind and
    /// a dropped reattach's cleanup bound it by the close budget, the timer by
    /// its longer attempt timeout. A handle whose delete did not answer in
    /// time stays an obligation: it is retained as an orphan (or counted as
    /// stranded once detach sealed the registry), never forgotten.
    pub(crate) async fn delete(
        &self,
        account: &dyn Account,
        handle: &SubscriptionHandle,
    ) -> Result<(), TeardownRefusal> {
        account
            .push_unsubscribe(handle.clone())
            .await
            .map_err(|error| {
                let local_deadline = self.throttles.observe(self.account_id, &error);
                tracing::debug!(
                    target: "bifrost.sync.push",
                    account = ?self.account_id,
                    error = %error,
                    "push teardown refused"
                );
                TeardownRefusal {
                    error,
                    local_deadline,
                }
            })
    }

    /// Settle a registered handle while preserving any consumer desire. A
    /// reattach refusal must not make wanted push coverage disappear.
    pub(crate) fn settle_registered(
        &self,
        record: &RegisteredSubscription,
        result: &Result<(), TeardownRefusal>,
    ) {
        if let Err(refusal) = result
            && let Some(until) = refusal.local_deadline
        {
            self.registry.hold_teardown(record, until);
        } else if record.desired() {
            if result.is_ok() {
                self.registry.mark_torn_down(&record.handle);
            } else {
                self.registry.mark_unconfirmed(&record.handle);
            }
        } else if result.is_ok() {
            // A timer snapshot may race replacement. Retire only an orphan;
            // it cannot withdraw coverage a consumer still wants.
            self.registry.remove_orphan(&record.handle);
        }
    }

    /// Settle a replacement handle, counted as one unit of pending debt, whose
    /// delete has answered: retire it, or retain it as an orphan. The caller
    /// hands the record over only after the delete answered, so the guard owns
    /// it across the await and no longer owns it once its unit is settled.
    pub(crate) fn settle_replacement(
        &self,
        record: RegisteredSubscription,
        result: &Result<(), TeardownRefusal>,
    ) {
        if result.is_ok() {
            self.registry.remove_orphan(&record.handle);
            self.registry.settle(1);
        } else {
            self.retain_orphans(vec![record], 1);
        }
    }

    /// Release `count` pending debt units whose handles' deletes confirmed.
    pub(crate) fn settle_units(&self, count: usize) {
        self.registry.settle(count);
    }

    /// Callers restoring after a snapshot/replace acquire the reopen lock first.
    /// The registry's own shutdown check orders this transfer against detach.
    /// `owed` is how many of `records` are counted as pending debt; see
    /// [`SubscriptionRegistry::restore_orphans`].
    pub(crate) fn retain_orphans(&self, records: Vec<RegisteredSubscription>, owed: usize) {
        let count = records.len();
        let orphans = records
            .into_iter()
            .map(RegisteredSubscription::into_orphan)
            .collect();
        if self.registry.restore_orphans(orphans, owed) {
            if count > 0 {
                tracing::warn!(
                    target: "bifrost.sync.push",
                    account = ?self.account_id,
                    retained = count,
                    "push teardown unconfirmed; retaining handles for retry"
                );
            }
        } else {
            tracing::warn!(
                target: "bifrost.sync.push",
                account = ?self.account_id,
                stranded = count,
                "slot detached before refused push cleanup could be retained; leaving handles to provider expiry"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn an_orphan_snapshot_cannot_retire_a_desired_subscription() {
        let registry = SubscriptionRegistry::new(CancellationToken::new());
        let handle = SubscriptionHandle("reused".into());
        assert!(registry.record(&[], Some(handle), vec![]));
        let orphan_snapshot = registry.snapshot()[0].clone().into_orphan();
        let account = AccountId("account".into());
        let throttles = ThrottleBucket::default();
        registry
            .teardown(&account, &throttles)
            .settle_registered(&orphan_snapshot, &Ok(()));
        let retained = registry.snapshot();
        assert_eq!(retained.len(), 1);
        assert!(retained[0].desired());
        assert!(!retained[0].torn_down());
    }
}

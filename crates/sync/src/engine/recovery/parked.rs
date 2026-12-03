//! Deferred scope repairs and account schema-reset obligations.

use crate::engine::*;

/// Cursorless scope repairs waiting for the account to run or for capacity.
///
/// The multiplexer only polls registered scopes. Each parked scope therefore
/// has a task that re-offers it as [`SupervisorRequest::EstablishIfAbsent`].
/// A capacity wait sleeps before re-offering and carries the incarnation
/// that reported the miss. The listener rechecks absence, lifecycle and
/// incarnation under the reopen lock. The task holds no repair resources
/// during the wait and leaves on shutdown.
///
/// Only the task whose stamp still matches can claim the obligation. Deletion
/// removes the entry and another incarnation or epoch can replace it.
#[derive(Clone)]
pub(crate) struct DeferredScopeRepairs {
    parked: Arc<std::sync::Mutex<HashMap<CursorScope, RepairStamp>>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScopeRepair {
    Restart,
    AfterSchemaReset,
    Resume,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct RepairStamp {
    epoch: crate::cursor::LifecycleEpoch,
    generation: Option<crate::types::AccountGeneration>,
    repair: ScopeRepair,
}

// Ordinary session returns need not produce a provider wake.
pub(in crate::engine) const CAPACITY_RECHECK: Duration = Duration::from_secs(30);

impl DeferredScopeRepairs {
    pub(crate) fn new() -> Self {
        Self {
            parked: Arc::default(),
        }
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, HashMap<CursorScope, RepairStamp>> {
        self.parked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Consume the obligation only while this task's stamp still owns it.
    fn claim(&self, scope: &CursorScope, stamp: RepairStamp) -> bool {
        let mut parked = self.guard();
        if parked.get(scope) != Some(&stamp) {
            return false;
        }
        parked.remove(scope);
        true
    }

    /// Park until the account runs. A generation stamp also delays the
    /// retry for a capacity recheck and binds it to that incarnation.
    pub(crate) fn park(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: Option<crate::types::AccountGeneration>,
        slot: &AccountSlot,
    ) {
        self.park_inner(scope, epoch, generation, ScopeRepair::Restart, slot);
    }

    pub(in crate::engine) fn park_after_schema_reset(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: crate::types::AccountGeneration,
        slot: &AccountSlot,
    ) {
        self.park_capacity(
            scope,
            epoch,
            generation,
            ScopeRepair::AfterSchemaReset,
            slot,
        );
    }

    pub(in crate::engine) fn park_capacity(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: crate::types::AccountGeneration,
        repair: ScopeRepair,
        slot: &AccountSlot,
    ) {
        self.park_inner(scope, epoch, Some(generation), repair, slot);
    }

    fn park_inner(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: Option<crate::types::AccountGeneration>,
        repair: ScopeRepair,
        slot: &AccountSlot,
    ) {
        let stamp = RepairStamp {
            epoch,
            generation,
            repair,
        };
        {
            let mut parked = self.guard();
            if parked.get(&scope).is_some_and(|pending| {
                *pending == stamp
                    || pending.epoch > epoch
                    || (pending.epoch == epoch
                        && (generation.is_none() || repair != ScopeRepair::Restart)
                        && pending.repair == ScopeRepair::Restart
                        && pending.generation == Some(slot.current.load().generation()))
            }) {
                return;
            }
            parked.insert(scope.clone(), stamp);
        }
        let parked = self.clone();
        let control = slot.control.clone();
        let shutdown = slot.shutdown.clone();
        let reopen_tx = slot.reopen_tx.clone();
        tokio::spawn(async move {
            if generation.is_some() {
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = tokio::time::sleep(CAPACITY_RECHECK) => {}
                }
            }
            // Claimed BEFORE the send, so a repair the listener declines again
            // (a second pause) can park the scope afresh.
            if !control.wait_until_running(&shutdown).await || !parked.claim(&scope, stamp) {
                return;
            }
            tokio::select! {
                () = shutdown.cancelled() => {},
                _ = reopen_tx.send(SupervisorRequest::EstablishIfAbsent { scope, epoch, generation, repair }) => {},
            }
        });
    }

    /// Forget a parked scope whose folder was deleted, so its task re-raises
    /// nothing when the account runs again. A no-op if it is not parked.
    pub(crate) fn unpark(&self, scope: &CursorScope) {
        self.guard().remove(scope);
    }
}

/// An account-wide schema reset owed after a decline, plus the reset
/// generation that keeps a parked reset from repeating one that already ran.
///
/// A reset declined under a pause, or one whose clear exhausted its retry
/// budget, cannot rely on a registered failing cursor to raise the directive
/// again: a deferred inventory trigger has none, and the reset already removed
/// the registered ones from the registry before an exhausted clear. The owed
/// scopes are kept here instead, merged across declines (per scope, the greater
/// epoch), and one task re-raises them as [`SupervisorRequest::SchemaReset`] once
/// the account runs.
///
/// The generation: on a paused decline the still-registered failing cursors
/// re-raise the directive after resume as well, and without a check one decline
/// would cost two complete resets, the second wiping the cursors and in-flight
/// backfill the first just established. `completed` counts resets whose clear
/// committed during this attachment and `parked_at` records it at the newest
/// decline; the listener compares them at EXECUTION (not when the task takes
/// the map), so a parked request queued behind a poll's directive still sees
/// the reset that directive ran, and only establishes the owed scopes.
#[derive(Default, Clone)]
pub(crate) struct DeferredSchemaReset {
    state: Arc<std::sync::Mutex<ParkedReset>>,
}

/// Completed schema clears, owned by the deferred reset state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct ResetCount(u64);

impl ResetCount {
    #[cfg(test)]
    pub(crate) const fn for_test(value: u64) -> Self {
        Self(value)
    }

    fn committed(&mut self) {
        self.0 += 1;
    }
}

struct ParkedReset {
    /// Scopes owed re-establishment, `None` when no reset is owed. `Some` of
    /// an empty map is still an owed reset: its scopes are the registered ones
    /// the reset snapshots when it runs.
    owed: Option<HashMap<CursorScope, crate::cursor::LifecycleEpoch>>,
    /// Whether a task is parked waiting to send `owed`.
    task: bool,
    /// Account resets whose clear committed during this attachment.
    completed: ResetCount,
    /// `completed` as of the most recent `park`.
    parked_at: ResetCount,
}

impl Default for ParkedReset {
    fn default() -> Self {
        Self {
            owed: None,
            task: false,
            completed: ResetCount(0),
            parked_at: ResetCount(0),
        }
    }
}

impl DeferredSchemaReset {
    fn guard(&self) -> std::sync::MutexGuard<'_, ParkedReset> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn merge(state: &mut ParkedReset, scopes: HashMap<CursorScope, crate::cursor::LifecycleEpoch>) {
        let owed = state.owed.get_or_insert_with(HashMap::new);
        for (scope, epoch) in scopes {
            let entry = owed.entry(scope).or_insert(epoch);
            *entry = (*entry).max(epoch);
        }
    }

    /// How many account resets have committed during this attachment.
    pub(crate) fn completed(&self) -> ResetCount {
        self.guard().completed
    }

    /// Record that an account reset's clear committed.
    pub(crate) fn reset_completed(&self) {
        self.guard().completed.committed();
    }

    /// Drop one deleted scope from the owed set. An optimisation only: the
    /// execution re-checks every owed scope's lifecycle epoch.
    pub(crate) fn unpark_scope(&self, scope: &CursorScope) {
        if let Some(owed) = &mut self.guard().owed {
            owed.remove(scope);
        }
    }

    /// Merge `scopes` into the owed reset, stamp the newest decline's
    /// generation, and spawn the re-raising task unless one is already parked.
    pub(crate) fn park(
        &self,
        scopes: HashMap<CursorScope, crate::cursor::LifecycleEpoch>,
        control: SyncControl,
        shutdown: CancellationToken,
        reopen_tx: mpsc::Sender<SupervisorRequest>,
    ) {
        {
            let mut state = self.guard();
            Self::merge(&mut state, scopes);
            state.parked_at = state.completed;
            if state.task {
                return;
            }
            state.task = true;
        }
        let reset = self.clone();
        tokio::spawn(async move {
            let runs = control.wait_until_running(&shutdown).await;
            let (owed, parked_at) = {
                let mut state = reset.guard();
                state.task = false;
                (state.owed.take(), state.parked_at)
            };
            if runs && let Some(reestablish) = owed {
                tokio::select! {
                    () = shutdown.cancelled() => {},
                    _ = reopen_tx.send(SupervisorRequest::SchemaReset { reestablish, parked_at }) => {},
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::ObjectType;

    const SCOPE: CursorScope = CursorScope::Type(ObjectType::Email);

    #[test]
    fn a_park_claim_under_a_stale_epoch_takes_nothing() {
        let repairs = DeferredScopeRepairs::new();
        let stamp = RepairStamp {
            epoch: crate::cursor::LifecycleEpoch::for_test(3),
            generation: None,
            repair: ScopeRepair::Restart,
        };
        repairs.guard().insert(SCOPE, stamp);
        assert!(!repairs.claim(
            &SCOPE,
            RepairStamp {
                epoch: crate::cursor::LifecycleEpoch::for_test(2),
                ..stamp
            }
        ));
        assert!(repairs.claim(&SCOPE, stamp));
    }

    #[test]
    fn parked_schema_resets_merge_by_greater_epoch() {
        let mut state = ParkedReset::default();
        DeferredSchemaReset::merge(
            &mut state,
            HashMap::from([(SCOPE, crate::cursor::LifecycleEpoch::for_test(2))]),
        );
        DeferredSchemaReset::merge(
            &mut state,
            HashMap::from([
                (SCOPE, crate::cursor::LifecycleEpoch::for_test(1)),
                (
                    CursorScope::Account,
                    crate::cursor::LifecycleEpoch::for_test(0),
                ),
            ]),
        );
        assert_eq!(
            state.owed,
            Some(HashMap::from([
                (SCOPE, crate::cursor::LifecycleEpoch::for_test(2)),
                (
                    CursorScope::Account,
                    crate::cursor::LifecycleEpoch::for_test(0)
                )
            ]))
        );
    }
}

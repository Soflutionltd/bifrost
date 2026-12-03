//! Deferred scope repairs and account schema-reset obligations.

use crate::engine::*;

/// Cursorless scope repairs waiting for the account to run, for capacity, or
/// for a reader.
///
/// The multiplexer only polls registered scopes. Each parked scope therefore
/// has a task that waits for its condition and then wakes the listener with a
/// [`SupervisorRequest::ParkedRepair`] naming the obligation's revision. A
/// capacity or reader wait carries the incarnation that parked it. The
/// listener claims the revision under the reopen lock, then rechecks absence,
/// lifecycle and incarnation. The task holds no repair resources during the
/// wait and leaves on shutdown or when its obligation is replaced or removed.
///
/// The obligation stays in the map until that claim at dispatch, not until the
/// wake is sent: a quarantine, a deletion or a newer obligation that lands while
/// the wake sits in the supervisor queue must still be able to revoke it, and an
/// entry the task removed before sending was invisible to all three. Revisions
/// are unique, so a stale wake cannot claim a later obligation whose fields
/// happen to match its own.
#[derive(Clone)]
pub(crate) struct DeferredScopeRepairs {
    state: Arc<std::sync::Mutex<ParkedRepairs>>,
}

#[derive(Default)]
struct ParkedRepairs {
    next_revision: u64,
    parked: HashMap<CursorScope, Parked>,
}

struct Parked {
    stamp: RepairStamp,
    revision: u64,
    /// Ends the waiting task when the obligation is replaced or removed, so a
    /// reader wait on an account nobody subscribes to does not outlive it.
    cancel: CancellationToken,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScopeRepair {
    Restart,
    AfterSchemaReset,
    Resume,
}

/// What a parked task waits for before it wakes the listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wait {
    /// The account runs again after a pause.
    Run,
    /// [`CAPACITY_RECHECK`] elapses, then the account runs.
    Capacity,
    /// A numbered change subscriber exists, then the account runs.
    Reader,
}

/// The obligation a claimed revision hands the listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RepairStamp {
    pub(crate) epoch: crate::cursor::LifecycleEpoch,
    pub(crate) generation: Option<crate::types::AccountGeneration>,
    pub(crate) repair: ScopeRepair,
    wait: Wait,
    /// Completed schema clears when parked: a clear since serves any reset the
    /// obligation owed, so a later reader park does not inherit it.
    era: ResetCount,
}

// Ordinary session returns need not produce a provider wake.
pub(in crate::engine) const CAPACITY_RECHECK: Duration = Duration::from_secs(30);

impl DeferredScopeRepairs {
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::default(),
        }
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, ParkedRepairs> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Take the obligation a wake names, only while that revision still owns
    /// it. Called by the listener under the reopen lock.
    pub(crate) fn claim(&self, scope: &CursorScope, revision: u64) -> Option<RepairStamp> {
        let mut state = self.guard();
        if state.parked.get(scope).map(|parked| parked.revision) != Some(revision) {
            return None;
        }
        state.parked.remove(scope).map(|parked| parked.stamp)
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

    /// Park a cursorless scope whose establishment walked inventory to no
    /// numbered receiver, until a reader subscribes.
    ///
    /// The bounded establishment retries used to spend themselves on this and
    /// then broadcast `Terminated` for a folder whose only fault was that no
    /// consumer had subscribed yet; with no cursor, nothing retried it after.
    /// An enterprise user opening the client after a folder appeared expects
    /// the folder to fill in, not to be lost. The wait spends no attempts and
    /// holds no reopen lock or admission, like deferred attach's subscriber
    /// gate.
    ///
    /// It replaces whatever is pending for the scope at this epoch or older:
    /// the walk that went undelivered is the newest word on the scope, and an
    /// older wake replaying its reset would discard what that walk got
    /// acknowledged. The one thing it keeps is an unserved condemnation: a
    /// walk that reset nothing (`inherit`, a plain resume) and finds a
    /// `Restart` pending from this incarnation (or from none) and this clear
    /// era carries the `Restart` forward. A restart whose own reset committed
    /// served it and does not inherit.
    pub(in crate::engine) fn park_reader(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        repair: ScopeRepair,
        inherit: bool,
        slot: &AccountSlot,
    ) {
        let generation = slot.current.load().generation();
        let era = slot.deferred_schema_reset.completed();
        let mut state = self.guard();
        let repair = match state.parked.get(&scope) {
            Some(pending) if pending.stamp.epoch > epoch => return,
            Some(pending)
                if inherit
                    && repair == ScopeRepair::Resume
                    && pending.stamp.epoch == epoch
                    && pending.stamp.repair == ScopeRepair::Restart
                    && pending.stamp.era == era
                    && pending.stamp.generation.is_none_or(|g| g == generation) =>
            {
                ScopeRepair::Restart
            }
            _ => repair,
        };
        let stamp = RepairStamp {
            epoch,
            generation: Some(generation),
            repair,
            wait: Wait::Reader,
            era,
        };
        self.install(&mut state, scope, stamp, slot);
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
            wait: if generation.is_some() {
                Wait::Capacity
            } else {
                Wait::Run
            },
            era: slot.deferred_schema_reset.completed(),
        };
        let mut state = self.guard();
        // A pending reader wait outranks nothing newer at its epoch: it is
        // stuck until a reader subscribes, and a newer pause or capacity
        // obligation must be able to run without one (a walk that again
        // reaches nobody parks for a reader afresh).
        if state.parked.get(&scope).is_some_and(|pending| {
            let pending = pending.stamp;
            pending == stamp
                || pending.epoch > epoch
                || (pending.wait != Wait::Reader
                    && pending.epoch == epoch
                    && (generation.is_none() || repair != ScopeRepair::Restart)
                    && pending.repair == ScopeRepair::Restart
                    && pending.generation == Some(slot.current.load().generation()))
        }) {
            return;
        }
        self.install(&mut state, scope, stamp, slot);
    }

    /// Record `stamp` as the scope's obligation under a fresh revision, end the
    /// task of whatever it replaces, and spawn its own.
    fn install(
        &self,
        state: &mut ParkedRepairs,
        scope: CursorScope,
        stamp: RepairStamp,
        slot: &AccountSlot,
    ) {
        state.next_revision += 1;
        let revision = state.next_revision;
        let cancel = slot.shutdown.child_token();
        if let Some(replaced) = state.parked.insert(
            scope.clone(),
            Parked {
                stamp,
                revision,
                cancel: cancel.clone(),
            },
        ) {
            replaced.cancel.cancel();
        }
        let control = slot.control.clone();
        let reopen_tx = slot.reopen_tx.clone();
        let delivery = Arc::clone(&slot.delivery);
        let subscriber_notify = Arc::clone(&slot.subscriber_notify);
        tokio::spawn(async move {
            match stamp.wait {
                Wait::Run => {}
                Wait::Capacity => {
                    tokio::select! {
                        () = cancel.cancelled() => return,
                        () = tokio::time::sleep(CAPACITY_RECHECK) => {}
                    }
                }
                Wait::Reader => {
                    if !crate::engine::attach::wait_for_real_subscriber(
                        &delivery,
                        &subscriber_notify,
                        &cancel,
                    )
                    .await
                    {
                        return;
                    }
                }
            }
            if !control.wait_until_running(&cancel).await {
                return;
            }
            tokio::select! {
                () = cancel.cancelled() => {},
                _ = reopen_tx.send(SupervisorRequest::ParkedRepair { scope, revision }) => {},
            }
        });
    }

    /// Forget a parked scope whose folder was deleted or quarantined, so
    /// neither its task nor a wake already queued re-raises it. A no-op if it
    /// is not parked.
    pub(crate) fn unpark(&self, scope: &CursorScope) {
        if let Some(parked) = self.guard().parked.remove(scope) {
            parked.cancel.cancel();
        }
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
    fn a_park_claim_under_a_replaced_revision_takes_nothing() {
        let repairs = DeferredScopeRepairs::new();
        let stamp = RepairStamp {
            epoch: crate::cursor::LifecycleEpoch::for_test(3),
            generation: None,
            repair: ScopeRepair::Restart,
            wait: Wait::Run,
            era: ResetCount(0),
        };
        repairs.guard().parked.insert(
            SCOPE,
            Parked {
                stamp,
                revision: 2,
                cancel: CancellationToken::new(),
            },
        );
        assert_eq!(repairs.claim(&SCOPE, 1), None);
        assert_eq!(repairs.claim(&SCOPE, 2), Some(stamp));
        assert_eq!(repairs.claim(&SCOPE, 2), None);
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

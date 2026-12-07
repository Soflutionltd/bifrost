//! Deferred scope repairs and account schema-reset obligations.

use crate::engine::*;

/// Cursorless scope repairs waiting for the account to run, for capacity, or
/// for a reader.
///
/// The multiplexer only polls registered scopes. Each parked scope therefore
/// has a task that waits for its condition and then wakes the listener with a
/// [`SupervisorRequest::ParkedRepair`] naming the obligation's revision.
/// Each wait carries its obligation's binding, including lifecycle reports
/// that survive a reconnect. The listener claims the revision under the
/// reopen lock, then rechecks absence,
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
    /// Scopes whose durable row a restart condemned and no purge has
    /// committed for, at the lifecycle epoch of the condemnation. See
    /// [`DeferredScopeRepairs::owe_purge`].
    purges: HashMap<CursorScope, Condemnation>,
}

#[derive(Clone, Copy)]
struct Condemnation {
    epoch: crate::cursor::LifecycleEpoch,
    op: Option<crate::RetirementOp>,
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
    /// The instant passes (never sooner than [`CAPACITY_RECHECK`] after the
    /// park), then the account runs. A repair whose provider hold outlasted
    /// its wait allowance waits out the hold it observed.
    Until(tokio::time::Instant),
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

    /// Whether a parked obligation already owns establishing `scope` at
    /// `epoch` for the `installed` incarnation: its wake re-offers it and its
    /// claim would not decline it as stale. A superseded walk's handoff yields
    /// to such an entry rather than replace it (a `Restart` replacing a
    /// post-clear `AfterSchemaReset` park would reset a row the clear already
    /// served). A condemnation is still honoured: every path the entry runs
    /// consults the purge record before reading the row.
    pub(crate) fn owns(
        &self,
        scope: &CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        installed: crate::types::AccountGeneration,
    ) -> bool {
        self.guard().parked.get(scope).is_some_and(|parked| {
            parked.stamp.epoch == epoch && parked.stamp.generation.is_none_or(|g| g == installed)
        })
    }

    /// Whether `revision` still owns `scope`'s obligation and its claim would
    /// not decline it as another incarnation's.
    pub(crate) fn owns_revision(
        &self,
        scope: &CursorScope,
        revision: u64,
        installed: crate::types::AccountGeneration,
    ) -> bool {
        self.guard().parked.get(scope).is_some_and(|parked| {
            parked.revision == revision && parked.stamp.generation.is_none_or(|g| g == installed)
        })
    }

    /// The revision a wake for `scope` would have to name, if any.
    #[cfg(test)]
    pub(crate) fn parked_revision(&self, scope: &CursorScope) -> Option<u64> {
        self.guard().parked.get(scope).map(|parked| parked.revision)
    }

    /// The repair parked for `scope`, if any.
    #[cfg(test)]
    pub(crate) fn parked_repair(&self, scope: &CursorScope) -> Option<ScopeRepair> {
        self.guard()
            .parked
            .get(scope)
            .map(|parked| parked.stamp.repair)
    }

    /// Park a `Restart` until the account runs, bound to no incarnation.
    pub(crate) fn park(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        slot: &AccountSlot,
    ) {
        self.park_inner(scope, epoch, None, ScopeRepair::Restart, Wait::Run, slot);
    }

    /// Park an obligation declined by a pause until the account runs, keeping
    /// its existing binding. A pause decline says nothing about capacity.
    pub(in crate::engine) fn park_until_run(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: Option<crate::types::AccountGeneration>,
        repair: ScopeRepair,
        slot: &AccountSlot,
    ) {
        self.park_inner(scope, epoch, generation, repair, Wait::Run, slot);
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
        generation: Option<crate::types::AccountGeneration>,
        slot: &AccountSlot,
    ) {
        let installed = slot.current.load().generation();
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
                    && pending.stamp.generation.is_none_or(|g| g == installed) =>
            {
                ScopeRepair::Restart
            }
            _ => repair,
        };
        if repair == ScopeRepair::Restart {
            Self::condemn(&mut state, &scope, epoch);
        }
        let stamp = RepairStamp {
            epoch,
            generation: Self::merge_binding(&state, &scope, epoch, generation),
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
            Some(generation),
            ScopeRepair::AfterSchemaReset,
            slot,
        );
    }

    pub(in crate::engine) fn park_capacity(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: Option<crate::types::AccountGeneration>,
        repair: ScopeRepair,
        slot: &AccountSlot,
    ) {
        self.park_inner(scope, epoch, generation, repair, Wait::Capacity, slot);
    }

    /// Park a cursorless scope whose establishment ran out its cumulative
    /// throttle wait allowance, until the hold it observed ends (`not_before`,
    /// for the pinned account and scope) and at least [`CAPACITY_RECHECK`]
    /// has passed, keeping its existing binding.
    ///
    /// Exhaustion used to warn and return with nothing owed, and nothing
    /// polls a cursorless scope, so a long provider throttle left the folder
    /// empty until the next restart. An enterprise user whose server
    /// throttled the client expects the folder to fill in once the throttle
    /// lifts. Waiting for the observed deadline rather than the bare recheck
    /// keeps a long hold from re-spending a whole allowance (and the reopen
    /// lock) every recheck; a hold extended while parked is paced again by
    /// the next attempt's own allowance.
    pub(in crate::engine) fn park_hold(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: Option<crate::types::AccountGeneration>,
        repair: ScopeRepair,
        not_before: tokio::time::Instant,
        slot: &AccountSlot,
    ) {
        let deadline = not_before.max(tokio::time::Instant::now() + CAPACITY_RECHECK);
        self.park_inner(
            scope,
            epoch,
            generation,
            repair,
            Wait::Until(deadline),
            slot,
        );
    }

    /// Re-arm the obligation a `ParkedRepair` wake names, unclaimed, behind a
    /// fresh `Run` wake; `false` when `revision` no longer owns the scope.
    /// The stamp (era included) and any condemnation record are kept as they
    /// are: only the spent wake is replaced. Used to yield to a pending
    /// account clear, which takes the entry when it runs.
    pub(in crate::engine) fn rearm(
        &self,
        scope: &CursorScope,
        revision: u64,
        slot: &AccountSlot,
    ) -> bool {
        let mut state = self.guard();
        let Some(stamp) = state
            .parked
            .get(scope)
            .filter(|parked| parked.revision == revision)
            .map(|parked| parked.stamp)
        else {
            return false;
        };
        let stamp = RepairStamp {
            wait: Wait::Run,
            ..stamp
        };
        self.install(&mut state, scope.clone(), stamp, slot);
        true
    }

    // A lifecycle report remains owed through a reconnect with incomplete
    // discovery. Merging waits or restart kinds must keep that lifetime.
    fn merge_binding(
        state: &ParkedRepairs,
        scope: &CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        incoming: Option<crate::types::AccountGeneration>,
    ) -> Option<crate::types::AccountGeneration> {
        incoming.filter(|_| {
            !state.parked.get(scope).is_some_and(|pending| {
                pending.stamp.epoch == epoch && pending.stamp.generation.is_none()
            })
        })
    }

    fn park_inner(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: Option<crate::types::AccountGeneration>,
        repair: ScopeRepair,
        wait: Wait,
        slot: &AccountSlot,
    ) {
        let era = slot.deferred_schema_reset.completed();
        let mut state = self.guard();
        let generation = Self::merge_binding(&state, &scope, epoch, generation);
        let stamp = RepairStamp {
            epoch,
            generation,
            repair,
            wait,
            era,
        };
        if repair == ScopeRepair::Restart {
            Self::condemn(&mut state, &scope, epoch);
        }
        // A pending reader wait outranks nothing newer at its epoch: it is
        // stuck until a reader subscribes, and a newer pause or capacity
        // obligation must be able to run without one (a walk that again
        // reaches nobody parks for a reader afresh).
        let Some(pending) = state.parked.get(&scope).map(|pending| pending.stamp) else {
            self.install(&mut state, scope, stamp, slot);
            return;
        };
        if pending == stamp || pending.epoch > epoch {
            return;
        }
        let keeps_restart = pending.wait != Wait::Reader
            && pending.epoch == epoch
            && (wait == Wait::Run || repair != ScopeRepair::Restart)
            && pending.repair == ScopeRepair::Restart
            && pending.era == era
            && pending
                .generation
                .is_none_or(|g| g == slot.current.load().generation());
        if !keeps_restart {
            self.install(&mut state, scope, stamp, slot);
            return;
        }
        // The pending, unserved restart is kept (a served one was discharged
        // with its purge). A hold park still moves its wake behind the hold:
        // the restart purges the row before pacing ever runs, so waking it
        // early would empty the folder and then stall the listener on the
        // hold. A later deadline already pending stands.
        let wait = match wait {
            Wait::Until(deadline) if !matches!(pending.wait, Wait::Until(later) if later >= deadline) => {
                wait
            }
            _ => pending.wait,
        };
        let merged = RepairStamp {
            wait,
            generation,
            ..pending
        };
        if merged != pending {
            self.install(&mut state, scope, merged, slot);
        }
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
                Wait::Until(deadline) => {
                    tokio::select! {
                        () = cancel.cancelled() => return,
                        () = tokio::time::sleep_until(deadline) => {}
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

    /// Record that `scope`'s durable row at `epoch` is condemned and its purge
    /// did not commit, and park the `Restart` that retries it on the capacity
    /// recheck with its existing binding.
    ///
    /// A restart whose reset fails used to walk anyway and could resume or
    /// install as Ready the very row it condemned. An enterprise user whose
    /// folder was restarted because its stored position was wrong expects the
    /// wrong position to be gone, not served back. The record is what every
    /// establishment path that would READ the row consults first
    /// ([`Self::owes_purge`]): no-reset establishment resets instead, reattach
    /// stages a restart instead of resuming, and deferred attach hands the
    /// scope to recovery instead of walking its resume cursor. It is
    /// discharged only by a committed purge of the scope or a committed
    /// account clear; a provider deletion or quarantine moves the epoch and
    /// makes it inert. It lives on the slot, not in any one wake, so a wake
    /// claimed by a path that then fails, a reattach that aborts, or a schema
    /// clear that exhausts does not lose it.
    ///
    /// The writer carries unfinished retirement across detach in the ledger.
    /// A successor can retry with the same op after loading the mark. A
    /// standalone writer reset uses a bare purge mark that the successor's
    /// first authority read settles.
    ///
    /// Attach also seeds this for a scope whose owed purge the store refused
    /// at preflight: the wake is that folder's retry owner, while the account
    /// attaches without it.
    pub(in crate::engine) fn owe_purge(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        generation: Option<crate::types::AccountGeneration>,
        slot: &AccountSlot,
    ) {
        self.park_capacity(scope, epoch, generation, ScopeRepair::Restart, slot);
    }

    /// Record a condemnation found by a reattach without parking a wake: the
    /// replacement publishes its own wake after its cutover, and an aborted
    /// replacement leaves the record for the next one.
    pub(in crate::engine) fn record_purge(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        op: Option<crate::RetirementOp>,
    ) {
        let mut state = self.guard();
        Self::condemn(&mut state, &scope, epoch);
        let entry = state.purges.get_mut(&scope).expect("recorded condemnation");
        if entry.epoch == epoch {
            entry.op = entry.op.max(op);
        }
    }

    pub(super) fn retirement_op(
        &self,
        scope: &CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
    ) -> Option<crate::RetirementOp> {
        self.guard()
            .purges
            .get(scope)
            .filter(|entry| entry.epoch == epoch)
            .and_then(|entry| entry.op)
    }

    /// Record `scope`'s row as condemned at `epoch`, keeping the newer epoch.
    ///
    /// Every parked `Restart` records one, not only a failed purge: a restart
    /// declined by a pause or a capacity miss before any reset ran has
    /// condemned the row just the same. Without the record a replacement's
    /// discovery would resume the row the restart existed to discard, and the
    /// wake would then be declined (when stamped with the old incarnation) or
    /// find the scope registered. The record survives the
    /// cutover on the slot; reattach stages the restart for it. A `Restart`
    /// raised on weaker evidence (a deferred item's moved fence, which cannot
    /// tell a committed clear from a condemnation) costs one spare reset and
    /// re-walk, never a resume. A declined restart's record is written first
    /// under the scope's establishment owner (`condemn_absent` in the scoped
    /// recovery module), so a deferred walk cannot install past it; a record
    /// left behind by a walk that installed before it is inert while the
    /// scope is registered and is discharged by its next committed restart.
    fn condemn(
        state: &mut ParkedRepairs,
        scope: &CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
    ) {
        let condemnation = Condemnation { epoch, op: None };
        let entry = state.purges.entry(scope.clone()).or_insert(condemnation);
        if entry.epoch < epoch {
            *entry = condemnation;
        }
    }

    /// Whether `scope`'s row is condemned at its current lifecycle `epoch`. A
    /// record from an earlier epoch is inert (its folder was deleted or
    /// quarantined since) and is pruned here.
    pub(in crate::engine) fn owes_purge(
        &self,
        scope: &CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
    ) -> bool {
        let mut state = self.guard();
        match state.purges.get(scope) {
            Some(recorded) if recorded.epoch == epoch => true,
            Some(recorded) if recorded.epoch < epoch => {
                state.purges.remove(scope);
                false
            }
            _ => false,
        }
    }

    /// A purge of `scope` committed at `epoch`: drop its record, and retire
    /// the parked `Restart` wake that existed only to retry it. A newer
    /// obligation (another epoch, another repair) is left alone.
    pub(in crate::engine) fn discharge_purge(
        &self,
        scope: &CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
    ) {
        let mut state = self.guard();
        if state
            .purges
            .get(scope)
            .is_some_and(|recorded| recorded.epoch <= epoch)
        {
            state.purges.remove(scope);
        }
        if state.parked.get(scope).is_some_and(|parked| {
            parked.stamp.repair == ScopeRepair::Restart && parked.stamp.epoch == epoch
        }) && let Some(parked) = state.parked.remove(scope)
        {
            parked.cancel.cancel();
        }
    }

    /// An account clear committed: every row is gone, so every recorded
    /// condemnation is served.
    pub(in crate::engine) fn discharge_all_purges(&self) {
        self.guard().purges.clear();
    }

    /// Take every parked obligation a just-committed account clear serves:
    /// those of the current incarnation or of none (an older incarnation's are
    /// declined at dispatch anyway). Their revisions go with them, so a wake
    /// already queued claims nothing. The clear owes each scope establishment
    /// only. Called after the commit, never before the clear runs: an
    /// exhausted clear must leave each entry its own binding and wake.
    pub(in crate::engine) fn take_for_clear(
        &self,
        generation: crate::types::AccountGeneration,
    ) -> HashMap<CursorScope, RepairStamp> {
        let mut state = self.guard();
        let taken: Vec<CursorScope> = state
            .parked
            .iter()
            .filter(|(_, parked)| parked.stamp.generation.is_none_or(|g| g == generation))
            .map(|(scope, _)| scope.clone())
            .collect();
        let mut owed = HashMap::new();
        for scope in taken {
            if let Some(parked) = state.parked.remove(&scope) {
                parked.cancel.cancel();
                owed.insert(scope, parked.stamp);
            }
        }
        owed
    }
}

/// An account-wide schema reset owed after a decline, plus the reset count
/// that keeps a parked reset from repeating one that already ran.
///
/// A reset declined under a pause, or one whose clear exhausted its retry
/// budget, cannot rely on a registered failing cursor to raise the directive
/// again: a deferred inventory trigger has none, and the reset already removed
/// the registered ones from the registry before an exhausted clear. The owed
/// scopes are kept here instead, merged across declines (per scope, the greater
/// epoch), and one task wakes the listener with [`SupervisorRequest::SchemaReset`]
/// once the account runs. The obligation stays here until the listener claims
/// it under the reopen lock ([`Self::claim`]), not until the wake is sent, so a
/// superseded walk's handoff dispatched while the wake is queued can still see
/// a pending clear and join it ([`Self::adopt`]).
///
/// The reset count: on a paused decline the still-registered failing cursors
/// re-raise the directive after resume as well, and without a check one decline
/// would cost two complete resets, the second wiping the cursors and in-flight
/// backfill the first just established. `completed` counts resets whose clear
/// committed during this attachment and `parked_at` records it at the newest
/// decline; the listener compares them at EXECUTION, so a parked request queued
/// behind a poll's directive still sees the reset that directive ran, and only
/// establishes the owed scopes.
///
/// The incarnation. A decline made before any effect is an observation of the
/// incarnation it was raised against, and carries that account generation: a
/// replacement installed since owns its own verdict (its workers re-drive the
/// preserved cursors and raise the directive again if the fault persists, its
/// discovery establishes cursorless scopes), so the obligation is discarded at
/// claim, as every stale `SchemaIncompatible` is. An exhausted clear is
/// different: it already deleted the registry's cursors and left the rows, an
/// unfinished change to durable state that the replacement inherits, so it is
/// kept as `unfinished` (the reset count it exhausted at) and survives a
/// cutover. Only its scope map is dropped there, since the replacement may not
/// discover a scope the old incarnation owed; the clear then runs owing the
/// replacement's registered scopes, and its staged deferred walks see the
/// account fence and hand themselves off. Until the wake runs the replacement
/// may serve the surviving rows; the committed clear's destructive topology
/// marker then tells the consumer to rebuild. An `unfinished` clear is
/// discharged by any clear that commits after it.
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
    /// The incarnation `owed` was parked under; `Some` whenever `owed` is.
    generation: Option<crate::types::AccountGeneration>,
    /// Whether a task is parked waiting to wake the listener.
    task: bool,
    /// Account resets whose clear committed during this attachment.
    completed: ResetCount,
    /// `completed` as of the most recent `park` of `owed`.
    parked_at: ResetCount,
    /// `completed` when a clear that had already deleted the registry's
    /// cursors exhausted its budget. Live only while no clear has committed
    /// since (`completed` still equals it); see [`DeferredSchemaReset`].
    unfinished: Option<ResetCount>,
}

impl Default for ParkedReset {
    fn default() -> Self {
        Self {
            owed: None,
            generation: None,
            task: false,
            completed: ResetCount(0),
            parked_at: ResetCount(0),
            unfinished: None,
        }
    }
}

impl ParkedReset {
    /// Whether an exhausted clear is still owed: no clear committed since.
    fn unfinished_live(&self) -> bool {
        self.unfinished == Some(self.completed)
    }

    /// Whether a clear is pending for the `installed` incarnation: an
    /// observation of it parked after the last committed clear, or a live
    /// unfinished clear.
    fn clear_pending(&self, installed: crate::types::AccountGeneration) -> bool {
        self.unfinished_live()
            || (self.owed.is_some()
                && self.generation == Some(installed)
                && self.completed <= self.parked_at)
    }
}

/// What the listener does with a claimed [`DeferredSchemaReset`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ResetClaim {
    /// Nothing owed: no obligation, or an observation of a replaced
    /// incarnation.
    Nothing,
    /// Run the account clear, owing these scopes re-establishment.
    Clear(HashMap<CursorScope, crate::cursor::LifecycleEpoch>),
    /// A clear committed since the decline: establish these scopes only.
    Establish(HashMap<CursorScope, crate::cursor::LifecycleEpoch>),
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

    /// The state half of [`Self::park`].
    fn record(
        state: &mut ParkedReset,
        scopes: HashMap<CursorScope, crate::cursor::LifecycleEpoch>,
        generation: crate::types::AccountGeneration,
        started: bool,
    ) {
        if started {
            state.unfinished = Some(state.completed);
        }
        if state.generation != Some(generation) {
            state.owed = None;
        }
        Self::merge(state, scopes);
        state.generation = Some(generation);
        state.parked_at = state.completed;
    }

    /// How many account resets have committed during this attachment.
    pub(crate) fn completed(&self) -> ResetCount {
        self.guard().completed
    }

    /// Record that an account reset's clear committed.
    pub(crate) fn reset_completed(&self) {
        self.guard().completed.committed();
    }

    /// Drop one deleted or quarantined scope from the owed set. An
    /// optimisation only: both move the scope's lifecycle epoch, and the
    /// execution re-checks every owed scope's epoch.
    pub(crate) fn unpark_scope(&self, scope: &CursorScope) {
        if let Some(owed) = &mut self.guard().owed {
            owed.remove(scope);
        }
    }

    /// Record a declined reset: `scopes` owed by an observation of the
    /// `generation` incarnation, and, when `started`, a clear that already
    /// deleted the registry's cursors before exhausting. A map parked under
    /// another incarnation is replaced, not merged: that observation is
    /// stale. Spawns the waking task unless one is already parked. Called
    /// under the reopen lock.
    pub(crate) fn park(
        &self,
        scopes: HashMap<CursorScope, crate::cursor::LifecycleEpoch>,
        generation: crate::types::AccountGeneration,
        started: bool,
        control: SyncControl,
        shutdown: CancellationToken,
        reopen_tx: mpsc::Sender<SupervisorRequest>,
    ) {
        {
            let mut state = self.guard();
            Self::record(&mut state, scopes, generation, started);
            if state.task {
                return;
            }
            state.task = true;
        }
        let reset = self.clone();
        tokio::spawn(async move {
            let runs = control.wait_until_running(&shutdown).await;
            reset.guard().task = false;
            if runs {
                tokio::select! {
                    () = shutdown.cancelled() => {},
                    _ = reopen_tx.send(SupervisorRequest::SchemaReset) => {},
                }
            }
        });
    }

    /// Take the obligation for the `installed` incarnation. Called by the
    /// listener under the reopen lock. A live unfinished clear is left
    /// recorded: it is discharged only by a clear that commits, so a re-run
    /// declined again by a pause still owes it.
    pub(crate) fn claim(&self, installed: crate::types::AccountGeneration) -> ResetClaim {
        let mut state = self.guard();
        let clear = state.clear_pending(installed);
        let current = state.generation == Some(installed);
        let owed = state.owed.take();
        state.generation = None;
        match owed {
            Some(owed) if current && clear => ResetClaim::Clear(owed),
            Some(owed) if current => ResetClaim::Establish(owed),
            _ if state.unfinished_live() => ResetClaim::Clear(HashMap::new()),
            _ => ResetClaim::Nothing,
        }
    }

    /// Whether an account clear is pending for the `installed` incarnation,
    /// without joining it. Called under the reopen lock.
    pub(crate) fn clear_pending(&self, installed: crate::types::AccountGeneration) -> bool {
        self.guard().clear_pending(installed)
    }

    /// Join `scope` to a pending account clear for the `installed`
    /// incarnation, owed re-establishment at `epoch`; `false` when no clear is
    /// pending. A superseded walk's handoff joins the clear rather than run a
    /// scope restart that the clear, running later, would undo. Called under
    /// the reopen lock.
    pub(crate) fn adopt(
        &self,
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
        installed: crate::types::AccountGeneration,
    ) -> bool {
        let mut state = self.guard();
        if !state.clear_pending(installed) {
            return false;
        }
        if state.generation != Some(installed) {
            // Only a live unfinished clear reaches here: the stale map would
            // be dropped at claim anyway.
            state.owed = Some(HashMap::new());
            state.generation = Some(installed);
            state.parked_at = state.completed;
        }
        Self::merge(&mut state, HashMap::from([(scope, epoch)]));
        true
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
    fn a_purge_record_is_owed_only_at_its_epoch_and_until_discharged() {
        let repairs = DeferredScopeRepairs::new();
        let epoch = crate::cursor::LifecycleEpoch::for_test(3);
        repairs.record_purge(SCOPE, epoch, None);
        assert!(repairs.owes_purge(&SCOPE, epoch));
        repairs.discharge_purge(&SCOPE, epoch);
        assert!(!repairs.owes_purge(&SCOPE, epoch));
        repairs.record_purge(SCOPE, epoch, None);
        // A deletion or quarantine since makes it inert, and it is pruned.
        assert!(!repairs.owes_purge(&SCOPE, epoch.after_deletion()));
        assert!(!repairs.owes_purge(&SCOPE, epoch));
        repairs.record_purge(SCOPE, epoch, None);
        repairs.discharge_all_purges();
        assert!(!repairs.owes_purge(&SCOPE, epoch));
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

    const G0: crate::types::AccountGeneration = crate::types::AccountGeneration::for_test(0);
    const G1: crate::types::AccountGeneration = crate::types::AccountGeneration::for_test(1);
    const G2: crate::types::AccountGeneration = crate::types::AccountGeneration::for_test(2);

    fn owed(epoch: u64) -> HashMap<CursorScope, crate::cursor::LifecycleEpoch> {
        HashMap::from([(SCOPE, crate::cursor::LifecycleEpoch::for_test(epoch))])
    }

    fn record(
        reset: &DeferredSchemaReset,
        scopes: HashMap<CursorScope, crate::cursor::LifecycleEpoch>,
        generation: crate::types::AccountGeneration,
        started: bool,
    ) {
        DeferredSchemaReset::record(&mut reset.guard(), scopes, generation, started);
    }

    /// A schema observation declined under a pause before any effect belongs
    /// to its incarnation: once a replacement is installed it is discarded,
    /// not run as an account clear against the replacement.
    #[test]
    fn a_parked_observation_of_a_replaced_incarnation_is_discarded() {
        let reset = DeferredSchemaReset::default();
        record(&reset, owed(0), G0, false);
        assert_eq!(reset.claim(G1), ResetClaim::Nothing);
        record(&reset, owed(0), G1, false);
        assert_eq!(reset.claim(G1), ResetClaim::Clear(owed(0)));
        assert_eq!(reset.claim(G1), ResetClaim::Nothing);
    }

    /// A newer incarnation's decline replaces the stale map, never merges.
    #[test]
    fn a_park_under_a_new_incarnation_replaces_the_stale_map() {
        let reset = DeferredSchemaReset::default();
        record(
            &reset,
            HashMap::from([(
                CursorScope::Account,
                crate::cursor::LifecycleEpoch::for_test(0),
            )]),
            G0,
            false,
        );
        record(&reset, owed(1), G1, false);
        assert_eq!(reset.claim(G1), ResetClaim::Clear(owed(1)));
    }

    /// An exhausted clear already deleted the registry's cursors: it survives
    /// a cutover, without the old incarnation's scope map, until a clear
    /// commits. A re-run declined by a pause still owes it.
    #[test]
    fn an_unfinished_clear_survives_a_cutover_until_a_clear_commits() {
        let reset = DeferredSchemaReset::default();
        record(&reset, owed(0), G0, true);
        assert_eq!(reset.claim(G1), ResetClaim::Clear(HashMap::new()));
        // Declined again by a pause on the replacement.
        record(&reset, HashMap::new(), G1, false);
        assert_eq!(reset.claim(G2), ResetClaim::Clear(HashMap::new()));
        reset.reset_completed();
        assert_eq!(reset.claim(G2), ResetClaim::Nothing);
    }

    /// An unfinished clear discharged by a later committed one lends no
    /// authority to a newer observation merged after it: that observation
    /// keeps its own incarnation and is discarded after a replacement.
    #[test]
    fn a_discharged_unfinished_clear_lends_no_authority_to_a_later_park() {
        let reset = DeferredSchemaReset::default();
        record(&reset, owed(0), G0, true);
        reset.reset_completed();
        record(&reset, owed(0), G1, false);
        assert_eq!(reset.claim(G2), ResetClaim::Nothing);
    }

    /// A superseded walk joins a pending clear of the installed incarnation,
    /// including an unfinished one whose map a cutover made stale, and finds
    /// nothing to join once the clear committed.
    #[test]
    fn a_superseded_walk_joins_only_a_pending_clear() {
        let other = CursorScope::Account;
        let epoch = crate::cursor::LifecycleEpoch::for_test(0);
        let reset = DeferredSchemaReset::default();
        assert!(!reset.adopt(other.clone(), epoch, G0));
        record(&reset, owed(0), G0, false);
        assert!(
            !reset.adopt(other.clone(), epoch, G1),
            "a stale observation"
        );
        assert!(reset.adopt(other.clone(), epoch, G0));
        let mut both = owed(0);
        both.insert(other.clone(), epoch);
        assert_eq!(reset.claim(G0), ResetClaim::Clear(both));

        record(&reset, owed(0), G0, true);
        assert!(reset.adopt(other.clone(), epoch, G1));
        assert_eq!(
            reset.claim(G1),
            ResetClaim::Clear(HashMap::from([(other.clone(), epoch)]))
        );

        record(&reset, owed(0), G1, false);
        reset.reset_completed();
        assert!(!reset.adopt(other, epoch, G1), "the clear committed");
        assert_eq!(reset.claim(G1), ResetClaim::Establish(owed(0)));
    }
}

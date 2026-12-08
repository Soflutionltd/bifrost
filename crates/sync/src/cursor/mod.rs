//! Cursor registry, envelope versioning, and checkpoint store
//! plumbing.
//!
//! The cursor lifecycle:
//! 1. `establish_initial_cursor(scope)` produces either a `Ready` or
//!    `EstablishViaInventory` outcome.
//! 2. The engine persists the established cursor through the
//!    `CheckpointStore` trait.
//! 3. Multiplexer, backfill, and reconciler consult the
//!    `CursorRegistry` at every batch boundary; advance-checkpoints
//!    rewrite both the registry and the store atomically.

pub mod ack_token;
pub use ack_token::{AckKey, AckKeyring, decode_ack_token, encode_ack_token};
pub(crate) mod chain;
pub(crate) use chain::ChainPosition;
pub(crate) mod continuation;
pub mod coverage;
mod delivery_gap;
pub mod envelope;
mod establishment;
pub mod ledger;
pub mod ledger_envelope;
pub mod lineage;
pub(crate) mod retirements;
pub mod store;

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};
use tokio_util::sync::CancellationToken;

use bifrost_types::{ChangeCursor, CursorScope, MembershipScope};

pub use coverage::{
    AckToken, ClaimLookup, CoverageClaim, PendingCoverage, PublicationNumber, PublicationReceipt,
    ScopeFence, UndeliveredMark, WalkGeneration,
};
pub use envelope::{
    CursorEnvelope, ENGINE_VERSION, EnvelopeKind, MIN_MIGRATABLE, decode_envelope, encode_envelope,
};
pub(crate) use ledger::check_region_proof;
pub use ledger::{
    BarrierIncident, BarrierPolicy, DebtLedger, DischargeAudit, DischargeEvidence, EntryPolicy,
    EntryRevision, ErrorDigest, LedgerEntry, LineageBudget, Observation, OperatorId, ProofStatus,
    PurgeLane, RebaselineDemand, RebaselineReason, RebaselineTarget, RepairBinding,
    RepairCandidate, ReplacementProgress, ReplacementRefusal, UnixSeconds, discharge_fingerprint,
};
pub(crate) use ledger_envelope::decode_ledger_strict;
pub use ledger_envelope::{
    LEDGER_ENVELOPE_VERSION, MIN_MIGRATABLE_LEDGER, decode_ledger, encode_ledger,
};
pub use lineage::{LineageId, ScopeLineage};
pub use store::{
    AttachmentFence, ChangeLaneRead, ChangeRowIdentity, ChangeRowMetadata, CheckpointStore,
    CheckpointTransition, DynCheckpointStore, InMemoryCheckpointStore, LaneGeneration, LaneRead,
    LineageBegin, RetireExpect, RetirementOp, RowTag, ScopeGenerations,
};

/// In-memory cursor registry. Holds the latest known `ChangeCursor`
/// per `(account, scope)` pair plus a side index from `MembershipScope`
/// back to the cursor scopes that membership belongs to (push reconciler
/// uses the side index to enumerate `scopes_for_hint`).
#[derive(Debug, Default, Clone)]
struct RegistryState {
    cursors: HashMap<CursorScope, RegisteredCursor>,
    lost_continuity: HashSet<CursorScope>,
    membership_index: HashMap<MembershipScope, Vec<CursorScope>>,
    incarnations: HashMap<CursorScope, ScopeIncarnation>,
    /// Per-scope publication fence, advanced by deletion and public replacement.
    scope_generations: HashMap<CursorScope, ScopeDriveGeneration>,
    /// Scope lifetime shared by poll tasks and drives. Replacement keeps it.
    scope_cancels: HashMap<CursorScope, CancellationToken>,
    /// Replaced alongside the drive fence so a stalled drive releases its lease.
    drive_cancels: HashMap<CursorScope, CancellationToken>,
    /// A terminal verdict survives replacement of the scope's cursor.
    /// Users expect one terminal notification until a restart or reattach,
    /// even when later push hints arrive without any poll owner.
    parked: HashMap<CursorScope, DriveGeneration>,
    /// Earliest moment a scope's next drive may reach the wire, from a
    /// server hint its last failed drive carried (`pace_scope_for_drive`).
    /// Keyed like the cursor, so deleting the scope drops it and a
    /// re-established scope starts unpaced; a topology replacement that
    /// retains the scope keeps it, because the server's wait still stands.
    /// Both producers (poll and push) consult it before admission.
    retry_not_before: HashMap<CursorScope, tokio::time::Instant>,
    /// Cursor shapes of the CURRENT account model: every scope discovered or
    /// registered since the last topology replacement, which replaces it.
    /// Lifecycle creation maps a new membership through this, not through the
    /// live cursors, so a registry that momentarily holds no folder cursor
    /// (a cross-id rename of the last one, its replacement still queued)
    /// still knows the account is per-folder.
    model: ScopeShapes,
    /// Every shape seen during this attachment, across topology replacements,
    /// never shrunk. Lifecycle deletion maps through this: a deletion must
    /// reach a scope whose establishment is queued or parked even when no
    /// cursor of its shape is registered, and an establishment raised under an
    /// earlier model can still be outstanding after a reattach.
    reach: ScopeShapes,
    /// Live continuation certificates (`continuation`). Dropped with the
    /// scope; a cutover replaces the whole state, so none crosses one.
    validations: HashMap<CursorScope, continuation::Validations>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RegisteredCursor {
    pub(crate) cursor: ChangeCursor,
    pub(crate) lane_generation: Option<LaneGeneration>,
    /// Where this position sits in its row ancestry (`cursor::chain`). `None`
    /// for an install the engine cannot place (a caller's value-only put, a
    /// public register): publications descended from it carry no position
    /// and a saved acknowledgement of one never becomes durable after a
    /// restart.
    pub(crate) chain: Option<ChainPosition>,
    /// The provider classified this baseline as having lost continuity.
    /// Live advances retain the loss until a fresh baseline replaces it.
    /// The verdict travels through cutover, rechain and lease snapshots and
    /// participates in whole-entry comparisons. It prevents continuation
    /// certification and requests an authoritative scope repair.
    pub(crate) continuity_lost: bool,
}

pub(crate) use bifrost_types::ScopeShapes;

/// Topology replacement order, minted by the cursor registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct TopologyGeneration(u64);

/// Scope drive fence, independent of account topology replacement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ScopeDriveGeneration(u64);

impl ScopeDriveGeneration {
    fn advance(&mut self) {
        self.0 += 1;
    }
}

/// Registry membership identity. Cursor advancement preserves it; reinsertion
/// after deletion mints another one, even when the provider reuses the scope id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ScopeIncarnation(u64);

#[cfg(test)]
impl ScopeIncarnation {
    pub(crate) const fn for_test(value: u64) -> Self {
        Self(value)
    }
}

/// Scope lifecycle epoch. The cursor registry advances it on provider deletion
/// or quarantine to revoke owed establishment. Resets and account replacements
/// preserve that obligation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct LifecycleEpoch(u64);

impl LifecycleEpoch {
    /// The epoch of a scope never retired.
    pub(crate) const fn initial() -> Self {
        Self(0)
    }

    fn deleted(&mut self) {
        self.0 += 1;
    }

    #[cfg(test)]
    pub(crate) fn after_deletion(mut self) -> Self {
        self.deleted();
        self
    }

    #[cfg(test)]
    pub(crate) const fn for_test(value: u64) -> Self {
        Self(value)
    }
}

#[derive(Debug, Default)]
pub struct CursorRegistry {
    state: RwLock<RegistryState>,
    retirement_control: std::sync::OnceLock<crate::control::SyncControl>,
    /// Moved by retiring a scope: provider deletion and a quarantine
    /// (`disable_scope`), which retires the scope the same way, so parked and
    /// deferred obligations recorded before either are revoked. Drive
    /// generations also move on restart and reset, which must not revoke the
    /// repair obligation itself.
    lifecycle_epochs: std::sync::Mutex<HashMap<CursorScope, LifecycleEpoch>>,
    drive_leases: RwLock<HashMap<CursorScope, Arc<AsyncMutex<()>>>>,
    next_incarnation: AtomicU64,
    registry_generation: AtomicU64,
    /// Woken when a continuation certificate is recorded.
    continuation: tokio::sync::Notify,
    push_eligibility: tokio::sync::watch::Sender<()>,
}

pub struct ScopeDriveGuard {
    _guard: OwnedMutexGuard<()>,
    generation: DriveGeneration,
}

impl ScopeDriveGuard {
    #[must_use]
    pub fn registry_generation(&self) -> TopologyGeneration {
        self.generation.registry
    }

    /// The full fence this drive must publish under: the account-wide
    /// registry generation plus the scope's own drive counter.
    #[must_use]
    pub fn drive_generation(&self) -> DriveGeneration {
        self.generation
    }
}

/// The generation pair a drive publishes under.
///
/// `registry` moves when account topology is replaced wholesale;
/// `scope` moves when THIS scope is deleted or its cursor is replaced. Splitting them
/// keeps sibling drives independent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct DriveGeneration {
    pub registry: TopologyGeneration,
    pub scope: ScopeDriveGeneration,
}

impl DriveGeneration {
    /// Construct a fence pair. The type is `#[non_exhaustive]`, so this is how
    /// a consumer outside the crate names one for the public registry fences
    /// that take it (`publish_if_drive_generation`, `park_scope_for_drive`).
    /// The registry's own leases and snapshots issue current ones.
    #[must_use]
    pub fn new(registry: TopologyGeneration, scope: ScopeDriveGeneration) -> Self {
        Self { registry, scope }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PollOwnership(TopologyGeneration, ScopeIncarnation);

/// The registry held for one targeted topology cut
/// ([`CursorRegistry::cut_topology`]).
pub(crate) struct RegistryCut<'a> {
    registry: &'a CursorRegistry,
    state: &'a mut RegistryState,
}

impl RegistryCut<'_> {
    /// Move the epoch before the fence so an establishment that samples the
    /// fence and then checks its epoch either sees the deletion or loses its
    /// fence. Drop the cursor under the same registry lock as both changes.
    pub(crate) fn retire_deleted(
        &mut self,
        control: &crate::control::SyncControl,
        scope: &CursorScope,
    ) {
        self.registry.bump_lifecycle_epoch(scope);
        control.raise_scope_fence(scope);
        CursorRegistry::delete_locked(self.state, scope);
    }

    /// Retire `scope` as a provider deletion retires it, minus the fence
    /// (the caller raises it in the same cut): its lifecycle epoch moves,
    /// which revokes an establishment in flight, then its cursor, drive
    /// tokens and membership links go.
    pub(crate) fn retire(&mut self, scope: &CursorScope) {
        self.registry.bump_lifecycle_epoch(scope);
        CursorRegistry::delete_locked(self.state, scope);
    }
}

pub(crate) enum DriveOutcome<T> {
    Completed(T),
    Retired,
    Superseded,
}

impl CursorRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Insert only while `admit` holds, evaluated under the registry write lock.
    /// Lock order is registry then coverage, as for live drive publication.
    ///
    /// This is the establishment door, so a scope it makes live again leaves
    /// any change-row embargo a quarantine set on it
    /// (`SyncControl::condemn_change_exposure`): the folder is back in
    /// service with a position the engine accepted. Under the same lock as the
    /// cut, which raises the fence `admit` checks, so an establishment that
    /// lost its authority to the cut cannot lift the cut's embargo.
    pub(crate) fn put_if(&self, entry: RegisteredCursor, admit: impl FnOnce() -> bool) -> bool {
        let mut guard = self.state.write().expect("poisoned");
        if !admit() {
            return false;
        }
        let scope = entry.cursor.scope.clone();
        let newly_live = !guard.cursors.contains_key(&scope);
        self.put_locked(&mut guard, entry);
        if newly_live {
            self.lift_change_embargo(&scope);
        }
        true
    }

    fn lift_change_embargo(&self, scope: &CursorScope) {
        if let Some(control) = self.retirement_control.get() {
            control.lift_change_embargo(scope);
        }
    }

    /// Take `scope` out of service: bump its lifecycle epoch, condemn its
    /// change row's exposure (`SyncControl::condemn_change_exposure`, which
    /// also raises its fence) and drop its cursor, all under one registry
    /// write lock. One cut, so neither an establishment (`put_if` checks the
    /// fence under this lock) nor a live drive publication (which needs the
    /// drive generation the delete advances) lands between the condemnation
    /// and the delete. For provider lifecycle deletion, ingress retirement
    /// withdraws both lanes before `RegistryCut::retire_deleted`.
    pub(crate) fn retire_out_of_service(
        &self,
        scope: &CursorScope,
        control: &crate::control::SyncControl,
    ) {
        self.bind_retirement_control(control);
        let mut state = self.state.write().expect("poisoned");
        self.bump_lifecycle_epoch(scope);
        control.condemn_change_exposure(scope);
        Self::delete_locked(&mut state, scope);
        drop(state);
        self.prune_drive_leases();
    }

    /// Replace the row ancestry of `scope`'s entry with `replacement`, only
    /// while the entry is still `cursor` at `expected`: a live drive ending a
    /// chain after a publication that reached no numbered receiver
    /// (`cursor::chain`). Anything that moved the entry since wins.
    pub(crate) fn rechain_if(
        &self,
        scope: &CursorScope,
        cursor: &ChangeCursor,
        expected: Option<ChainPosition>,
        replacement: ChainPosition,
    ) {
        let mut guard = self.state.write().expect("poisoned");
        if let Some(entry) = guard.cursors.get_mut(scope)
            && &entry.cursor == cursor
            && entry.chain == expected
        {
            entry.chain = Some(replacement);
        }
    }

    /// Scope-retirement epoch (provider deletion or quarantine), independent
    /// of ordinary drive resets.
    pub(crate) fn lifecycle_epoch(&self, scope: &CursorScope) -> LifecycleEpoch {
        self.lifecycle_epochs
            .lock()
            .expect("poisoned")
            .get(scope)
            .copied()
            .unwrap_or(LifecycleEpoch(0))
    }

    /// Every scope's lifecycle epoch at once, for a caller that learns which
    /// scopes it needs only after a provider read. A scope absent from the
    /// map is at the initial epoch.
    pub(crate) fn lifecycle_epochs(&self) -> HashMap<CursorScope, LifecycleEpoch> {
        self.lifecycle_epochs.lock().expect("poisoned").clone()
    }

    pub(crate) fn bump_lifecycle_epoch(&self, scope: &CursorScope) {
        self.lifecycle_epochs
            .lock()
            .expect("poisoned")
            .entry(scope.clone())
            .or_insert(LifecycleEpoch(0))
            .deleted();
    }

    /// Run a synchronous post-install action while the scope is live in
    /// this epoch. The registry guard excludes account cutover, and the
    /// epoch guard orders the action against lifecycle retirement at ingress.
    pub(crate) fn with_live_scope(
        &self,
        scope: &CursorScope,
        epoch: LifecycleEpoch,
        action: impl FnOnce(),
    ) {
        let state = self.state.read().expect("poisoned");
        let epochs = self.lifecycle_epochs.lock().expect("poisoned");
        if state.cursors.contains_key(scope)
            && epochs.get(scope).copied().unwrap_or(LifecycleEpoch(0)) == epoch
        {
            action();
        }
    }

    /// Replace the latest cursor for a scope, returning false while its
    /// change lane has a pending or owed retirement.
    ///
    /// Every cursor reaching the registry has already had its outer envelope
    /// version validated at the seam that produced it - the changes and
    /// inventory drive loops, `fuse_inventory_done`, `run_establish`, and the
    /// attach path all map a mismatch to classified schema recovery, and the
    /// envelope decoder migrates and stamps whatever it reads off disk. So an
    /// unsupported version here is unreachable by construction.
    ///
    /// The check is a `debug_assert!` rather than an `assert!` deliberately:
    /// the value is authored by a protocol crate, and a wrong number in a
    /// third-party `Account` impl is a bad-cursor condition the engine already
    /// knows how to recover from at the seams. Aborting the process for it
    /// would trade a recoverable resync for an outage.
    pub fn put(&self, cursor: ChangeCursor) -> bool {
        self.replace_cursor(cursor, None)
    }

    /// [`Self::put`] carrying the change-lane generation `cursor` was read or
    /// established under, from the same read. A live drive stamps it onto the
    /// positions it publishes; a position published from a value-only entry
    /// carries no lane authority and is not made durable.
    pub fn put_with_generation(
        &self,
        cursor: ChangeCursor,
        lane_generation: LaneGeneration,
    ) -> bool {
        self.replace_cursor(cursor, Some(lane_generation))
    }

    pub(crate) fn bind_retirement_control(&self, control: &crate::control::SyncControl) {
        self.retirement_control.get_or_init(|| control.clone());
    }

    fn replace_cursor(
        &self,
        cursor: ChangeCursor,
        lane_generation: Option<LaneGeneration>,
    ) -> bool {
        let mut state = self.state.write().expect("poisoned");
        let Ok(_admission) = self.admit_replacement(&cursor.scope) else {
            return false;
        };
        self.replace_locked(&mut state, cursor, lane_generation);
        true
    }

    fn admit_replacement(
        &self,
        scope: &CursorScope,
    ) -> Result<Option<retirements::AdmittedLane<'_>>, crate::Error> {
        self.retirement_control
            .get()
            .map(|control| control.admit_cursor_replacement(scope))
            .transpose()
    }

    fn replace_locked(
        &self,
        state: &mut RegistryState,
        cursor: ChangeCursor,
        lane_generation: Option<LaneGeneration>,
    ) {
        let scope = cursor.scope.clone();
        state
            .scope_generations
            .entry(scope.clone())
            .or_insert(ScopeDriveGeneration(0))
            .advance();
        state.validations.remove(&scope);
        if let Some(cancel) = state.drive_cancels.get_mut(&scope) {
            std::mem::take(cancel).cancel();
        }
        // A value-only replacement has no chain, so it keys no continuation
        // and the verdict is never read for it.
        self.put_locked(
            state,
            RegisteredCursor {
                cursor,
                lane_generation,
                chain: None,
                continuity_lost: false,
            },
        );
    }

    pub(crate) fn put_registered(&self, registered: RegisteredCursor) {
        let mut guard = self.state.write().expect("poisoned");
        self.put_locked(&mut guard, registered);
    }

    fn put_locked(&self, guard: &mut RegistryState, entry: RegisteredCursor) {
        let cursor = &entry.cursor;
        debug_assert!(
            cursor.validate_envelope().is_ok(),
            "CursorRegistry received an unsupported ChangeCursor envelope version"
        );
        guard.model.record(&cursor.scope);
        guard.reach.record(&cursor.scope);
        let newly_live = !guard.cursors.contains_key(&cursor.scope);
        if newly_live {
            let incarnation =
                ScopeIncarnation(self.next_incarnation.fetch_add(1, Ordering::Relaxed));
            guard.incarnations.insert(cursor.scope.clone(), incarnation);
            // Same branch, same lock: a fresh incarnation gets a fresh,
            // uncancelled token. Minting it anywhere else would let an
            // incarnation inherit a token some earlier `delete` already fired.
            guard
                .scope_cancels
                .insert(cursor.scope.clone(), CancellationToken::new());
            guard
                .drive_cancels
                .insert(cursor.scope.clone(), CancellationToken::new());
        }
        if entry.continuity_lost {
            guard.validations.remove(&cursor.scope);
            if guard.lost_continuity.insert(cursor.scope.clone()) {
                self.continuation.notify_waiters();
            }
        } else {
            guard.lost_continuity.remove(&cursor.scope);
        }
        guard.cursors.insert(cursor.scope.clone(), entry);
        if newly_live {
            // A folder that starts syncing should regain live updates.
            self.wake_push_eligibility();
        }
    }

    pub(crate) fn wake_push_eligibility(&self) {
        self.push_eligibility.send_replace(());
    }

    pub(crate) fn watch_push_eligibility(&self) -> tokio::sync::watch::Receiver<()> {
        self.push_eligibility.subscribe()
    }

    pub(crate) fn push_incarnation(&self, scope: &CursorScope) -> Option<ScopeIncarnation> {
        let state = self.state.read().expect("poisoned");
        if state.parked.contains_key(scope) {
            return None;
        }
        state.incarnations.get(scope).copied()
    }

    /// Record the scopes an account's discovery advertised as shapes of the
    /// current model, whether or not each one ends up with a cursor (a scope
    /// deferred to inventory, or one whose establishment failed, has none).
    pub(crate) fn note_discovered(&self, scopes: &[CursorScope]) {
        let mut guard = self.state.write().expect("poisoned");
        for scope in scopes {
            guard.model.record(scope);
            guard.reach.record(scope);
        }
    }

    /// Shapes of the current account model; see `RegistryState::model`.
    pub(crate) fn model_shapes(&self) -> ScopeShapes {
        self.state.read().expect("poisoned").model.clone()
    }

    /// Every shape seen this attachment; see `RegistryState::reach`.
    pub(crate) fn reach_shapes(&self) -> ScopeShapes {
        self.state.read().expect("poisoned").reach.clone()
    }

    /// Publish while the account topology generation is current. An install
    /// replaces the cursor and advances the scope's drive fence. The callback
    /// runs only after checking topology and, for an install, lane admission.
    pub fn publish_if_generation<R>(
        &self,
        cursor: Option<ChangeCursor>,
        generation: TopologyGeneration,
        publish: impl FnOnce() -> R,
    ) -> Option<R> {
        let mut guard = self.state.write().expect("poisoned");
        if TopologyGeneration(self.registry_generation.load(Ordering::SeqCst)) != generation {
            return None;
        }
        let _admission = match &cursor {
            Some(cursor) => self.admit_replacement(&cursor.scope).ok()?,
            None => None,
        };
        let result = publish();
        if let Some(cursor) = cursor {
            self.replace_locked(&mut guard, cursor, None);
        }
        Some(result)
    }

    /// Drop the cursor for a scope and any membership index entries
    /// that referenced it. Used by `ScopeLifecycle::Deleted` and by
    /// the engine's `EngineDirective::RestartScope` recovery path.
    pub fn delete(&self, scope: &CursorScope) {
        let mut state = self.state.write().expect("poisoned");
        Self::delete_locked(&mut state, scope);
        drop(state);
        self.prune_drive_leases();
    }

    /// Consume a failed drive's entry and register retirement in one cut.
    pub(crate) fn retire_for_restart(
        &self,
        scope: &CursorScope,
        expected: Option<DriveGeneration>,
        control: &crate::control::SyncControl,
    ) -> Option<Option<crate::RetirementOp>> {
        let mut state = self.state.write().expect("poisoned");
        if expected.is_some_and(|generation| {
            !state.cursors.contains_key(scope)
                || self.drive_generation_locked(&state, scope) != generation
        }) {
            return None;
        }
        let reserved = control.reserve_classified_restart(scope, || {
            Self::delete_locked(&mut state, scope);
        });
        drop(state);
        self.prune_drive_leases();
        Some(reserved)
    }

    /// Run a targeted topology cut under the registry write lock (registry,
    /// then delivery, the cutover's order). The cut retires the scopes it
    /// proves absent through [`RegistryCut::retire`] without releasing the
    /// lock, so no drive or establishment pairs a retired scope with the new
    /// discovery. The topology generation does not move: every surviving
    /// scope's continuation and every End already delivered stays valid.
    pub(crate) fn cut_topology<R>(&self, cut: impl FnOnce(&mut RegistryCut<'_>) -> R) -> R {
        let mut state = self.state.write().expect("poisoned");
        let result = cut(&mut RegistryCut {
            registry: self,
            state: &mut state,
        });
        drop(state);
        self.prune_drive_leases();
        result
    }

    fn delete_locked(state: &mut RegistryState, scope: &CursorScope) {
        state.parked.remove(scope);
        state.retry_not_before.remove(scope);
        state.validations.remove(scope);
        state.cursors.remove(scope);
        state.lost_continuity.remove(scope);
        state.incarnations.remove(scope);
        for entry in state.membership_index.values_mut() {
            entry.retain(|s| s != scope);
        }
        state
            .membership_index
            .retain(|_, scopes| !scopes.is_empty());
        // Fence any drive already in flight for THIS scope: its
        // publication is refused, and a later incarnation starts from a
        // generation it cannot match. Sibling scopes are untouched.
        state
            .scope_generations
            .entry(scope.clone())
            .or_insert(ScopeDriveGeneration(0))
            .advance();
        // ...and END any drive already in flight for THIS scope. The fence
        // above only refuses the publication; a drive parked on a provider
        // stream that never yields would otherwise hold the lease forever and
        // the next incarnation would never acquire it. Removing the token in
        // the same breath keeps "cursor present" and "token present" the same
        // fact, so a drive entering afterwards finds no cursor and never
        // starts.
        if let Some(cancel) = state.scope_cancels.remove(scope) {
            cancel.cancel();
        }
        if let Some(cancel) = state.drive_cancels.remove(scope) {
            cancel.cancel();
        }
    }

    fn prune_drive_leases(&self) {
        // The lease entry deliberately SURVIVES the delete. Removing it
        // would let a re-established scope mint a second, different
        // mutex and drive the same scope concurrently with a drive still
        // running against the old one - the generation fence stops the
        // stale publication, but not the concurrent protocol stream, and
        // exclusive drive is the documented invariant. Entries no drive
        // holds are pruned instead, which is safe precisely because a
        // held lease keeps a second `Arc` alive and `claim_drive` clones
        // it under this same write lock.
        let mut leases = self.drive_leases.write().expect("poisoned");
        leases.retain(|_, lease| Arc::strong_count(lease) > 1);
    }

    /// Read a snapshot of the cursor for a scope.
    #[must_use]
    pub fn snapshot(&self, scope: &CursorScope) -> Option<ChangeCursor> {
        self.snapshot_registered(scope).map(|entry| entry.cursor)
    }

    pub(crate) fn snapshot_registered(&self, scope: &CursorScope) -> Option<RegisteredCursor> {
        self.state
            .read()
            .expect("poisoned")
            .cursors
            .get(scope)
            .cloned()
    }

    /// Register a membership -> cursor-scope edge. Called when the
    /// engine discovers that a specific membership is covered by one
    /// or more cursor scopes (e.g. a JMAP mailbox is covered by the
    /// `Type(Email)` cursor and any `Query` cursor with that mailbox
    /// as filter).
    pub fn link_membership(&self, membership: MembershipScope, scope: CursorScope) {
        let mut guard = self.state.write().expect("poisoned");
        let entry = guard
            .membership_index
            .entry(membership.canonical())
            .or_default();
        if !entry.contains(&scope) {
            entry.push(scope);
        }
    }

    /// The current topology generation, sampled together with `f` under the
    /// registry read lock. A reattach swaps its account handle under the
    /// write lock in the same cut that advances the generation
    /// (`replace_topology_committing`), so an account handle loaded in `f`
    /// is the one this generation belongs to.
    pub(crate) fn topology_generation_with<R>(
        &self,
        f: impl FnOnce() -> R,
    ) -> (TopologyGeneration, R) {
        let _guard = self.state.read().expect("poisoned");
        (
            TopologyGeneration(self.registry_generation.load(Ordering::SeqCst)),
            f(),
        )
    }

    /// Link a batch of discovered membership edges, each naming the scope
    /// incarnation it was computed against, in one cut under the write lock.
    ///
    /// Answers `false`, linking nothing, when the topology generation is no
    /// longer `generation`: the edges came from an account a cutover has
    /// replaced, and the new topology runs its own refresh. An edge whose
    /// scope is gone, or was deleted and re-established since the snapshot
    /// (another incarnation), is skipped: `delete_locked` removed that
    /// scope's edges, and relinking would route hints and lifecycle deletion
    /// to a scope that no longer exists, or to a new incarnation on the
    /// strength of a discovery made against the old one.
    pub(crate) fn link_memberships_if(
        &self,
        generation: TopologyGeneration,
        edges: Vec<(MembershipScope, CursorScope, ScopeIncarnation)>,
    ) -> bool {
        let mut guard = self.state.write().expect("poisoned");
        if TopologyGeneration(self.registry_generation.load(Ordering::SeqCst)) != generation {
            return false;
        }
        for (membership, scope, incarnation) in edges {
            if guard.incarnations.get(&scope) != Some(&incarnation)
                || !guard.cursors.contains_key(&scope)
            {
                continue;
            }
            let entry = guard
                .membership_index
                .entry(membership.canonical())
                .or_default();
            if !entry.contains(&scope) {
                entry.push(scope);
            }
        }
        true
    }

    /// Enumerate the cursor scopes covering a membership.
    #[must_use]
    pub fn scopes_for_membership(&self, membership: &MembershipScope) -> Vec<CursorScope> {
        let guard = self.state.read().expect("poisoned");
        guard
            .membership_index
            .get(&membership.canonical())
            .cloned()
            .unwrap_or_default()
    }

    /// Enumerate every known cursor scope. Used by the reconciler on
    /// `HintPayload::Unknown`.
    #[must_use]
    pub fn all_scopes(&self) -> Vec<CursorScope> {
        let guard = self.state.read().expect("poisoned");
        guard.cursors.keys().cloned().collect()
    }

    pub(crate) fn has_lost_continuity(&self) -> bool {
        !self
            .state
            .read()
            .expect("poisoned")
            .lost_continuity
            .is_empty()
    }

    pub(crate) fn scopes_with_lost_continuity(&self) -> Vec<CursorScope> {
        self.state
            .read()
            .expect("poisoned")
            .lost_continuity
            .iter()
            .cloned()
            .collect()
    }

    /// Enumerate scope identities together with the incarnation assigned
    /// when each scope entered the registry. Cursor advancement preserves
    /// the value; delete plus re-establish receives a new one.
    ///
    /// Enumeration walks `cursors`, not `incarnations`, so a scope can
    /// never be reported here without a live cursor: the backfill
    /// orchestrator drives its rescan off this list and would otherwise
    /// plan a walk for a scope the registry has already dropped. The
    /// incarnation map is an annotation on `cursors`, and that
    /// direction of dependency is what keeps the two from drifting.
    #[must_use]
    pub fn all_scope_incarnations(&self) -> Vec<(CursorScope, ScopeIncarnation)> {
        let guard = self.state.read().expect("poisoned");
        guard
            .cursors
            .keys()
            .map(|scope| {
                let incarnation = guard.incarnations.get(scope).copied();
                debug_assert!(
                    incarnation.is_some(),
                    "every registered cursor carries an incarnation"
                );
                (scope.clone(), incarnation.unwrap_or(ScopeIncarnation(0)))
            })
            .collect()
    }

    /// Atomically replace cursor membership topology from a fully-discovered
    /// staging registry while overlaying the latest live cursor for every
    /// retained scope. Account reopen builds the replacement off to the side;
    /// workers see neither a half-refreshed index nor an older staged cursor.
    pub fn replace_topology_preserving_cursors(&self, replacement: &Self) {
        self.replace_topology_admitting(replacement, |_, _| true);
    }

    /// [`Self::replace_topology_preserving_cursors`], keeping a staged cursor
    /// only while `admit(scope, live_has_cursor)` holds, evaluated under the
    /// live registry's write lock. Answers the scopes it refused, whose
    /// staged cursor, incarnation and membership edges are dropped.
    ///
    /// The lock is the point: `RegistryCut::retire_deleted` bumps the lifecycle
    /// epoch, raises the fence, and only then deletes under this same lock.
    /// A check made here either sees the retirement, or the retirement's
    /// delete runs after this install and removes what it installed. A check
    /// made before the swap could pass and then reinstall a cursor the
    /// retirement had already deleted, for a worker to drive meanwhile.
    pub(crate) fn replace_topology_admitting(
        &self,
        replacement: &Self,
        admit: impl Fn(&CursorScope, bool) -> bool,
    ) -> Vec<CursorScope> {
        self.replace_topology_committing(replacement, admit, |_| {})
    }

    /// [`Self::replace_topology_admitting`], running `commit` after the swap
    /// and the drive-generation bump, still under the write lock, with the
    /// refused scopes. A reattach swaps its account handle and publishes the
    /// cutover's Topology marker there: a drive admitted before the bump
    /// cannot pair the replacement account with the retired registry, and
    /// one admitted after it cannot publish ahead of the marker.
    pub(crate) fn replace_topology_committing(
        &self,
        replacement: &Self,
        admit: impl Fn(&CursorScope, bool) -> bool,
        commit: impl FnOnce(&[CursorScope]),
    ) -> Vec<CursorScope> {
        let mut replacement = replacement.state.read().expect("poisoned").clone();
        let mut current = self.state.write().expect("poisoned");
        let mut refused = Vec::new();
        replacement.cursors.retain(|scope, _| {
            let keep = admit(scope, current.cursors.contains_key(scope));
            if !keep {
                refused.push(scope.clone());
            }
            keep
        });
        for scope in &refused {
            replacement.incarnations.remove(scope);
            replacement.scope_cancels.remove(scope);
            replacement.drive_cancels.remove(scope);
            for entry in replacement.membership_index.values_mut() {
                entry.retain(|s| s != scope);
            }
        }
        if !refused.is_empty() {
            replacement
                .membership_index
                .retain(|_, scopes| !scopes.is_empty());
        }
        for (scope, cursor) in &current.cursors {
            if replacement.cursors.contains_key(scope) {
                replacement.cursors.insert(scope.clone(), cursor.clone());
            }
        }
        self.registry_generation.fetch_add(1, Ordering::SeqCst);
        // A scope the replacement does not carry is gone exactly as if
        // `delete` had run, so its in-flight drive has to end for the same
        // reason: nothing will ever consume its result, and it is sitting on
        // the scope lease. An unparked RETAINED scope keeps its token, because
        // it keeps its existing incarnation - the staging registry minted its
        // own tokens under `put`, and adopting those would hand a live scope a
        // token no delete path holds a handle to.
        for (scope, cancel) in &current.scope_cancels {
            if !replacement.cursors.contains_key(scope) {
                cancel.cancel();
            }
        }
        // Every old drive loses the topology fence, including retained scopes.
        for cancel in current.drive_cancels.values() {
            cancel.cancel();
        }
        for scope in replacement.cursors.keys() {
            replacement
                .drive_cancels
                .insert(scope.clone(), CancellationToken::new());
            let incarnation = current.incarnations.get(scope).copied().unwrap_or_else(|| {
                ScopeIncarnation(self.next_incarnation.fetch_add(1, Ordering::Relaxed))
            });
            replacement.incarnations.insert(scope.clone(), incarnation);
            // A terminal park cancelled the lifetime token. The new topology
            // revives the scope without changing its incarnation.
            let cancel = if current.parked.contains_key(scope) {
                CancellationToken::new()
            } else {
                current
                    .scope_cancels
                    .get(scope)
                    .cloned()
                    .unwrap_or_default()
            };
            replacement.scope_cancels.insert(scope.clone(), cancel);
        }
        // The replacement's model is the account model from here on; deletion
        // reach keeps every shape seen before it, merged under this write lock
        // so a shape recorded on the live registry while the replacement was
        // staged is not lost.
        // Drive fences belong to the live registry, including deleted scopes:
        // reintroducing a scope must never roll its drive counter backwards.
        // The registry-wide bump fences this cutover independently.
        replacement
            .scope_generations
            .clone_from(&current.scope_generations);
        replacement.reach.merge(&current.reach);
        // A retained scope keeps the server's requested wait; a dropped one
        // takes nothing with it.
        replacement.retry_not_before = current
            .retry_not_before
            .iter()
            .filter(|(scope, _)| replacement.cursors.contains_key(*scope))
            .map(|(scope, until)| (scope.clone(), *until))
            .collect();
        // Terminal verdicts from either registry describe an older account.
        replacement.parked.clear();
        replacement.lost_continuity = replacement
            .cursors
            .iter()
            .filter(|(_, entry)| entry.continuity_lost)
            .map(|(scope, _)| scope.clone())
            .collect();
        // A scope this swap makes live is established by the reattach that
        // admitted it, so it leaves any change-row embargo, as `put_if` does.
        // A scope the swap drops is condemned by `commit` where its tail
        // disables it; the two sets are disjoint.
        let installed: Vec<CursorScope> = replacement
            .cursors
            .keys()
            .filter(|scope| !current.cursors.contains_key(*scope))
            .cloned()
            .collect();
        *current = replacement;
        for scope in &installed {
            self.lift_change_embargo(scope);
        }
        commit(&refused);
        if !current.lost_continuity.is_empty() {
            self.continuation.notify_waiters();
        }
        drop(current);
        refused
    }

    /// Claim exclusive ownership of a scope's change cursor drive.
    /// Polling and push reconciliation use the same lease, so no two
    /// producers can start from and advance one scope concurrently.
    ///
    /// Published and working, but NOT the door a drive path may use:
    /// [`CursorRegistry::with_drive`] is, because it bounds the lease to the
    /// drive itself. Both call sites here once held a bare claim across a whole
    /// poll iteration, which made a push invalidation wait out up to `poll_max`
    /// of idle sleep - push was then strictly no better than polling. Do not
    /// reintroduce a bare claim in a drive path; this stays only because
    /// removing a published item is not this crate's call.
    pub async fn claim_drive(&self, scope: &CursorScope) -> ScopeDriveGuard {
        let guard = self.lock_drive(scope).await;
        ScopeDriveGuard {
            _guard: guard,
            generation: self.drive_generation(scope),
        }
    }

    async fn lock_drive(&self, scope: &CursorScope) -> OwnedMutexGuard<()> {
        let lease = {
            let mut leases = self.drive_leases.write().expect("poisoned");
            Arc::clone(
                leases
                    .entry(scope.clone())
                    .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
            )
        };
        lease.lock_owned().await
    }

    /// The scope's lifetime token: cancelled on deletion, terminal parking
    /// or a topology replacement that drops the scope. A topology replacement
    /// revives retained parked scopes with fresh tokens.
    ///
    /// `None` means no registered cursor. A cancelled token can also describe a
    /// retained, terminally parked cursor. Use [`CursorRegistry::with_drive`]
    /// for a drive bounded by this token and serialized against other drives.
    #[must_use]
    pub fn scope_cancel(&self, scope: &CursorScope) -> Option<CancellationToken> {
        let state = self.state.read().expect("poisoned");
        state.scope_cancels.get(scope).cloned()
    }

    pub(crate) fn poll_registration(
        &self,
        scope: &CursorScope,
    ) -> Option<(PollOwnership, CancellationToken)> {
        let state = self.state.read().expect("poisoned");
        Some((
            PollOwnership(
                TopologyGeneration(self.registry_generation.load(Ordering::SeqCst)),
                *state.incarnations.get(scope)?,
            ),
            state.scope_cancels.get(scope)?.clone(),
        ))
    }

    pub(crate) fn poll_is_current(&self, scope: &CursorScope, owner: PollOwnership) -> bool {
        self.poll_registration(scope)
            .is_some_and(|(current, token)| owner == current && !token.is_cancelled())
    }

    /// Cursor identity and delete/replace fence from the same registry read.
    pub(crate) fn scope_registration(
        &self,
        scope: &CursorScope,
    ) -> (Option<ScopeIncarnation>, ScopeDriveGeneration) {
        let state = self.state.read().expect("poisoned");
        (
            state.incarnations.get(scope).copied(),
            self.drive_generation_locked(&state, scope).scope,
        )
    }

    /// Current fence pair for a scope.
    #[must_use]
    pub fn drive_generation(&self, scope: &CursorScope) -> DriveGeneration {
        let state = self.state.read().expect("poisoned");
        self.drive_generation_locked(&state, scope)
    }

    fn drive_generation_locked(
        &self,
        state: &RegistryState,
        scope: &CursorScope,
    ) -> DriveGeneration {
        DriveGeneration {
            registry: TopologyGeneration(self.registry_generation.load(Ordering::SeqCst)),
            scope: state
                .scope_generations
                .get(scope)
                .copied()
                .unwrap_or(ScopeDriveGeneration(0)),
        }
    }

    /// Park this scope only if the failing drive still owns its incarnation.
    /// A late terminal result must not disable a restarted scope. Cancellation
    /// stops any drive or poll still using this incarnation's token; the cursor
    /// remains available for inspection and a later topology replacement.
    pub fn park_scope_for_drive(&self, scope: &CursorScope, generation: DriveGeneration) -> bool {
        let mut state = self.state.write().expect("poisoned");
        if !state.cursors.contains_key(scope)
            || self.drive_generation_locked(&state, scope) != generation
        {
            return false;
        }
        state.parked.insert(scope.clone(), generation);
        if let Some(cancel) = state.scope_cancels.get(scope) {
            cancel.cancel();
        }
        true
    }

    /// Record that this scope must not reach the wire again before `until`,
    /// a server hint its failed drive carried. Called by the failing drive
    /// while it still holds the scope lease, so the other producer, queued
    /// on that lease, finds the wait already published. Ignored unless the
    /// drive still owns the scope's current fence (a late result must not
    /// pace a re-established scope); an earlier deadline never shortens a
    /// later one.
    pub(crate) fn pace_scope_for_drive(
        &self,
        scope: &CursorScope,
        generation: DriveGeneration,
        until: tokio::time::Instant,
    ) -> bool {
        let mut state = self.state.write().expect("poisoned");
        if !state.cursors.contains_key(scope)
            || self.drive_generation_locked(&state, scope) != generation
        {
            return false;
        }
        let entry = state.retry_not_before.entry(scope.clone()).or_insert(until);
        *entry = (*entry).max(until);
        true
    }

    /// The pending server-requested wait for this scope, if one has not yet
    /// elapsed. Every drive path checks it before admission.
    #[must_use]
    pub(crate) fn scope_retry_not_before(
        &self,
        scope: &CursorScope,
    ) -> Option<tokio::time::Instant> {
        let now = tokio::time::Instant::now();
        self.state
            .read()
            .expect("poisoned")
            .retry_not_before
            .get(scope)
            .copied()
            .filter(|until| *until > now)
    }

    /// Whether this scope is terminally parked.
    #[must_use]
    pub fn scope_is_parked(&self, scope: &CursorScope) -> bool {
        self.state
            .read()
            .expect("poisoned")
            .parked
            .contains_key(scope)
    }

    /// Publish one drive result while BOTH its account generation and
    /// its scope generation are still current.
    ///
    /// This is the form every drive path uses.
    /// [`CursorRegistry::publish_if_generation`] remains
    /// available for callers publishing a replacement under the account-wide
    /// fence. Use this method to advance a cursor as part of a drive.
    pub fn publish_if_drive_generation<R>(
        &self,
        cursor: Option<ChangeCursor>,
        scope: &CursorScope,
        generation: DriveGeneration,
        publish: impl FnOnce() -> R,
    ) -> Option<R> {
        let mut guard = self.state.write().expect("poisoned");
        if self.drive_generation_locked(&guard, scope) != generation {
            return None;
        }
        // An install through this public door is a replacement of the entry:
        // it must name the scope whose generation was checked, and it is
        // refused while that scope's change lane retires or owes retirement.
        let _admission = match &cursor {
            Some(cursor) => {
                if &cursor.scope != scope {
                    return None;
                }
                self.admit_replacement(&cursor.scope).ok()?
            }
            None => None,
        };
        let result = publish();
        if let Some(cursor) = cursor {
            self.put_locked(
                &mut guard,
                RegisteredCursor {
                    cursor,
                    lane_generation: None,
                    chain: None,
                    continuity_lost: false,
                },
            );
        }
        Some(result)
    }

    /// [`Self::publish_if_drive_generation`] for a publication that can itself
    /// be refused: `publish` answers `None` when it sent nothing, and then the
    /// output cursor is NOT installed. Installing the position of a batch no
    /// consumer was sent would skip its changes.
    ///
    /// `gap` answers, for the published result, whether changes reached no
    /// numbered receiver. A gap drops the scope's continuation certificates in the same registry
    /// critical section as the install, so no reader sees the old chain still
    /// certified between the install and the chain restart that follows it
    /// (`cursor::continuation`).
    pub(crate) fn publish_if_drive_generation_gated<R>(
        &self,
        mut cursor: Option<RegisteredCursor>,
        scope: &CursorScope,
        generation: DriveGeneration,
        publish: impl FnOnce() -> Option<R>,
        gap: impl FnOnce(&R) -> bool,
    ) -> Option<Option<R>> {
        let mut guard = self.state.write().expect("poisoned");
        if self.drive_generation_locked(&guard, scope) != generation {
            return None;
        }
        let result = publish();
        if let Some(published) = &result {
            // A later poll can recover the ability to track new changes,
            // but it cannot prove what the consumer missed during the loss.
            // Keep the loss on this live continuation until a fresh baseline
            // replaces it, even while the writer is busy clearing the parent.
            if let Some(next) = &mut cursor {
                next.continuity_lost |= guard
                    .cursors
                    .get(scope)
                    .is_some_and(|prior| prior.continuity_lost);
            }
            if gap(published) {
                guard.validations.remove(scope);
            }
            if let Some(cursor) = cursor {
                self.put_locked(&mut guard, cursor);
            }
        }
        Some(result)
    }

    /// Run exactly one change-stream drive while holding the scope lease.
    ///
    /// The callback receives the cursor snapshot and registry generation
    /// captured under the lease. The lease is released before this method
    /// returns, so callers cannot accidentally retain it across recovery,
    /// channel backpressure, or cadence sleeps. A poll loop that held the
    /// lease over its whole iteration made a push reconcile wait out the
    /// cadence sleep and every recovery backoff before it could touch the
    /// scope at all.
    ///
    /// The contract that buys is narrow and must not be widened back:
    /// **only the drive is serialized**. Anything that reads the drive's
    /// effect - the cursor it installed, above all - has to be measured
    /// inside this callback, because the reconciler (or the poll loop) may
    /// start its own drive on this scope the instant the future returns.
    /// The generation fence is what protects the durable side:
    /// `publish_if_drive_generation` refuses a publication whose registry OR
    /// scope generation has moved past the one captured here, and a deleted
    /// scope makes the next `with_drive` yield `None` rather than driving a
    /// cursor nobody owns. The lease entry itself survives a delete, so a
    /// re-established scope still waits for this drive to finish.
    ///
    /// The drive is also raced against the scope's liveness token, so a delete
    /// landing MID-DRIVE ends it instead of waiting for a provider stream that
    /// may never yield again. That is the difference between "the replacement
    /// incarnation starts" and "the replacement incarnation blocks on
    /// `claim_drive` for the life of the process": the fence alone rejects the
    /// dead drive's result but leaves it holding the lease.
    ///
    /// `None` means the scope is absent or parked, or that retirement or
    /// replacement cut the drive short. A later call can drive a replacement.
    /// Parking retains the cursor for inspection until restart or topology change.
    pub async fn with_drive<T, F, Fut>(&self, scope: &CursorScope, drive: F) -> Option<T>
    where
        F: FnOnce(ChangeCursor, DriveGeneration) -> Fut,
        Fut: Future<Output = T>,
    {
        match self
            .with_drive_entry(scope, |entry, generation| drive(entry.cursor, generation))
            .await
        {
            DriveOutcome::Completed(value) => Some(value),
            DriveOutcome::Retired | DriveOutcome::Superseded => None,
        }
    }

    /// [`Self::with_drive`] handing the whole registered entry the lease
    /// captured, so a drive extends the row ancestry of exactly the entry it
    /// started from (`cursor::chain`) rather than one it looks up again.
    pub(crate) async fn with_drive_entry<T, F, Fut>(
        &self,
        scope: &CursorScope,
        drive: F,
    ) -> DriveOutcome<T>
    where
        F: FnOnce(RegisteredCursor, DriveGeneration) -> Fut,
        Fut: Future<Output = T>,
    {
        let _lease = self.lock_drive(scope).await;
        // Sample the entry and all its fences together: a replacement can
        // land after lease admission, before this snapshot.
        let (cursor, generation, scope_cancel, drive_cancel) = {
            let state = self.state.read().expect("poisoned");
            if state.parked.contains_key(scope) {
                return DriveOutcome::Retired;
            }
            let Some(cursor) = state.cursors.get(scope).cloned() else {
                return DriveOutcome::Retired;
            };
            (
                cursor,
                self.drive_generation_locked(&state, scope),
                state.scope_cancels[scope].clone(),
                state.drive_cancels[scope].clone(),
            )
        };
        tokio::select! {
            biased;
            () = scope_cancel.cancelled() => DriveOutcome::Retired,
            () = drive_cancel.cancelled() => DriveOutcome::Superseded,
            driven = async { drive(cursor, generation).await } => DriveOutcome::Completed(driven),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bifrost_types::{
        ChangeCursor, CursorScope, MailboxId, MembershipScope, ObjectType, OpaqueChangeState,
        ProtocolKind,
    };
    use tokio::sync::oneshot;

    use super::CursorRegistry;

    fn cursor(scope: CursorScope, state: &[u8]) -> ChangeCursor {
        ChangeCursor {
            scope,
            server_state: OpaqueChangeState {
                protocol: ProtocolKind::Jmap,
                envelope_version: bifrost_types::PayloadVersion::new(1),
                bytes: state.to_vec(),
            },
            advanced_through: None,
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(1),
        }
    }

    #[test]
    fn terminal_park_is_revived_only_by_its_own_fence_change() {
        for replace_account in [false, true] {
            let registry = CursorRegistry::new();
            let scope = CursorScope::Account;
            let sibling = CursorScope::Type(ObjectType::Email);
            registry.put(cursor(scope.clone(), b"initial"));
            registry.put(cursor(sibling.clone(), b"sibling"));
            let generation = registry.drive_generation(&scope);
            let incarnation = registry.all_scope_incarnations();
            let token = registry.scope_cancel(&scope).expect("live token");
            let hold = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
            assert!(registry.pace_scope_for_drive(&scope, generation, hold));
            assert!(registry.park_scope_for_drive(&scope, generation));
            assert!(registry.scope_is_parked(&scope));
            assert!(token.is_cancelled());
            assert!(!registry.scope_is_parked(&sibling));
            assert!(
                !registry
                    .scope_cancel(&sibling)
                    .expect("sibling token")
                    .is_cancelled()
            );

            // Replacing the position preserves the terminal verdict and hold.
            registry.put(cursor(scope.clone(), b"advanced"));
            assert_eq!(registry.scope_retry_not_before(&scope), Some(hold));
            registry.delete(&sibling);
            assert!(registry.scope_is_parked(&scope));
            if replace_account {
                let replacement = CursorRegistry::new();
                replacement.put(cursor(scope.clone(), b"staged"));
                registry.replace_topology_preserving_cursors(&replacement);
                assert_eq!(
                    registry
                        .snapshot(&scope)
                        .expect("cursor")
                        .server_state
                        .bytes,
                    b"advanced"
                );
                let before = incarnation
                    .iter()
                    .find(|(key, _)| key == &scope)
                    .expect("scope")
                    .1;
                assert_eq!(registry.all_scope_incarnations()[0].1, before);
            } else {
                registry.delete(&scope);
                registry.put(cursor(scope.clone(), b"recreated"));
            }
            assert!(!registry.scope_is_parked(&scope));
            assert!(
                !registry
                    .scope_cancel(&scope)
                    .expect("revived token")
                    .is_cancelled()
            );
            assert!(
                !registry.park_scope_for_drive(&scope, generation),
                "late terminal verdict"
            );
            assert!(!registry.scope_is_parked(&scope));
        }
    }

    #[tokio::test]
    async fn terminal_park_cuts_an_active_drive_and_refuses_the_next_callback() {
        let registry = CursorRegistry::new();
        let scope = CursorScope::Account;
        registry.put(cursor(scope.clone(), b"live"));
        let driving = registry.with_drive(&scope, |_, _| std::future::pending::<()>());
        tokio::pin!(driving);
        assert!(futures::poll!(driving.as_mut()).is_pending());
        assert!(registry.park_scope_for_drive(&scope, registry.drive_generation(&scope)));
        assert!(
            driving.await.is_none(),
            "park releases the active drive lease"
        );
        assert!(
            registry
                .with_drive(&scope, |_, _| async { panic!("parked callback ran") })
                .await
                .is_none()
        );
        assert!(
            registry.snapshot(&scope).is_some(),
            "parking retains the cursor"
        );
    }

    #[tokio::test]
    async fn terminal_park_refuses_a_drive_already_waiting_for_the_lease() {
        let registry = CursorRegistry::new();
        let scope = CursorScope::Account;
        registry.put(cursor(scope.clone(), b"live"));
        let lease = registry.claim_drive(&scope).await;
        let waiting = registry.with_drive(&scope, |_, _| async { panic!("queued callback ran") });
        tokio::pin!(waiting);
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        registry.park_scope_for_drive(&scope, lease.drive_generation());
        drop(lease);
        assert!(waiting.await.is_none());
    }

    #[tokio::test]
    async fn one_scope_drive_lease_has_exactly_one_holder() {
        let registry = Arc::new(CursorRegistry::new());
        let scope = CursorScope::Account;
        let first = registry.claim_drive(&scope).await;
        let (started_tx, started_rx) = oneshot::channel();
        let (acquired_tx, mut acquired_rx) = oneshot::channel();
        let contender_registry = Arc::clone(&registry);
        let contender_scope = scope.clone();
        let contender = tokio::spawn(async move {
            started_tx.send(()).expect("test receiver remains live");
            let _guard = contender_registry.claim_drive(&contender_scope).await;
            acquired_tx.send(()).expect("test receiver remains live");
        });

        started_rx.await.expect("contender reached the claim");
        tokio::task::yield_now().await;
        assert!(
            acquired_rx.try_recv().is_err(),
            "a second producer acquired the same scope lease"
        );
        drop(first);
        acquired_rx.await.expect("contender acquires after release");
        contender.await.expect("contender task completes");
    }

    /// A membership refresh's batch links only into the topology and scope
    /// incarnations it was computed against: a scope deleted, or deleted and
    /// re-established, after the snapshot gets no edge back, and a batch from
    /// before a topology replacement links nothing.
    ///
    /// Ablation: linking each edge through `link_membership` relinks all three.
    #[test]
    fn a_membership_batch_links_only_into_its_own_topology_and_incarnations() {
        let membership = MembershipScope::Mailbox(MailboxId("inbox".into()));
        let scope = CursorScope::Type(ObjectType::Email);
        let edges = |registry: &CursorRegistry| {
            registry
                .all_scope_incarnations()
                .into_iter()
                .map(|(scope, incarnation)| (membership.clone(), scope, incarnation))
                .collect::<Vec<_>>()
        };

        let registry = CursorRegistry::new();
        registry.put(cursor(scope.clone(), b"a"));
        let (generation, ()) = registry.topology_generation_with(|| ());
        let batch = edges(&registry);
        registry.delete(&scope);
        assert!(registry.link_memberships_if(generation, batch.clone()));
        assert!(registry.scopes_for_membership(&membership).is_empty());

        registry.put(cursor(scope.clone(), b"b"));
        assert!(registry.link_memberships_if(generation, batch));
        assert!(
            registry.scopes_for_membership(&membership).is_empty(),
            "a re-established scope is another incarnation"
        );

        let batch = edges(&registry);
        let replacement = CursorRegistry::new();
        replacement.put(cursor(scope.clone(), b"c"));
        registry.replace_topology_preserving_cursors(&replacement);
        assert!(!registry.link_memberships_if(generation, batch));
        assert!(registry.scopes_for_membership(&membership).is_empty());

        let (generation, ()) = registry.topology_generation_with(|| ());
        assert!(registry.link_memberships_if(generation, edges(&registry)));
        assert_eq!(registry.scopes_for_membership(&membership), vec![scope]);
    }

    #[test]
    fn replacement_swaps_cursor_and_membership_as_one_state() {
        let live = CursorRegistry::new();
        live.put(cursor(CursorScope::Account, b"old"));
        live.link_membership(
            MembershipScope::Mailbox(MailboxId("old".into())),
            CursorScope::Account,
        );

        let replacement = CursorRegistry::new();
        let scope = CursorScope::Type(ObjectType::Email);
        replacement.put(cursor(scope.clone(), b"new"));
        let membership = MembershipScope::Mailbox(MailboxId("new".into()));
        replacement.link_membership(membership.clone(), scope.clone());

        live.replace_topology_preserving_cursors(&replacement);

        assert!(live.snapshot(&CursorScope::Account).is_none());
        assert_eq!(
            live.snapshot(&scope)
                .expect("new cursor")
                .server_state
                .bytes,
            b"new"
        );
        assert_eq!(live.scopes_for_membership(&membership), vec![scope]);
        assert!(
            live.scopes_for_membership(&MembershipScope::Mailbox(MailboxId("old".into())))
                .is_empty()
        );
    }

    #[test]
    fn topology_replacement_preserves_deleted_scope_fences() {
        let live = CursorRegistry::new();
        let scope = CursorScope::Account;
        live.put(cursor(scope.clone(), b"first"));
        live.delete(&scope);
        let generation = live.drive_generation(&scope).scope;
        let replacement = CursorRegistry::new();
        live.replace_topology_preserving_cursors(&replacement);
        assert_eq!(live.drive_generation(&scope).scope, generation);
        replacement.put(cursor(scope.clone(), b"staged"));
        live.replace_topology_preserving_cursors(&replacement);
        assert_eq!(live.drive_generation(&scope).scope, generation);
        live.delete(&scope);
        let mut expected = generation;
        expected.advance();
        assert_eq!(live.drive_generation(&scope).scope, expected);
    }

    #[test]
    fn delete_and_reestablish_changes_scope_incarnation() {
        let registry = CursorRegistry::new();
        let scope = CursorScope::Account;
        registry.put(cursor(scope.clone(), b"one"));
        let first = registry.all_scope_incarnations()[0].1;
        registry.put(cursor(scope.clone(), b"two"));
        assert_eq!(registry.all_scope_incarnations()[0].1, first);
        registry.delete(&scope);
        registry.put(cursor(scope, b"three"));
        assert_ne!(registry.all_scope_incarnations()[0].1, first);
    }

    #[tokio::test]
    async fn replacement_rejects_a_cursor_from_the_old_account_generation() {
        let live = CursorRegistry::new();
        let scope = CursorScope::Account;
        live.put(cursor(scope.clone(), b"before"));
        let old_drive = live.claim_drive(&scope).await;

        let replacement = CursorRegistry::new();
        replacement.put(cursor(scope.clone(), b"cutover"));
        live.replace_topology_preserving_cursors(&replacement);
        let published = live.publish_if_generation(
            Some(cursor(scope.clone(), b"stale")),
            old_drive.registry_generation(),
            || (),
        );

        assert!(published.is_none());
        assert_eq!(
            live.snapshot(&scope)
                .expect("replacement cursor")
                .server_state
                .bytes,
            b"before"
        );
    }

    /// A delete fences the deleted scope's own in-flight drive.
    #[tokio::test]
    async fn a_deleted_scope_refuses_its_in_flight_drives_publication() {
        let registry = CursorRegistry::new();
        let scope = CursorScope::Account;
        registry.put(cursor(scope.clone(), b"before"));
        let drive = registry.claim_drive(&scope).await;

        registry.delete(&scope);
        let published = registry.publish_if_drive_generation(
            Some(cursor(scope.clone(), b"stale")),
            &scope,
            drive.drive_generation(),
            || (),
        );

        assert!(published.is_none(), "a deleted scope must reject its drive");
        assert!(registry.snapshot(&scope).is_none());
    }

    /// A publication names the scope whose generation it checked; an install
    /// for another scope is refused, not placed under the wrong fence.
    #[tokio::test]
    async fn a_drive_publication_refuses_an_install_for_another_scope() {
        let registry = CursorRegistry::new();
        let mine = CursorScope::Type(ObjectType::Email);
        let other = CursorScope::Type(ObjectType::CalendarEvent);
        registry.put(cursor(mine.clone(), b"before"));
        let drive = registry.claim_drive(&mine).await;

        let published = registry.publish_if_drive_generation(
            Some(cursor(other.clone(), b"foreign")),
            &mine,
            drive.drive_generation(),
            || (),
        );

        assert!(published.is_none());
        assert!(registry.snapshot(&other).is_none());
    }

    /// ...but it must not fence anybody ELSE. An account-wide generation
    /// bump on delete made every unrelated scope discard a completed
    /// drive's result and repeat the work from its old cursor.
    #[tokio::test]
    async fn deleting_one_scope_does_not_fence_a_sibling_drive() {
        let registry = CursorRegistry::new();
        let mine = CursorScope::Type(ObjectType::Email);
        let other = CursorScope::Type(ObjectType::CalendarEvent);
        registry.put(cursor(mine.clone(), b"before"));
        registry.put(cursor(other.clone(), b"before"));
        let drive = registry.claim_drive(&mine).await;

        registry.delete(&other);

        let published = registry.publish_if_drive_generation(
            Some(cursor(mine.clone(), b"advanced")),
            &mine,
            drive.drive_generation(),
            || (),
        );
        assert!(
            published.is_some(),
            "an unrelated scope's delete must not invalidate this drive"
        );
        assert_eq!(
            registry
                .snapshot(&mine)
                .expect("sibling cursor")
                .server_state
                .bytes,
            b"advanced"
        );
    }

    /// The exclusive-drive invariant has to survive delete plus
    /// re-establish. Pruning the lease on delete let the new incarnation
    /// mint a second mutex and run concurrently with the old drive's
    /// still-open protocol stream; the generation fence stops the stale
    /// publication but not the concurrent wire work.
    #[tokio::test]
    async fn a_recreated_scope_waits_for_the_previous_incarnations_drive() {
        let registry = Arc::new(CursorRegistry::new());
        let scope = CursorScope::Account;
        registry.put(cursor(scope.clone(), b"first"));
        let first = registry.claim_drive(&scope).await;

        // The scope is deleted and immediately re-established while the
        // first drive is still running.
        registry.delete(&scope);
        registry.put(cursor(scope.clone(), b"second"));

        let (started_tx, started_rx) = oneshot::channel();
        let (acquired_tx, mut acquired_rx) = oneshot::channel();
        let contender_registry = Arc::clone(&registry);
        let contender_scope = scope.clone();
        let contender = tokio::spawn(async move {
            started_tx.send(()).expect("test receiver remains live");
            let _guard = contender_registry.claim_drive(&contender_scope).await;
            acquired_tx.send(()).expect("test receiver remains live");
        });

        started_rx.await.expect("contender reached the claim");
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        assert!(
            acquired_rx.try_recv().is_err(),
            "the re-established scope drove concurrently with the previous \
             incarnation's still-open drive"
        );
        drop(first);
        acquired_rx.await.expect("contender acquires after release");
        contender.await.expect("contender task completes");
    }

    /// The point of the liveness token is not that a dead drive exits - that
    /// only proves an arm fired. It is that the REPLACEMENT incarnation gets
    /// the lease and drives the NEW cursor. Before the token, the wedged drive
    /// below kept the lease and this `with_drive` never resolved.
    #[tokio::test]
    async fn a_replacement_incarnation_drives_after_a_wedged_drive_is_cut() {
        let registry = Arc::new(CursorRegistry::new());
        let scope = CursorScope::Account;
        registry.put(cursor(scope.clone(), b"first"));

        let (parked_tx, parked_rx) = oneshot::channel();
        let wedged_registry = Arc::clone(&registry);
        let wedged_scope = scope.clone();
        let wedged = tokio::spawn(async move {
            wedged_registry
                .with_drive(&wedged_scope, |cursor, _| async move {
                    parked_tx
                        .send(cursor.server_state.bytes)
                        .expect("test receiver remains live");
                    // A provider stream that never yields again.
                    std::future::pending::<()>().await;
                })
                .await
        });
        assert_eq!(
            parked_rx.await.expect("the first drive parks"),
            b"first".to_vec()
        );

        // The scope is deleted and immediately re-established.
        registry.delete(&scope);
        registry.put(cursor(scope.clone(), b"second"));

        assert!(
            wedged.await.expect("wedged task completes").is_none(),
            "a cut drive reports no result"
        );
        let driven = registry
            .with_drive(&scope, |cursor, _| async move { cursor.server_state.bytes })
            .await;
        assert_eq!(
            driven.expect("the replacement incarnation drives"),
            b"second".to_vec(),
            "the replacement must acquire the lease and drive the NEW cursor"
        );
    }

    /// The negative arm: a blanket "any registry mutation cancels every drive"
    /// implementation would pass the test above. Deleting a DIFFERENT scope
    /// must leave this drive running and let it finish normally.
    #[tokio::test]
    async fn deleting_another_scope_does_not_cut_this_drive() {
        let registry = Arc::new(CursorRegistry::new());
        let mine = CursorScope::Type(ObjectType::Email);
        let other = CursorScope::Type(ObjectType::CalendarEvent);
        registry.put(cursor(mine.clone(), b"mine"));
        registry.put(cursor(other.clone(), b"other"));

        let (parked_tx, parked_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel::<()>();
        let drive_registry = Arc::clone(&registry);
        let drive_scope = mine.clone();
        let driving = tokio::spawn(async move {
            drive_registry
                .with_drive(&drive_scope, |cursor, _| async move {
                    parked_tx.send(()).expect("test receiver remains live");
                    release_rx.await.expect("test sender remains live");
                    cursor.server_state.bytes
                })
                .await
        });
        parked_rx.await.expect("the drive parks");

        registry.delete(&other);
        tokio::task::yield_now().await;
        release_tx.send(()).expect("the drive is still running");

        assert_eq!(
            driving
                .await
                .expect("drive task completes")
                .expect("an unrelated delete must not cut this drive"),
            b"mine".to_vec()
        );
    }

    /// A topology replacement that DROPS a scope is a delete for that scope,
    /// and has to end its drive for the same reason. A scope the replacement
    /// retains keeps its token, so its drive survives the cutover.
    #[tokio::test]
    async fn a_topology_replacement_cuts_only_the_scopes_it_drops() {
        let registry = Arc::new(CursorRegistry::new());
        let dropped = CursorScope::Type(ObjectType::Email);
        let kept = CursorScope::Type(ObjectType::CalendarEvent);
        registry.put(cursor(dropped.clone(), b"dropped"));
        registry.put(cursor(kept.clone(), b"kept"));

        let replacement = CursorRegistry::new();
        replacement.put(cursor(kept.clone(), b"staged"));
        registry.replace_topology_preserving_cursors(&replacement);

        assert!(
            registry
                .scope_cancel(&dropped)
                .is_none_or(|token| token.is_cancelled()),
            "a dropped scope's drive must be cut"
        );
        let kept_token = registry.scope_cancel(&kept).expect("retained scope token");
        assert!(
            !kept_token.is_cancelled(),
            "a retained scope keeps a live token across the cutover"
        );
    }

    /// The lease map must not grow without bound just because entries
    /// survive a delete: an entry nobody holds is pruned, which is safe
    /// exactly because a held lease keeps a second `Arc` alive.
    #[tokio::test]
    async fn unheld_leases_are_pruned_on_delete() {
        let registry = CursorRegistry::new();
        let stale = CursorScope::Type(ObjectType::Email);
        let live = CursorScope::Type(ObjectType::CalendarEvent);
        registry.put(cursor(stale.clone(), b"a"));
        registry.put(cursor(live.clone(), b"b"));
        drop(registry.claim_drive(&stale).await);
        let held = registry.claim_drive(&live).await;

        registry.delete(&stale);

        let leases = registry.drive_leases.read().expect("poisoned");
        assert!(
            !leases.contains_key(&stale),
            "an unheld lease is pruned rather than retained forever"
        );
        assert!(
            leases.contains_key(&live),
            "a held lease survives, whichever scope was deleted"
        );
        drop(leases);
        drop(held);
    }
}

/// Membership projection through the registry cursor model.
pub mod membership;

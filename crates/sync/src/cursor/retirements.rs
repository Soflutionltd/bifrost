//! Attachment-local admission against concurrent durable lane retirement.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use tokio::sync::Notify;

use bifrost_types::{AccountId, CursorScope};

use crate::control::SyncControl;
use crate::engine::writer::FencedStore;
use crate::{Error, PurgeLane, RetirementOp};

#[derive(Default)]
pub(crate) struct LaneRetirements {
    state: Mutex<State>,
    posted: Notify,
}

type AttemptKey = (RetirementOp, CursorScope, PurgeLane);

#[derive(Default)]
struct State {
    sequence: u64,
    sealed: bool,
    attempts: HashMap<AttemptKey, Option<Arc<tokio::task::AbortHandle>>>,
    lanes: HashMap<(CursorScope, PurgeLane), LaneState>,
    work: BTreeMap<RetirementOp, Retirement>,
}

impl State {
    fn next_op(&mut self, fence: crate::AttachmentFence) -> RetirementOp {
        self.sequence = self.sequence.checked_add(1).expect("retirement sequence");
        RetirementOp::new(fence, self.sequence)
    }

    fn take_reservations(&mut self, op: RetirementOp, retirement: &Retirement) -> bool {
        let mut reserved = false;
        for (scope, lane) in retirement.pairs() {
            let key = (op, scope.clone(), lane);
            if matches!(self.attempts.get(&key), Some(None)) {
                self.attempts.remove(&key);
                reserved = true;
            }
        }
        reserved
    }
}

pub(crate) struct AdmittedLane<'a> {
    _state: MutexGuard<'a, State>,
}

#[derive(Default)]
struct LaneState {
    revision: u64,
    pending: HashSet<RetirementOp>,
    confirmed: Option<RetirementOp>,
}

#[derive(Clone)]
pub(crate) struct Retirement {
    pub(crate) scopes: Vec<CursorScope>,
    pub(crate) lanes: Vec<PurgeLane>,
}

impl Retirement {
    pub(crate) fn single(scope: &CursorScope, lane: PurgeLane) -> Self {
        Self {
            scopes: vec![scope.clone()],
            lanes: vec![lane],
        }
    }

    pub(crate) fn pairs(&self) -> impl Iterator<Item = (&CursorScope, PurgeLane)> {
        self.scopes
            .iter()
            .flat_map(|scope| self.lanes.iter().map(move |&lane| (scope, lane)))
    }
}

/// Revisions of the lanes an operation needs to read or adopt.
pub(crate) struct LaneAdmission([Option<u64>; 2]);

/// Clears an invalidation task's attempt entries when the task unwinds
/// before its normal bookkeeping ran.
struct AttemptGuard {
    registry: std::sync::Weak<LaneRetirements>,
    op: RetirementOp,
    submitted: Retirement,
    armed: bool,
}

impl Drop for AttemptGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(registry) = self.registry.upgrade() {
            let mut state = registry.lock();
            for (scope, lane) in self.submitted.pairs() {
                state.attempts.remove(&(self.op, scope.clone(), lane));
            }
        }
    }
}

impl LaneRetirements {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn admit(
        &self,
        scope: &CursorScope,
        lanes: &[PurgeLane],
    ) -> Result<LaneAdmission, Error> {
        let state = self.lock();
        let mut revisions = [None; 2];
        for lane in lanes {
            let revision = match state.lanes.get(&(scope.clone(), *lane)) {
                Some(state) if !state.pending.is_empty() => {
                    return Err(Error::LaneRetirementPending);
                }
                Some(state) => state.revision,
                None => 0,
            };
            revisions[lane_index(*lane)] = Some(revision);
        }
        Ok(LaneAdmission(revisions))
    }

    /// Hold the registry through synchronous adoption or snapshot publication.
    pub(crate) fn validate(
        &self,
        scope: &CursorScope,
        admission: &LaneAdmission,
    ) -> Result<AdmittedLane<'_>, Error> {
        let state = self.lock();
        for lane in PurgeLane::ALL {
            if let Some(expected) = admission.0[lane_index(lane)] {
                let (revision, pending) = state
                    .lanes
                    .get(&(scope.clone(), lane))
                    .map_or((0, false), |state| {
                        (state.revision, !state.pending.is_empty())
                    });
                if pending || revision != expected {
                    return Err(Error::LaneRetirementPending);
                }
            }
        }
        Ok(AdmittedLane { _state: state })
    }

    /// A public install cannot settle an owed retirement. Keep the gate
    /// locked through the install, including the check of the durable mark.
    pub(crate) fn admit_replacement(
        &self,
        scope: &CursorScope,
        owed: impl FnOnce() -> bool,
    ) -> Result<AdmittedLane<'_>, Error> {
        let state = self.lock();
        if state
            .lanes
            .get(&(scope.clone(), PurgeLane::Change))
            .is_some_and(|lane| !lane.pending.is_empty())
            || owed()
        {
            return Err(Error::LaneRetirementPending);
        }
        Ok(AdmittedLane { _state: state })
    }

    pub(crate) fn post_ingress(
        &self,
        control: &SyncControl,
        fence: crate::AttachmentFence,
        scopes: &[CursorScope],
        lanes: &[PurgeLane],
        cut: impl FnOnce(),
    ) -> Option<RetirementOp> {
        let mut state = self.lock();
        cut();
        if state.sealed {
            return None;
        }
        let op = state.next_op(fence);
        let retirement = Retirement {
            scopes: scopes.to_vec(),
            lanes: lanes.to_vec(),
        };
        Self::register_locked(&mut state, control, op, scopes, lanes);
        for (scope, lane) in retirement.pairs() {
            state.attempts.insert((op, scope.clone(), lane), None);
        }
        state.work.insert(op, retirement);
        self.posted.notify_one();
        Some(op)
    }

    #[cfg(test)]
    pub(crate) fn post(
        &self,
        control: &SyncControl,
        op: RetirementOp,
        scopes: Vec<CursorScope>,
        lanes: Vec<PurgeLane>,
    ) {
        let mut state = self.lock();
        Self::register_locked(&mut state, control, op, &scopes, &lanes);
        state.work.insert(op, Retirement { scopes, lanes });
        self.posted.notify_one();
    }

    pub(crate) fn start_ingress(
        self: &Arc<Self>,
        store: &Arc<FencedStore>,
        account: &AccountId,
        op: RetirementOp,
        scopes: &[CursorScope],
        lanes: &[PurgeLane],
    ) {
        let mut state = self.lock();
        let retirement = Retirement {
            scopes: scopes.to_vec(),
            lanes: lanes.to_vec(),
        };
        if state.take_reservations(op, &retirement) {
            self.attempt_locked(&mut state, store, account, op, &retirement);
        }
    }

    pub(crate) fn attempt(
        self: &Arc<Self>,
        store: &Arc<FencedStore>,
        account: &AccountId,
        op: RetirementOp,
        retirement: &Retirement,
    ) {
        self.attempt_locked(&mut self.lock(), store, account, op, retirement);
    }

    pub(crate) fn retry(
        self: &Arc<Self>,
        store: &Arc<FencedStore>,
        account: &AccountId,
        op: RetirementOp,
        retirement: &Retirement,
    ) {
        let mut state = self.lock();
        // If ingress unwound after the cut, the timed owner can use its
        // reservation. A registered handle still blocks any resubmission.
        state.take_reservations(op, retirement);
        self.attempt_locked(&mut state, store, account, op, retirement);
    }

    fn attempt_locked(
        self: &Arc<Self>,
        state: &mut State,
        store: &Arc<FencedStore>,
        account: &AccountId,
        op: RetirementOp,
        retirement: &Retirement,
    ) {
        if retirement.pairs().any(|(scope, lane)| {
            Self::is_confirmed(state, op, scope, lane)
                || state.attempts.contains_key(&(op, scope.clone(), lane))
        }) {
            // A retry may overlap part of an ingress attempt. Reserve only
            // the remaining pairs, without expanding them into a product.
            for (scope, lane) in retirement.pairs() {
                if !Self::is_confirmed(state, op, scope, lane)
                    && !state.attempts.contains_key(&(op, scope.clone(), lane))
                {
                    self.start_locked(state, store, account, op, &Retirement::single(scope, lane));
                }
            }
        } else {
            self.start_locked(state, store, account, op, retirement);
        }
    }

    fn start_locked(
        self: &Arc<Self>,
        state: &mut State,
        store: &Arc<FencedStore>,
        account: &AccountId,
        op: RetirementOp,
        retirement: &Retirement,
    ) {
        if state.sealed || retirement.scopes.is_empty() || retirement.lanes.is_empty() {
            return;
        }
        let registry = Arc::downgrade(self);
        let store = Arc::downgrade(store);
        let account = account.clone();
        let submitted = retirement.clone();
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                let Some(store) = store.upgrade() else { return };
                // A panicking store future ends the task without reaching the
                // bookkeeping below; the guard clears its attempt entries so
                // the retry owner does not mistake the dead task for a live one.
                let mut guard = AttemptGuard {
                    registry: std::sync::Weak::clone(&registry),
                    op,
                    submitted: submitted.clone(),
                    armed: true,
                };
                let result = store
                    .invalidate_scope(&account, op, &submitted.scopes, &submitted.lanes)
                    .await;
                guard.armed = false;
                if let Some(registry) = registry.upgrade() {
                    let mut state = registry.lock();
                    for (scope, lane) in submitted.pairs() {
                        state.attempts.remove(&(op, scope.clone(), lane));
                        if result.is_ok() {
                            let entry = state.lanes.entry((scope.clone(), lane)).or_default();
                            entry.confirmed = entry.confirmed.max(Some(op));
                        }
                    }
                    // Failure uses the writer's backoff. Success and displacement
                    // are level-triggered state changes, even after work finished.
                    if result.is_ok() || store.displaced() {
                        registry.posted.notify_one();
                    }
                }
            },
            tracing::Span::current(),
        ));
        let handle = Arc::new(task.abort_handle());
        for (scope, lane) in retirement.pairs() {
            state
                .attempts
                .insert((op, scope.clone(), lane), Some(Arc::clone(&handle)));
        }
    }

    pub(crate) fn stop_admission(&self) {
        self.lock().sealed = true;
    }

    pub(crate) fn seal(&self) {
        let mut state = self.lock();
        state.sealed = true;
        for (_, handle) in state.attempts.drain() {
            if let Some(handle) = handle {
                handle.abort();
            }
        }
    }

    fn is_confirmed(state: &State, op: RetirementOp, scope: &CursorScope, lane: PurgeLane) -> bool {
        state
            .lanes
            .get(&(scope.clone(), lane))
            .is_some_and(|entry| entry.confirmed >= Some(op))
    }

    pub(crate) fn confirmed_pair(
        &self,
        op: RetirementOp,
        scope: &CursorScope,
        lane: PurgeLane,
    ) -> bool {
        Self::is_confirmed(&self.lock(), op, scope, lane)
    }

    #[cfg(test)]
    pub(crate) fn confirmed(&self, op: RetirementOp, retirement: &Retirement) -> bool {
        let state = self.lock();
        retirement
            .pairs()
            .all(|(scope, lane)| Self::is_confirmed(&state, op, scope, lane))
    }

    pub(crate) fn confirmed_pairs(
        &self,
        op: RetirementOp,
        retirement: &Retirement,
    ) -> HashSet<(CursorScope, PurgeLane)> {
        let state = self.lock();
        retirement
            .pairs()
            .filter(|(scope, lane)| Self::is_confirmed(&state, op, scope, *lane))
            .map(|(scope, lane)| (scope.clone(), lane))
            .collect()
    }

    pub(crate) async fn posted(&self) {
        self.posted.notified().await;
    }

    pub(crate) fn pending(&self) -> Vec<(RetirementOp, Retirement)> {
        self.lock()
            .work
            .iter()
            .map(|(op, retirement)| (*op, retirement.clone()))
            .collect()
    }

    /// Whether any registered retirement is still unresolved.
    pub(crate) fn has_work(&self) -> bool {
        !self.lock().work.is_empty()
    }

    pub(crate) fn finish(&self, op: RetirementOp) {
        let mut state = self.lock();
        if let Some(retirement) = state.work.remove(&op) {
            for scope in retirement.scopes {
                for &lane in &retirement.lanes {
                    if let Some(entry) = state.lanes.get_mut(&(scope.clone(), lane)) {
                        entry.pending.remove(&op);
                    }
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn register(
        &self,
        control: &SyncControl,
        op: RetirementOp,
        scopes: &[CursorScope],
        lanes: &[PurgeLane],
    ) {
        Self::register_locked(&mut self.lock(), control, op, scopes, lanes);
    }

    fn register_locked(
        state: &mut State,
        control: &SyncControl,
        op: RetirementOp,
        scopes: &[CursorScope],
        lanes: &[PurgeLane],
    ) {
        for scope in scopes {
            for lane in lanes {
                let entry = state.lanes.entry((scope.clone(), *lane)).or_default();
                if entry.pending.insert(op) {
                    entry.revision = entry.revision.checked_add(1).expect("retirement revision");
                }
            }
            control.forget_lanes_durable(
                scope,
                lanes.contains(&PurgeLane::Change),
                lanes.contains(&PurgeLane::Backfill),
            );
        }
    }

    #[cfg(test)]
    pub(crate) fn resolve(&self, op: RetirementOp) {
        for entry in self.lock().lanes.values_mut() {
            entry.pending.remove(&op);
        }
    }
}

const fn lane_index(lane: PurgeLane) -> usize {
    match lane {
        PurgeLane::Backfill => 0,
        PurgeLane::Change => 1,
    }
}

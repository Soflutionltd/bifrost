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

/// How long one invalidation attempt may wait for the store's answer before
/// its task gives up and frees its pairs for resubmission.
///
/// A tracked attempt suppresses every other submission of its pairs, so a
/// store that commits an invalidation and then never answers (a lost reply,
/// a wedged connection) would otherwise keep the lane refusing reads until
/// the writer detaches, long after the store recovered. Abandoning the local
/// future is safe: the store records its op watermark atomically with the
/// retirement, so replaying the same op is a no-op if the first one landed,
/// and a write still in flight remotely lands at most once. The abandoned
/// attempt proves nothing, so the op stays owed and the writer's timed retry
/// (or the next authority read) replays it. An enterprise user expects a
/// folder to resume within minutes of the store recovering, not at the next
/// restart; two minutes is far past any healthy local or remote store write,
/// so a slow-but-live store is not raced by duplicates in normal operation.
const ATTEMPT_DEADLINE: std::time::Duration = std::time::Duration::from_secs(120);

/// A started attempt: its id, so only its own task clears its entries, and
/// the handle that lets writer exit abort it.
type Attempt = (u64, Arc<tokio::task::AbortHandle>);

#[derive(Default)]
struct State {
    sequence: u64,
    next_attempt: u64,
    sealed: bool,
    /// `None` is an ingress reservation taken before its attempt starts.
    attempts: HashMap<AttemptKey, Option<Attempt>>,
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

    /// Remove the entries of attempt `id` for `submitted`, leaving any later
    /// attempt or reservation of the same pairs alone.
    fn clear_attempt(&mut self, id: u64, op: RetirementOp, submitted: &Retirement) {
        for (scope, lane) in submitted.pairs() {
            let key = (op, scope.clone(), lane);
            if matches!(self.attempts.get(&key), Some(Some((current, _))) if *current == id) {
                self.attempts.remove(&key);
            }
        }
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

impl LaneAdmission {
    /// One admission covering the lanes of both, taken at different times;
    /// a single [`LaneRetirements::validate`] then checks them all at once.
    pub(crate) fn join(self, other: Self) -> Self {
        Self([self.0[0].or(other.0[0]), self.0[1].or(other.0[1])])
    }
}

/// Clears an invalidation task's attempt entries when the task unwinds
/// before its normal bookkeeping ran.
struct AttemptGuard {
    registry: std::sync::Weak<LaneRetirements>,
    id: u64,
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
            registry
                .lock()
                .clear_attempt(self.id, self.op, &self.submitted);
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

    /// [`Self::validate`], naming the lane that refused. The change lane is
    /// checked first, so a refusal is charged to the backfill lane only when
    /// the change lane's admission still holds.
    pub(crate) fn validate_by_lane(
        &self,
        scope: &CursorScope,
        admission: &LaneAdmission,
    ) -> Result<AdmittedLane<'_>, PurgeLane> {
        let state = self.lock();
        for lane in [PurgeLane::Change, PurgeLane::Backfill] {
            if let Some(expected) = admission.0[lane_index(lane)] {
                let (revision, pending) = state
                    .lanes
                    .get(&(scope.clone(), lane))
                    .map_or((0, false), |state| {
                        (state.revision, !state.pending.is_empty())
                    });
                if pending || revision != expected {
                    return Err(lane);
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
        if state.sealed {
            cut();
            return None;
        }
        let op = state.next_op(fence);
        let retirement = Retirement {
            scopes: scopes.to_vec(),
            lanes: lanes.to_vec(),
        };
        Self::register_locked(&mut state, control, op, scopes, lanes);
        // Pause reads the snapshot without lane admission. Withdraw the
        // condemned rows before the cut moves a fence or drops a cursor.
        cut();
        for (scope, lane) in retirement.pairs() {
            state.attempts.insert((op, scope.clone(), lane), None);
        }
        state.work.insert(op, retirement);
        self.posted.notify_one();
        Some(op)
    }

    /// [`Self::post_ingress`] for a cut that must not happen without its
    /// retirement: a sealed (detaching) attachment refuses BEFORE `cut`
    /// runs, so nothing is retired that no purge will follow. `cut`
    /// answering `false` registers nothing either.
    pub(crate) fn post_ingress_if_open(
        &self,
        control: &SyncControl,
        fence: crate::AttachmentFence,
        scopes: &[CursorScope],
        lanes: &[PurgeLane],
        cut: impl FnOnce() -> bool,
    ) -> Option<RetirementOp> {
        let mut state = self.lock();
        if state.sealed || !cut() {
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
        state.next_attempt = state.next_attempt.checked_add(1).expect("attempt id");
        let id = state.next_attempt;
        let registry = Arc::downgrade(self);
        let store = Arc::downgrade(store);
        let account = account.clone();
        let submitted = retirement.clone();
        let task = tokio::spawn(tracing::Instrument::instrument(
            async move {
                // Every way the task ends without reaching the bookkeeping
                // below (a panicking store future, a store already dropped)
                // clears this attempt's entries, so the retry owner never
                // mistakes a dead task for a live one. It clears only entries
                // carrying this id. Built on the first poll, not before the
                // spawn: this runs under the registry lock, and a runtime
                // shutting down drops a rejected future inside `spawn`,
                // where a guard's destructor would deadlock on that lock. An
                // abort before the first poll comes only from `seal`, which
                // drains the entries itself.
                let mut guard = AttemptGuard {
                    registry: std::sync::Weak::clone(&registry),
                    id,
                    op,
                    submitted: submitted.clone(),
                    armed: true,
                };
                let Some(store) = store.upgrade() else { return };
                let result = match tokio::time::timeout(
                    ATTEMPT_DEADLINE,
                    store.invalidate_scope(&account, op, &submitted.scopes, &submitted.lanes),
                )
                .await
                {
                    Ok(result) => result,
                    Err(_) => {
                        tracing::warn!(target: "bifrost.sync.changes", account = ?account,
                            "a lane invalidation went unanswered; abandoning the attempt \
                             so the retry can replay its op");
                        Err(Error::CheckpointStore(
                            "lane invalidation went unanswered".into(),
                        ))
                    }
                };
                guard.armed = false;
                if let Some(registry) = registry.upgrade() {
                    let mut state = registry.lock();
                    state.clear_attempt(id, op, &submitted);
                    for (scope, lane) in submitted.pairs() {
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
                .insert((op, scope.clone(), lane), Some((id, Arc::clone(&handle))));
        }
    }

    pub(crate) fn stop_admission(&self) {
        self.lock().sealed = true;
    }

    pub(crate) fn seal(&self) {
        let mut state = self.lock();
        state.sealed = true;
        for (_, handle) in state.attempts.drain() {
            if let Some((_, handle)) = handle {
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

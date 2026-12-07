//! Attachment-local admission against concurrent durable lane retirement.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Mutex, MutexGuard, PoisonError};
use tokio::sync::Notify;

use bifrost_types::CursorScope;

use crate::control::SyncControl;
use crate::{Error, PurgeLane, RetirementOp};

#[derive(Default)]
pub(crate) struct LaneRetirements {
    state: Mutex<State>,
    posted: Notify,
}

#[derive(Default)]
struct State {
    sequence: u64,
    lanes: HashMap<(CursorScope, PurgeLane), LaneState>,
    work: BTreeMap<RetirementOp, Retirement>,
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

/// Revisions of the lanes an operation needs to read or adopt.
pub(crate) struct LaneAdmission([Option<u64>; 2]);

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

    pub(crate) fn post_ingress(
        &self,
        control: &SyncControl,
        fence: crate::AttachmentFence,
        scopes: &[CursorScope],
        lanes: &[PurgeLane],
    ) -> RetirementOp {
        let mut state = self.lock();
        state.sequence = state.sequence.checked_add(1).expect("retirement sequence");
        let op = RetirementOp::new(fence, state.sequence);
        self.post_locked(&mut state, control, op, scopes, lanes);
        op
    }

    #[cfg(test)]
    pub(crate) fn post(
        &self,
        control: &SyncControl,
        op: RetirementOp,
        scopes: Vec<CursorScope>,
        lanes: Vec<PurgeLane>,
    ) {
        self.post_locked(&mut self.lock(), control, op, &scopes, &lanes);
    }

    fn post_locked(
        &self,
        state: &mut State,
        control: &SyncControl,
        op: RetirementOp,
        scopes: &[CursorScope],
        lanes: &[PurgeLane],
    ) {
        Self::register_locked(state, control, op, scopes, lanes);
        state.work.insert(
            op,
            Retirement {
                scopes: scopes.to_vec(),
                lanes: lanes.to_vec(),
            },
        );
        self.posted.notify_one();
    }

    /// Ingress can report success while the writer is parked, including
    /// after the writer's own attempt was refused.
    pub(crate) fn landed(&self, op: RetirementOp) {
        let retirement = self.lock().work.get(&op).cloned();
        if let Some(retirement) = retirement {
            self.confirm(op, &retirement);
            self.posted.notify_one();
        }
    }

    pub(crate) fn confirm(&self, op: RetirementOp, retirement: &Retirement) {
        let mut state = self.lock();
        for scope in &retirement.scopes {
            for &lane in &retirement.lanes {
                let entry = state.lanes.entry((scope.clone(), lane)).or_default();
                entry.confirmed = entry.confirmed.max(Some(op));
            }
        }
    }

    pub(crate) fn confirmed(&self, op: RetirementOp, retirement: &Retirement) -> bool {
        let state = self.lock();
        retirement.scopes.iter().all(|scope| {
            retirement.lanes.iter().all(|lane| {
                state
                    .lanes
                    .get(&(scope.clone(), *lane))
                    .is_some_and(|entry| entry.confirmed >= Some(op))
            })
        })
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

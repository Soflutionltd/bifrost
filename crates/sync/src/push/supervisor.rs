//! Engine-owned session supervision, recovery pacing and generation draining.
use super::{
    PushIngress, SinkTarget, broadcast,
    health::{PushHealth, PushLaneHealth, PushLaneState},
};
use crate::engine::supervisor::{ReopenRequest, ReopenSender, Stamp, SupervisorRequest};
use crate::{
    backoff::{ReconnectBackoff, jitter_seed},
    cancel::{BoundaryRequest, BoundaryView},
    delivery::ChangeDelivery,
    recovery::{self, RecoveryPlan},
    throttle::ThrottleBucket,
};
use arc_swap::ArcSwap;
use bifrost_types::{
    Account, AccountError, AccountId, EngineDirective, PushGate, PushLaneKind, PushLaneSpec,
    PushScopeObservation, PushSessionEnd, PushSessionEvent, SessionStop, SyncEvent, Warning,
    WarningKind,
};
use futures::{FutureExt, StreamExt};
use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;

pub(crate) struct PushSupervisor {
    pub account_id: AccountId,
    pub current: Arc<ArcSwap<crate::types::Incarnation>>,
    /// Supplies scope identities before provider work or on receipt when
    /// a provider supplies no prior observation.
    pub cursors: Arc<crate::cursor::CursorRegistry>,
    pub generation: watch::Receiver<crate::types::AccountGeneration>,
    pub topology: watch::Receiver<crate::engine::PushTopologyGeneration>,
    pub ingress: Arc<PushIngress>,
    pub delivery: Arc<ChangeDelivery>,
    pub reopen_tx: mpsc::Sender<SupervisorRequest>,
    pub throttles: Arc<ThrottleBucket>,
    pub boundary: BoundaryView,
    pub shutdown: CancellationToken,
    pub health: watch::Sender<PushHealth>,
    /// Zero before retirement; generation + 1 after that generation drains.
    /// Reattach waits on it before closing the account it replaced.
    pub retired: watch::Sender<crate::types::AccountGeneration>,
    /// `EngineConfig::detach_timeout / 2`, so a drain that uses its whole
    /// bound still finishes inside detach's worker deadline.
    pub drain_bound: Duration,
}
struct LaneDisposition {
    delay: Duration,
    action: LaneAction,
}

#[derive(PartialEq, Eq)]
enum LaneAction {
    Retry,
    Terminal,
    Restart,
}

impl PushSupervisor {
    pub async fn run(mut self) {
        let mut carried = HashMap::new();
        loop {
            let generation = *self.generation.borrow_and_update();
            let account = self.current.load_full();
            let specs = bifrost_types::effective_push_lanes(account.as_ref().as_ref());
            self.health.send_replace(PushHealth {
                generation,
                lanes: specs
                    .iter()
                    .map(|s| PushLaneHealth {
                        lane: s.lane,
                        kind: s.kind,
                        state: PushLaneState::Starting,
                    })
                    .collect(),
            });
            let stop = self.shutdown.child_token();
            let results = {
                let joined =
                    futures::future::join_all(specs.iter().enumerate().map(|(index, spec)| {
                        self.run_lane(
                            account.as_ref().as_ref(),
                            *spec,
                            index,
                            generation,
                            stop.clone(),
                            carried.get(&spec.lane).copied().unwrap_or(0),
                        )
                    }));
                tokio::pin!(joined);
                // Use a separate receiver so lane futures may borrow the supervisor.
                let mut generation_rx = self.generation.clone();
                if *generation_rx.borrow_and_update() != generation {
                    stop.cancel();
                }
                tokio::select! {
                    result = &mut joined => result,
                    _ = generation_rx.changed() => { stop.cancel(); joined.await },
                    () = self.shutdown.cancelled() => { stop.cancel(); joined.await },
                }
            };
            carried = specs
                .iter()
                .zip(results)
                .map(|(s, n)| (s.lane, n))
                .collect();
            self.retired.send_replace(generation.successor());
            if self.shutdown.is_cancelled() {
                return;
            }
            if *self.generation.borrow() == generation {
                tokio::select! {
                    () = self.shutdown.cancelled() => return,
                    result = self.generation.changed() => if result.is_err() { return; },
                }
            }
        }
    }
    fn target(&self) -> SinkTarget {
        SinkTarget {
            ingress: Arc::clone(&self.ingress),
            delivery: Arc::clone(&self.delivery),
            reopen_tx: ReopenSender::supervisor(self.reopen_tx.clone()),
            throttles: Arc::clone(&self.throttles),
            boundary: self.boundary.clone(),
        }
    }
    /// Write this lane's entry, notifying receivers only on a change of
    /// state: `Healthy` arrives once per IDLE round or WebSocket frame, and a
    /// late subscriber's watch must not wake for every one of them.
    fn state(&self, index: usize, state: PushLaneState) {
        self.health.send_if_modified(|h| {
            let entry = &mut h.lanes[index].state;
            let unchanged = matches!(
                (&*entry, &state),
                (PushLaneState::Starting, PushLaneState::Starting)
                    | (PushLaneState::Up, PushLaneState::Up)
                    | (PushLaneState::Draining, PushLaneState::Draining)
            );
            if !unchanged {
                *entry = state;
            }
            !unchanged
        });
    }
    fn down(
        &self,
        index: usize,
        backoff: &mut ReconnectBackoff,
        error: &Option<AccountError>,
        announce_disconnect: bool,
    ) -> Duration {
        let delay = backoff.record_failure(jitter_seed());
        let mut edge = false;
        self.health.send_modify(|h| {
            edge = !h.any_down();
            h.lanes[index].state = PushLaneState::Down {
                consecutive_failures: backoff.failures(),
                last_error: error.clone(),
            };
        });
        if edge && announce_disconnect {
            broadcast(
                &self.target(),
                SyncEvent::Warning(
                    Warning::user_safe(
                        WarningKind::Engine(bifrost_types::EngineNotice::PushDisconnected {
                            lane: Some(self.health.borrow().lanes[index].lane),
                        }),
                        "push transport disconnected",
                    )
                    .with_optional_error(error.clone()),
                ),
            );
        }
        delay
    }
    fn failure(
        &self,
        error: AccountError,
        generation: crate::types::AccountGeneration,
        observation: Option<PushScopeObservation>,
        pending: &mut VecDeque<ReopenRequest>,
        index: usize,
        park: bool,
    ) -> LaneDisposition {
        // Name the same hintless floor as other recovery owners. The lane
        // takes the maximum with reconnect backoff, so this is not an extra
        // sleep and does not reset consecutive-failure pacing.
        match recovery::dispatch_stream_failure(error.clone(), &self.throttles, &self.account_id) {
            RecoveryPlan::Retry(a) => LaneDisposition {
                delay: recovery::retry_delay(&a, SystemTime::now(), recovery::HINTLESS_RETRY_WAIT),
                action: LaneAction::Retry,
            },
            RecoveryPlan::Reconcile(a) => LaneDisposition {
                delay: recovery::reconcile_delay(
                    &a,
                    SystemTime::now(),
                    recovery::HINTLESS_RETRY_WAIT,
                ),
                action: LaneAction::Retry,
            },
            RecoveryPlan::Engine(d) => {
                let restart = matches!(d, EngineDirective::RestartAccount);
                let scope = d.target_scope();
                let stamp = match (&scope, observation) {
                    (Some(target), Some(observation)) => observation
                        .identity::<(bifrost_types::CursorScope, Stamp)>()
                        .filter(|(observed, _)| observed == target)
                        .map(|(_, stamp)| *stamp),
                    _ => Some(Stamp::at_receipt(
                        generation,
                        &self.cursors,
                        scope.as_ref(),
                        &error,
                    )),
                };
                // Never relabel a provider observation with a new cursor,
                // even if the provider returned it for a different scope.
                if let Some(stamp) = stamp {
                    pending.push_back(ReopenRequest::Recovery {
                        scope,
                        error,
                        stamp,
                    });
                }
                LaneDisposition {
                    delay: Duration::ZERO,
                    action: if restart {
                        LaneAction::Restart
                    } else {
                        LaneAction::Retry
                    },
                }
            }
            RecoveryPlan::Terminal(f) => {
                // A degraded-push warning, not `Terminated`: polling continues,
                // so an account-scoped termination would read as "account
                // dead". Retained health moves first, so a reader woken by the
                // warning sees the parked state it announces.
                let error = f.into_inner();
                if park {
                    self.state(
                        index,
                        PushLaneState::Parked {
                            error: error.clone(),
                        },
                    );
                }
                let lane = self.health.borrow().lanes[index].lane;
                broadcast(
                    &self.target(),
                    SyncEvent::Warning(
                        Warning::user_safe(
                            WarningKind::Engine(bifrost_types::EngineNotice::PushDegraded {
                                lane: Some(lane),
                            }),
                            "push failed; polling continues",
                        )
                        .with_error(error),
                    ),
                );
                LaneDisposition {
                    delay: Duration::ZERO,
                    action: LaneAction::Terminal,
                }
            }
        }
    }
    async fn wait(
        &self,
        duration: Duration,
        pending: &mut VecDeque<ReopenRequest>,
        stop: &CancellationToken,
        boundary: &mut BoundaryView,
    ) -> bool {
        let deadline = tokio::time::sleep(duration);
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => return false,
                permit = self.reopen_tx.reserve(), if !pending.is_empty() && boundary.peek() == BoundaryRequest::Run => {
                    let Ok(permit) = permit else { return false; };
                    permit.send(pending.pop_front().expect("pending directive").into());
                }
                _ = boundary.changed(), if !pending.is_empty() => {},
                () = &mut deadline, if pending.is_empty() => return true,
            }
        }
    }
    /// Hold a parked lane. Returns `true` when a topology change
    /// (only when `wake_on_topology`) should re-attempt the session, `false`
    /// when the lane must stop. Queued recovery directives keep flowing while
    /// parked: a `UnitFailed` can enqueue one just before the session's
    /// terminal failure, and a park that only watched topology stranded it
    /// for the life of the generation.
    async fn park(
        &self,
        wake_on_topology: bool,
        topology: &mut watch::Receiver<crate::engine::PushTopologyGeneration>,
        topo_seen: crate::engine::PushTopologyGeneration,
        pending: &mut VecDeque<ReopenRequest>,
        stop: &CancellationToken,
        boundary: &mut BoundaryView,
    ) -> bool {
        if wake_on_topology && *topology.borrow_and_update() != topo_seen {
            return true;
        }
        let mut topology_live = wake_on_topology;
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => return false,
                permit = self.reopen_tx.reserve(), if !pending.is_empty() && boundary.peek() == BoundaryRequest::Run => {
                    let Ok(permit) = permit else { return false; };
                    permit.send(pending.pop_front().expect("pending directive").into());
                }
                _ = boundary.changed(), if !pending.is_empty() => {},
                changed = topology.changed(), if topology_live => {
                    if changed.is_ok() {
                        return true;
                    }
                    // The slot dropped its topology sender: nothing can
                    // unpark this lane except its generation.
                    topology_live = false;
                }
            }
        }
    }

    /// Run one lane until its generation stops; returns the lane's final
    /// consecutive-failure count, which seeds the same lane id on the next
    /// generation. A lane that stops outside a live session (in a backoff,
    /// park or pending flush) reads `Draining` too, like one that drained a
    /// session.
    async fn run_lane(
        &self,
        account: &dyn Account,
        spec: PushLaneSpec,
        index: usize,
        generation: crate::types::AccountGeneration,
        stop: CancellationToken,
        carried: u32,
    ) -> u32 {
        let failures = self
            .drive_lane(account, spec, index, generation, stop.clone(), carried)
            .await;
        if stop.is_cancelled() {
            self.state(index, PushLaneState::Draining);
        }
        failures
    }

    async fn drive_lane(
        &self,
        account: &dyn Account,
        spec: PushLaneSpec,
        index: usize,
        generation: crate::types::AccountGeneration,
        stop: CancellationToken,
        carried: u32,
    ) -> u32 {
        let mut backoff = ReconnectBackoff::with_failures(spec.backoff, carried);
        let mut pending = VecDeque::new();
        let mut boundary = self.boundary.clone();
        let mut topology = self.topology.clone();
        let connection = spec.kind == PushLaneKind::Connection;
        let mut owe = connection && generation.is_replacement();
        let mut last_error = None;
        let mut blind = 0_u32;
        if !connection && generation.is_replacement() {
            self.ingress.request_full();
        }
        if !self
            .wait(backoff.carried_delay(), &mut pending, &stop, &mut boundary)
            .await
        {
            return backoff.failures();
        }
        loop {
            if !self
                .wait(Duration::ZERO, &mut pending, &stop, &mut boundary)
                .await
            {
                return backoff.failures();
            }
            while let Some(wait) =
                crate::throttle::account_throttle_wait(&self.throttles, &self.account_id)
            {
                if !self.wait(wait, &mut pending, &stop, &mut boundary).await {
                    return backoff.failures();
                }
            }
            if stop.is_cancelled() {
                return backoff.failures();
            }
            // Pause starts no new Connection session. An enterprise user who
            // pauses an account expects no new connections in the background;
            // what keeps push coverage alive is the session already up (it runs
            // through the pause, and its invalidations wait in the reconciler,
            // so resuming needs no resync) and the Registration lanes' renewal,
            // which is never gated here. This is the last admission check,
            // after backoff and throttle waits, and it reads `Run`, not "not
            // `Pause`": a checkpoint taken inside a pause writes
            // `CheckpointNow` over `Pause` and restores it, and must not admit
            // a session in between. A session admitted under `Run` may finish
            // its own setup after a pause lands. `owe` is untouched, so the
            // session admitted on resume still reconciles a lost one's gap.
            if connection && boundary.peek() != BoundaryRequest::Run {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => return backoff.failures(),
                    changed = boundary.changed() => if changed.is_none() {
                        stop.cancelled().await;
                        return backoff.failures();
                    },
                }
                continue;
            }
            let topo_seen = *topology.borrow_and_update();
            let (stopper, session_stop) = SessionStop::pair();
            let throttles = Arc::clone(&self.throttles);
            let aid = self.account_id.clone();
            let gate = PushGate::new(move || {
                let throttles = Arc::clone(&throttles);
                let aid = aid.clone();
                async move {
                    while let Some(wait) = crate::throttle::account_throttle_wait(&throttles, &aid)
                    {
                        tokio::time::sleep(wait).await;
                    }
                }
                .boxed()
            });
            let cursors = Arc::clone(&self.cursors);
            let gate = gate.with_scope_observer(move |scope| {
                let stamp =
                    Stamp::for_scope(generation, &cursors, scope, cursors.lifecycle_epoch(scope));
                PushScopeObservation::new((scope.clone(), stamp))
            });
            let mut session = account.push_stream(spec.lane, session_stop, gate);
            let mut established = false;
            let mut max_hint = Duration::ZERO;
            let outcome = loop {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => {
                        self.state(index, PushLaneState::Draining);
                        stopper.stop();
                        let drain = async {
                            while let Some(event) = session.next().await {
                                match event {
                                    PushSessionEvent::Invalidated(h) => self.ingress.invalidate(&h.payload),
                                    PushSessionEvent::Failed(_) | PushSessionEvent::Ended(_) => break,
                                    _ => {},
                                }
                            }
                        };
                        let _ = tokio::time::timeout(self.drain_bound, drain).await;
                        return backoff.failures();
                    }
                    permit = self.reopen_tx.reserve(), if !pending.is_empty() && boundary.peek() == BoundaryRequest::Run => {
                        let Ok(permit) = permit else { return backoff.failures(); };
                        permit.send(pending.pop_front().expect("pending directive").into());
                    }
                    _ = boundary.changed(), if !pending.is_empty() => {},
                    next = session.next() => match next {
                        Some(PushSessionEvent::Invalidated(h)) => self.ingress.invalidate(&h.payload),
                        Some(PushSessionEvent::Established) => {
                            established = true; blind = 0;
                            self.health.send_if_modified(|h| {
                                let entry = &mut h.lanes[index].state;
                                let lift = match entry {
                                    PushLaneState::Up => false,
                                    PushLaneState::Starting => true,
                                    _ => connection,
                                };
                                if lift { *entry = PushLaneState::Up; }
                                lift
                            });
                            if owe { self.ingress.request_full(); owe = false; }
                        }
                        Some(PushSessionEvent::Healthy) => { backoff.reset(); last_error = None; self.state(index, PushLaneState::Up); }
                        Some(PushSessionEvent::Warning(w)) => broadcast(&self.target(), SyncEvent::Warning(w)),
                        Some(PushSessionEvent::UnitFailed(e)) => {
                            last_error = Some(e.clone());
                            max_hint = max_hint.max(self.failure(e, generation, None, &mut pending, index, false).delay);
                        }
                        Some(PushSessionEvent::ObservedUnitFailed(e, observation)) => {
                            last_error = Some(e.clone());
                            max_hint = max_hint.max(self.failure(e, generation, Some(observation), &mut pending, index, false).delay);
                        }
                        Some(e @ (PushSessionEvent::Failed(_) | PushSessionEvent::Ended(_))) => break e,
                        None => {
                            tracing::warn!(lane = spec.lane.0, "push session ended without a terminal item");
                            break PushSessionEvent::Ended(PushSessionEnd::Lost);
                        }
                        _ => {},
                    }
                }
            };
            drop(session);
            let delay = match outcome {
                PushSessionEvent::Ended(PushSessionEnd::Stopped) => {
                    stop.cancelled().await;
                    return backoff.failures();
                }
                PushSessionEvent::Ended(PushSessionEnd::Reconfigure) => {
                    if connection {
                        owe = true;
                        self.state(index, PushLaneState::Starting);
                    }
                    if !established {
                        blind = blind.saturating_add(1);
                    }
                    if blind >= 4 {
                        tracing::warn!(
                            lane = spec.lane.0,
                            "push session repeatedly reconfigured without establishing coverage"
                        );
                        backoff.record_failure(jitter_seed())
                    } else {
                        Duration::ZERO
                    }
                }
                PushSessionEvent::Failed(e) => {
                    last_error = Some(e.clone());
                    let LaneDisposition {
                        delay: hint,
                        action,
                    } = self.failure(e, generation, None, &mut pending, index, true);
                    if connection {
                        owe = true;
                    }
                    // `failure` already set Parked for a terminal session.
                    // Every lane kind parks: Terminal is the classification
                    // that says no automatic retry, and a Registration lane
                    // (Graph subscriptions, Gmail watch) that re-ran on
                    // backoff re-sent a refused credential or permission
                    // request at its own cadence for as long as the
                    // generation lived. An enterprise user whose sign-in was
                    // revoked expects push to stop asking until they fix it,
                    // with polling carrying the mailbox meanwhile; a re-auth
                    // is a new generation, which restarts every lane. Only
                    // the terminal SESSION parks: a Graph renewal pass that
                    // fails one registration terminally reports it as
                    // `UnitFailed` and ends `Incomplete`, and its healthy
                    // siblings keep renewing on the backoff below.
                    if action == LaneAction::Terminal {
                        // A topology change (a consumer's subscribe or
                        // unsubscribe, or an orphan the timer confirmed
                        // deleted; a refused timer delete bumps nothing, so a
                        // standing orphan cannot re-wake this lane on its
                        // interval) can repair some terminal conditions, so
                        // it re-attempts the session. It cannot
                        // repair a proxy refusing the user's credentials:
                        // proxy settings live in the `Net`, fixed at
                        // construction, so only a new generation can carry
                        // new ones. Waking on topology re-sent the rejected
                        // (often directory) password once per wake, so that
                        // lane stays parked for the life of its generation.
                        // A replacement generation may reuse an injected
                        // `Net` and try once more; this is one park per
                        // generation, not a latch.
                        let wake_on_topology = !last_error.as_ref().is_some_and(|e| {
                            matches!(
                                e.recovery(),
                                bifrost_types::RecoveryClass::ProxyCredentialsRejected
                            )
                        });
                        if !self
                            .park(
                                wake_on_topology,
                                &mut topology,
                                topo_seen,
                                &mut pending,
                                &stop,
                                &mut boundary,
                            )
                            .await
                        {
                            return backoff.failures();
                        }
                        continue;
                    }
                    let delay = self.down(index, &mut backoff, &last_error, true).max(hint);
                    if action == LaneAction::Restart {
                        if !self
                            .wait(Duration::ZERO, &mut pending, &stop, &mut boundary)
                            .await
                        {
                            return backoff.failures();
                        }
                        if !self
                            .wait(recovery::REOPEN_WAIT, &mut pending, &stop, &mut boundary)
                            .await
                        {
                            return backoff.failures();
                        }
                    }
                    delay
                }
                end => {
                    if connection {
                        owe = true;
                    }
                    // An incomplete maintenance pass can leave sibling
                    // registrations live. Report its backoff in health.
                    let announce_disconnect = !(spec.kind == PushLaneKind::Registration
                        && matches!(end, PushSessionEvent::Ended(PushSessionEnd::Incomplete)));
                    self.down(index, &mut backoff, &last_error, announce_disconnect)
                        .max(max_hint)
                }
            };
            if !self.wait(delay, &mut pending, &stop, &mut boundary).await {
                return backoff.failures();
            }
        }
    }
}

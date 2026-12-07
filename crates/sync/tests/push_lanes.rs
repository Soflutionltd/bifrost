//! Engine-owned push supervision against scripted in-process sessions.
mod common;
use bifrost_sync::{PushLaneState, SyncEngine};
use bifrost_types::{
    AccountId, BackoffPolicy, EngineNotice, PushCapability, PushLane, PushLaneKind, PushLaneSpec,
    PushSessionEnd as End, PushSessionEvent as E, WarningKind,
};
use common::{SessionStep as S, StubAccount, StubFactory};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}
fn stub(kind: PushLaneKind, scripts: Vec<Vec<S>>) -> Arc<StubAccount> {
    let mut stub = StubAccount::new(Vec::new());
    stub.caps.push = PushCapability::InProcess;
    stub.push_lane_specs = vec![PushLaneSpec {
        lane: PushLane(0),
        kind,
        backoff: BackoffPolicy::new(Duration::from_secs(5), Duration::from_secs(40), false),
    }];
    stub.push_sessions = Mutex::new(scripts.into());
    Arc::new(stub)
}
async fn attach(stub: &Arc<StubAccount>) -> (SyncEngine, AccountId) {
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .unwrap();
    let id = AccountId("push-lanes".into());
    engine
        .attach(
            id.clone(),
            Arc::new(StubFactory::queue(vec![Arc::clone(stub)])),
        )
        .await
        .unwrap();
    settle().await;
    (engine, id)
}
fn terminal() -> bifrost_types::AccountError {
    common::unsupported(bifrost_types::AccountOperation::PushStream)
}

#[test]
fn effective_push_lanes_preserves_declared_topology_for_every_push_capability() {
    use bifrost_types::effective_push_lanes;

    let mut account = StubAccount::new(Vec::new());
    let backoff = BackoffPolicy::new(Duration::from_secs(3), Duration::from_secs(17), true);
    account.push_lane_specs = vec![
        PushLaneSpec {
            lane: PushLane(7),
            kind: PushLaneKind::Registration,
            backoff,
        },
        PushLaneSpec {
            lane: PushLane(2),
            kind: PushLaneKind::Connection,
            backoff,
        },
    ];
    for capability in [
        PushCapability::None,
        PushCapability::InProcess,
        PushCapability::OutOfProcessPubsub,
        PushCapability::Webhook,
    ] {
        account.caps.push = capability;
        let lanes = effective_push_lanes(&account);
        if capability == PushCapability::None {
            assert!(lanes.is_empty());
        } else {
            assert_eq!(lanes.len(), 2);
            for (actual, expected) in lanes.iter().zip(&account.push_lane_specs) {
                assert_eq!(actual.lane, expected.lane);
                assert_eq!(actual.kind, expected.kind);
                assert_eq!(actual.backoff, expected.backoff);
            }
        }
        let declared = std::mem::take(&mut account.push_lane_specs);
        assert!(effective_push_lanes(&account).is_empty());
        account.push_lane_specs = declared;
    }
}

#[tokio::test(start_paused = true)]
async fn reattach_does_not_carry_subscriptions_to_an_account_without_effective_push_lanes() {
    use bifrost_types::CursorScope;

    for capability in [PushCapability::Webhook, PushCapability::None] {
        let mut old = StubAccount::new(vec![CursorScope::Account]);
        old.caps.push = PushCapability::Webhook;
        old.push_lane_specs = StubAccount::registration_lanes();
        old.push_label = "old".into();
        let old = Arc::new(old);
        let mut next = StubAccount::new(vec![CursorScope::Account]);
        next.caps.push = capability;
        // Exercise both a disabled declared lane and an enabled empty list.
        if capability == PushCapability::None {
            next.push_lane_specs = StubAccount::registration_lanes();
        }
        next.push_label = "next".into();
        next.push_log = Arc::clone(&old.push_log);
        let next = Arc::new(next);
        let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
            .build()
            .unwrap();
        let id = AccountId("no-effective-push".into());
        engine
            .attach(
                id.clone(),
                Arc::new(StubFactory::queue(vec![
                    Arc::clone(&old),
                    Arc::clone(&next),
                ])),
            )
            .await
            .unwrap();
        engine
            .subscribe_push(&id, &[CursorScope::Account])
            .await
            .unwrap();
        engine.reattach(&id).await.unwrap();
        settle().await;
        assert_eq!(
            old.push_log.subscribed(),
            vec![("old".into(), vec![CursorScope::Account])]
        );
        assert_eq!(old.push_log.unsubscribed().len(), 1);
        assert!(next.push_session_log.lock().unwrap().is_empty());
        assert!(engine.push_health(&id).unwrap().borrow().lanes.is_empty());
        engine.unsubscribe_push(&id).await.unwrap();
        assert_eq!(old.push_log.unsubscribed().len(), 1);
        engine.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_terminal_session_failure_is_broadcast_once_and_parks_the_lane() {
    // Polling continues while a lane is parked, so the broadcast is a
    // degraded-push warning, never an account-scoped `Terminated` a consumer
    // UI would read as "account dead". Health is parked before it is sent.
    let go = Arc::new(tokio::sync::Notify::new());
    let stub = stub(
        PushLaneKind::Connection,
        vec![vec![
            S::Park(Arc::clone(&go)),
            S::Emit(E::Failed(terminal())),
        ]],
    );
    let (engine, id) = attach(&stub).await;
    let mut events = engine.account_changes_stream(&id).unwrap();
    let _topology = events
        .try_recv()
        .expect("the topology marker leads the stream");
    go.notify_one();
    settle().await;
    let health = engine.push_health(&id).unwrap();
    let event = events.recv().await.unwrap();
    let bifrost_types::SyncEvent::Warning(warning) = event.event.as_ref() else {
        panic!("expected a warning, got {:?}", event.event);
    };
    assert_eq!(
        warning.kind,
        WarningKind::Engine(EngineNotice::PushDegraded {
            lane: Some(PushLane(0))
        })
    );
    assert!(warning.error.as_ref().unwrap().recovery().is_terminal());
    assert!(matches!(
        health.borrow().lanes[0].state,
        PushLaneState::Parked { .. }
    ));
    tokio::time::advance(Duration::from_secs(60)).await;
    settle().await;
    assert!(events.try_recv().is_err(), "broadcast exactly once");
    assert_eq!(stub.push_session_log.lock().unwrap().len(), 1);
    engine.shutdown().await.unwrap();
}
#[tokio::test(start_paused = true)]
async fn a_parked_lane_restarts_on_a_push_topology_bump() {
    let stub = stub(
        PushLaneKind::Connection,
        vec![
            vec![S::Emit(E::Failed(terminal()))],
            vec![S::Emit(E::Established), S::AwaitStop],
        ],
    );
    let (engine, id) = attach(&stub).await;
    engine
        .subscribe_push(&id, &[bifrost_types::CursorScope::Account])
        .await
        .unwrap();
    settle().await;
    assert_eq!(stub.push_session_log.lock().unwrap().len(), 2);
    assert!(matches!(
        engine.push_health(&id).unwrap().borrow().lanes[0].state,
        PushLaneState::Up
    ));
    engine.shutdown().await.unwrap();
}
#[tokio::test(start_paused = true)]
async fn backoff_grows_across_failed_sessions_and_resets_on_healthy() {
    let stub = stub(
        PushLaneKind::Connection,
        vec![
            vec![S::Emit(E::Ended(End::Lost))],
            vec![S::Emit(E::Ended(End::Lost))],
            vec![
                S::Emit(E::Established),
                S::Emit(E::Healthy),
                S::Emit(E::Ended(End::Lost)),
            ],
        ],
    );
    let (engine, _) = attach(&stub).await;
    for (count, seconds) in [(2, 5), (3, 10), (4, 5)] {
        tokio::time::advance(Duration::from_secs(seconds)).await;
        settle().await;
        assert_eq!(stub.push_session_log.lock().unwrap().len(), count);
    }
    engine.shutdown().await.unwrap();
}
#[tokio::test(start_paused = true)]
async fn blind_reconfigures_are_paced_from_the_fourth() {
    let stub = stub(
        PushLaneKind::Connection,
        (0..7)
            .map(|_| vec![S::Emit(E::Ended(End::Reconfigure))])
            .collect(),
    );
    let (engine, _) = attach(&stub).await;
    assert_eq!(stub.push_session_log.lock().unwrap().len(), 4);
    tokio::time::advance(Duration::from_secs(5)).await;
    settle().await;
    assert_eq!(stub.push_session_log.lock().unwrap().len(), 5);
    tokio::time::advance(Duration::from_secs(10)).await;
    settle().await;
    assert_eq!(stub.push_session_log.lock().unwrap().len(), 6);
    engine.shutdown().await.unwrap();
}
#[tokio::test(start_paused = true)]
async fn reconfigure_returns_a_connection_lane_to_starting() {
    let stub = stub(
        PushLaneKind::Connection,
        vec![vec![
            S::Emit(E::Established),
            S::Emit(E::Ended(End::Reconfigure)),
        ]],
    );
    let (engine, id) = attach(&stub).await;
    let health = engine.push_health(&id).unwrap();
    assert!(matches!(
        health.borrow().lanes[0].state,
        PushLaneState::Starting
    ));
    assert!(!health.borrow().any_down());
    engine.shutdown().await.unwrap();
}
#[tokio::test(start_paused = true)]
async fn an_incomplete_registration_pass_backs_off_without_a_disconnect_warning() {
    let finish = Arc::new(tokio::sync::Notify::new());
    let stub = stub(
        PushLaneKind::Registration,
        vec![vec![
            S::Emit(E::Established),
            S::Park(Arc::clone(&finish)),
            S::Emit(E::UnitFailed(terminal())),
            S::Emit(E::Ended(End::Incomplete)),
        ]],
    );
    let (engine, id) = attach(&stub).await;
    let mut events = engine.account_changes_stream(&id).unwrap();
    let _topology = events
        .try_recv()
        .expect("the topology marker leads the stream");
    finish.notify_one();
    settle().await;
    assert!(engine.push_health(&id).unwrap().borrow().any_down());
    let event = events.try_recv().expect("unit failure was announced");
    assert!(matches!(
        event.event.as_ref(),
        bifrost_types::SyncEvent::Warning(warning)
            if warning.kind == WarningKind::Engine(EngineNotice::PushDegraded {
                lane: Some(PushLane(0)),
            })
    ));
    assert!(
        events.try_recv().is_err(),
        "no transport disconnect warning"
    );
    tokio::time::advance(Duration::from_secs(5)).await;
    settle().await;
    assert!(engine.push_health(&id).unwrap().borrow().any_down());
    engine.shutdown().await.unwrap();
}
#[tokio::test(start_paused = true)]
async fn detach_stops_sessions_and_drains_their_cleanup_before_close() {
    let stub = stub(
        PushLaneKind::Connection,
        vec![vec![
            S::Emit(E::Established),
            S::AwaitStopFor(Duration::from_secs(1)),
        ]],
    );
    let (engine, id) = attach(&stub).await;
    engine.detach(&id).await.unwrap();
    let log = stub.push_session_log.lock().unwrap();
    assert!(log[0].stopped && log[0].ended);
    assert_eq!(stub.closed.load(std::sync::atomic::Ordering::SeqCst), 1);
}
#[tokio::test(start_paused = true)]
async fn a_drain_longer_than_its_bound_is_dropped_before_the_worker_deadline() {
    let stub = stub(
        PushLaneKind::Connection,
        vec![vec![
            S::Emit(E::Established),
            S::AwaitStopFor(Duration::from_secs(30)),
        ]],
    );
    let (engine, id) = attach(&stub).await;
    let start = tokio::time::Instant::now();
    engine.detach(&id).await.unwrap();
    assert!(start.elapsed() < Duration::from_secs(5));
    let log = stub.push_session_log.lock().unwrap();
    assert!(log[0].stopped && !log[0].ended);
}
#[tokio::test(start_paused = true)]
async fn reattach_closes_the_old_account_only_after_its_lanes_drained() {
    let old = stub(
        PushLaneKind::Connection,
        vec![vec![
            S::Emit(E::Established),
            S::AwaitStopFor(Duration::from_secs(1)),
        ]],
    );
    let new = stub(
        PushLaneKind::Connection,
        vec![vec![S::Emit(E::Established), S::AwaitStop]],
    );
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .unwrap();
    let id = AccountId("cutover".into());
    engine
        .attach(
            id.clone(),
            Arc::new(StubFactory::queue(vec![Arc::clone(&old), Arc::clone(&new)])),
        )
        .await
        .unwrap();
    settle().await;
    engine.reattach(&id).await.unwrap();
    assert!(old.push_session_log.lock().unwrap()[0].ended);
    assert_eq!(old.closed.load(std::sync::atomic::Ordering::SeqCst), 1);
    settle().await;
    assert!(matches!(
        engine.push_health(&id).unwrap().borrow().lanes[0].state,
        PushLaneState::Up
    ));
    engine.shutdown().await.unwrap();
}
#[tokio::test(start_paused = true)]
async fn lanes_are_not_run_for_an_account_without_push() {
    let mut raw = StubAccount::new(Vec::new());
    raw.push_lane_specs = vec![PushLaneSpec {
        lane: PushLane(0),
        kind: PushLaneKind::Connection,
        backoff: BackoffPolicy::new(Duration::from_secs(1), Duration::from_secs(1), false),
    }];
    let stub = Arc::new(raw);
    let (engine, id) = attach(&stub).await;
    assert!(stub.push_session_log.lock().unwrap().is_empty());
    assert!(engine.push_health(&id).unwrap().borrow().lanes.is_empty());
    engine.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn restart_account_failures_space_reattaches_by_the_carried_backoff() {
    let restart = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::State(
        bifrost_types::StateCause::CapabilityChanged { delta: None },
    ))
    .try_build()
    .unwrap();
    let opens = Arc::new(Mutex::new(Vec::new()));
    let accounts = (0..5)
        .map(|_| {
            let mut account = Arc::try_unwrap(stub(
                PushLaneKind::Connection,
                vec![vec![S::Emit(E::Failed(restart.clone()))]],
            ))
            .ok()
            .unwrap();
            account.push_session_log = Arc::clone(&opens);
            Arc::new(account)
        })
        .collect();
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .unwrap();
    let id = AccountId("paced-push-restart".into());
    engine
        .attach(id, Arc::new(StubFactory::queue(accounts)))
        .await
        .unwrap();
    settle().await;
    for (index, delay) in [5, 10, 20].into_iter().enumerate() {
        assert_eq!(opens.lock().unwrap().len(), index + 1);
        tokio::time::advance(Duration::from_secs(delay)).await;
        settle().await;
        let log = opens.lock().unwrap();
        assert_eq!(log.len(), index + 2);
        assert_eq!(
            log[index + 1].opened - log[index].opened,
            Duration::from_secs(delay)
        );
    }
    engine.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn push_health_reports_lane_states_to_a_late_subscriber() {
    let stub = stub(
        PushLaneKind::Connection,
        vec![
            vec![S::Emit(E::Ended(End::Lost))],
            vec![S::Emit(E::Established), S::AwaitStop],
        ],
    );
    let (engine, id) = attach(&stub).await;
    let health = engine.push_health(&id).unwrap();
    assert!(matches!(
        health.borrow().lanes[0].state,
        PushLaneState::Down {
            consecutive_failures: 1,
            ..
        }
    ));
    tokio::time::advance(Duration::from_secs(5)).await;
    settle().await;
    let late = engine.push_health(&id).unwrap();
    assert!(matches!(late.borrow().lanes[0].state, PushLaneState::Up));
    engine.shutdown().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn unsubscribe_push_and_the_orphan_retrier_bump_the_push_topology() {
    let mut raw = Arc::try_unwrap(stub(
        PushLaneKind::Connection,
        vec![vec![S::Emit(E::Failed(terminal()))]; 6],
    ))
    .ok()
    .unwrap();
    raw.push_unsubscribe_failures = std::sync::atomic::AtomicUsize::new(1);
    let stub = Arc::new(raw);
    let config = bifrost_sync::EngineConfig {
        push: bifrost_sync::PushConfig {
            orphan_teardown_retry_interval: Some(Duration::from_secs(60)),
        },
        ..Default::default()
    };
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .config(config)
        .build()
        .unwrap();
    let id = AccountId("topology-orphans".into());
    engine
        .attach(
            id.clone(),
            Arc::new(StubFactory::queue(vec![Arc::clone(&stub)])),
        )
        .await
        .unwrap();
    settle().await;
    engine
        .subscribe_push(&id, &[bifrost_types::CursorScope::Account])
        .await
        .unwrap();
    settle().await;
    assert_eq!(stub.push_session_log.lock().unwrap().len(), 2);
    engine.unsubscribe_push(&id).await.unwrap_err();
    settle().await;
    assert_eq!(stub.push_session_log.lock().unwrap().len(), 3);
    tokio::time::advance(Duration::from_secs(60)).await;
    settle().await;
    assert_eq!(stub.push_session_log.lock().unwrap().len(), 4);
    engine.shutdown().await.unwrap();
}

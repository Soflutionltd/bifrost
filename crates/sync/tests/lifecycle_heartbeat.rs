//! Lifecycle pacing through the real engine with deterministic provider scripts.
mod common;

use bifrost_sync::SyncEngine;
use bifrost_types::{AccountId, ScopeLifecycleEvent};
use std::{sync::Arc, time::Duration};

async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

async fn check_delays(scripts: Vec<Vec<ScopeLifecycleEvent>>, delays: &[u64]) {
    let mut stub = common::StubAccount::new(Vec::new());
    stub.lifecycle_scripts = std::sync::Mutex::new(scripts.into());
    let stub = Arc::new(stub);
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine builds");
    engine
        .attach(
            AccountId("heartbeat".into()),
            Arc::new(common::StubFactory::queue(vec![Arc::clone(&stub)])),
        )
        .await
        .expect("attach");
    settle().await;
    assert_eq!(stub.lifecycle_opens.lock().expect("opens").len(), 1);
    for (index, delay) in delays.iter().enumerate() {
        tokio::time::advance(Duration::from_secs(*delay) - Duration::from_millis(1)).await;
        settle().await;
        assert_eq!(stub.lifecycle_opens.lock().expect("opens").len(), index + 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        settle().await;
        let opens = stub.lifecycle_opens.lock().expect("opens");
        assert_eq!(opens.len(), index + 2);
        assert_eq!(opens[index + 1] - opens[index], Duration::from_secs(*delay));
    }
    engine.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_polled_heartbeat_resets_the_lifecycle_backoff() {
    let failure = || vec![ScopeLifecycleEvent::Terminated(common::close_refused())];
    check_delays(
        vec![
            failure(),
            failure(),
            failure(),
            vec![ScopeLifecycleEvent::Polled],
        ],
        &[30, 60, 120, 30],
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn an_empty_lifecycle_stream_keeps_growing_its_backoff() {
    check_delays(Vec::new(), &[30, 60, 120, 240, 480, 480]).await;
}

/// Pause polls no lifecycle: the open stream is dropped, nothing reopens
/// through an hour of pause or a checkpoint taken inside it, and resume
/// reopens at once. Ablation: without the reader's boundary arm the stream is
/// never dropped.
#[tokio::test(start_paused = true)]
async fn a_paused_account_polls_no_lifecycle_and_resume_reopens_it() {
    use bifrost_sync::Control;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Dropped(Arc<AtomicUsize>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let opens = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let mut stub = common::StubAccount::new(Vec::new());
    stub.lanes.lifecycle.scope_lifecycle_stream = Some({
        let opens = Arc::clone(&opens);
        let drops = Arc::clone(&drops);
        Arc::new(move || {
            opens.fetch_add(1, Ordering::SeqCst);
            let guard = Dropped(Arc::clone(&drops));
            Box::pin(futures::stream::unfold(guard, |guard| async move {
                futures::future::pending::<()>().await;
                drop(guard);
                None::<(ScopeLifecycleEvent, Dropped)>
            }))
        })
    });
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine builds");
    let control = engine
        .attach(
            AccountId("paused-lifecycle".into()),
            Arc::new(common::StubFactory::queue(vec![Arc::new(stub)])),
        )
        .await
        .expect("attach");
    settle().await;
    assert_eq!(opens.load(Ordering::SeqCst), 1);
    control.pause().await.expect("an idle account pauses");
    settle().await;
    assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "pause drops the open stream"
    );
    tokio::time::advance(Duration::from_secs(3600)).await;
    settle().await;
    control
        .checkpoint_now()
        .await
        .expect("a checkpoint inside a pause");
    settle().await;
    assert_eq!(
        opens.load(Ordering::SeqCst),
        1,
        "nothing reopens while paused"
    );
    control.resume();
    settle().await;
    assert_eq!(opens.load(Ordering::SeqCst), 2, "resume reopens at once");
    engine.shutdown().await.expect("shutdown");
}

#[tokio::test(start_paused = true)]
async fn a_lifecycle_restart_account_loop_is_paced_across_generations() {
    use bifrost_types::{AccountErrorBuilder, PrimaryCause, StateCause};
    let error = AccountErrorBuilder::new(PrimaryCause::State(StateCause::CapabilityChanged {
        delta: None,
    }))
    .try_build()
    .expect("classified restart");
    let opens = Arc::new(std::sync::Mutex::new(Vec::new()));
    let accounts = (0..5)
        .map(|_| {
            let mut stub = common::StubAccount::new(Vec::new());
            stub.lifecycle_opens = Arc::clone(&opens);
            stub.lifecycle_scripts = std::sync::Mutex::new(
                vec![vec![ScopeLifecycleEvent::Terminated(error.clone())]].into(),
            );
            Arc::new(stub)
        })
        .collect();
    let engine = SyncEngine::builder(Arc::new(bifrost_sync::InMemoryCheckpointStore::new()))
        .build()
        .expect("engine builds");
    engine
        .attach(
            AccountId("restart-heartbeat".into()),
            Arc::new(common::StubFactory::queue(accounts)),
        )
        .await
        .expect("attach");
    settle().await;
    for (index, delay) in [30, 60, 120].into_iter().enumerate() {
        assert_eq!(opens.lock().expect("opens").len(), index + 1);
        tokio::time::advance(Duration::from_secs(delay)).await;
        settle().await;
        let opens = opens.lock().expect("opens");
        assert_eq!(opens.len(), index + 2);
        assert_eq!(opens[index + 1] - opens[index], Duration::from_secs(delay));
    }
    engine.shutdown().await.expect("shutdown");
}

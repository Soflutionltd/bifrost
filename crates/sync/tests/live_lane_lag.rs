//! A live change batch lost to ring overflow must never be stepped over by a
//! durable cursor.
//!
//! The account's change broadcast is a lossy ring, and the live lane has no
//! producer-side flow control: a consumer that falls a ring behind loses
//! batches and reads a `ChangeStreamLagged` warning instead. Each lost batch
//! carried a change checkpoint whose cursor the drive had already installed
//! in memory, so the next poll starts beyond it. Acknowledging a later batch
//! of the same scope must not commit a durable position past changes the
//! consumer never saw.
//!
//! Settled fix shape: an acknowledging (numbered) receiver gets lossless,
//! bounded, backpressured delivery, so it can never lag; observers keep the
//! lossy ring. Until that lands this test fails (it is the acceptance test).
//!
//! Current-thread runtime with `start_paused`; every sleep is virtual.

mod common;

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bifrost_sync::{
    AckOutcome, CheckpointStore, EngineConfig, InMemoryCheckpointStore, MultiplexerConfig,
    MultiplexerEvent, SyncEngine,
};
use bifrost_types::{
    AccountFactory, AccountId, Batch, Change, ChangeCursor, Checkpoint, CursorEstablishment,
    CursorScope, ObjectChange, ObjectChangeKind, ObjectId, PageBoundary, SyncEvent, WarningKind,
};

/// Small enough that a consumer which stops reading for a few polls loses
/// batches.
const RING: usize = 2;

/// The position a cursor names: `s<N>` means every object up to `obj<N>` has
/// been reported.
fn position(cursor: &ChangeCursor) -> u32 {
    let text = std::str::from_utf8(&cursor.server_state.bytes).expect("utf8 cursor");
    text.strip_prefix('s')
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("unexpected cursor {text}"))
}

/// A token-cursor provider: every poll from `s<N>` reports exactly one new
/// object, `obj<N+1>`, and the cursor `s<N+1>`. Polling again from an older
/// cursor reports the same objects again, the way a JMAP state or a history
/// id replays.
fn token_stub(scope: &CursorScope, ready: Arc<AtomicBool>) -> common::StubAccount {
    let mut stub = common::StubAccount::new(vec![scope.clone()]);
    stub.establishment = |scope| CursorEstablishment::Ready(common::cursor_for(scope, b"s0"));
    stub.changes_hook = Some(Arc::new(move |cursor: &ChangeCursor| {
        // The attach may poll once before callers can subscribe. Start the
        // numbered delivery experiment only after all its readers have joined.
        if !ready.load(Ordering::Relaxed) {
            return Vec::new();
        }
        let next = position(cursor) + 1;
        vec![SyncEvent::Batch(Batch {
            items: vec![Change::ObjectChange(ObjectChange {
                id: ObjectId(format!("obj{next}")),
                kind: ObjectChangeKind::Created,
            })],
            page_boundary: PageBoundary::Final,
            server_latency: Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(Checkpoint::Change(common::cursor_for(
                &cursor.scope,
                format!("s{next}").as_bytes(),
            ))),
        })]
    }));
    stub
}

fn config() -> EngineConfig {
    let poll = Duration::from_millis(50);
    EngineConfig {
        multiplexer: MultiplexerConfig {
            changes_capacity: RING,
            poll_initial: poll,
            poll_min: poll,
            poll_max: poll,
            ..MultiplexerConfig::default()
        },
        ..EngineConfig::default()
    }
}

fn object_ids(event: &MultiplexerEvent) -> Vec<String> {
    match event.event.as_ref() {
        SyncEvent::Batch(batch) => batch
            .items
            .iter()
            .filter_map(|change| match change {
                Change::ObjectChange(object) => Some(object.id.0.clone()),
                Change::Inventory(entry) => Some(entry.id.0.clone()),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn is_lag(event: &MultiplexerEvent) -> bool {
    matches!(event.event.as_ref(), SyncEvent::Warning(w) if w.kind == WarningKind::ChangeStreamLagged)
}

/// Lag the ring over live batches, keep reading and acknowledging every
/// batch the consumer does see, and check that the durable cursor never
/// names a position the consumer has not been shown in full.
#[tokio::test(start_paused = true)]
async fn a_live_batch_lost_to_lag_is_never_stepped_over_by_a_durable_cursor() {
    let account_id = AccountId("live-lag".to_owned());
    let scope = CursorScope::Account;
    let store = Arc::new(InMemoryCheckpointStore::default());
    let engine = SyncEngine::builder(Arc::clone(&store) as Arc<dyn CheckpointStore>)
        .config(config())
        .build()
        .expect("engine config is valid");
    let ready = Arc::new(AtomicBool::new(false));
    let factory: Arc<dyn AccountFactory> = Arc::new(common::StubFactory::queue(vec![Arc::new(
        token_stub(&scope, Arc::clone(&ready)),
    )]));
    engine
        .attach(account_id.clone(), factory)
        .await
        .expect("attach succeeds");
    let mut events = engine
        .account_changes_stream(&account_id)
        .expect("attached account has a change stream");

    ready.store(true, Ordering::Relaxed);

    // Give the producer time to fill the numbered queue and try one more page.
    tokio::time::sleep(Duration::from_secs(2)).await;

    let mut seen: HashSet<u32> = HashSet::new();
    let mut durable_acks = 0_usize;
    tokio::time::timeout(Duration::from_secs(30), async {
        while durable_acks < 8 {
            let event = events.recv().await.expect("the broadcast stays open");
            assert!(
                !is_lag(&event),
                "an acknowledging receiver must never lose live batches to ring overflow"
            );
            for id in object_ids(&event) {
                let n: u32 = id
                    .strip_prefix("obj")
                    .and_then(|n| n.parse().ok())
                    .expect("id");
                seen.insert(n);
            }
            let Some(token) = event.ack_token().cloned() else {
                continue;
            };
            if engine.ack(&account_id, token).await.expect("ack") == AckOutcome::Durable {
                durable_acks += 1;
            }
            let durable = store
                .get_change_cursor(&account_id, &scope)
                .await
                .expect("store read")
                .map_or(0, |cursor| position(&cursor));
            let missing: Vec<u32> = (1..=durable).filter(|n| !seen.contains(n)).collect();
            assert!(
                missing.is_empty(),
                "the durable cursor s{durable} steps over objects the consumer never saw: \
                 {missing:?}"
            );
        }
    })
    .await
    .expect("acknowledged live batches must keep arriving after the consumer stalls");
    let top = seen.iter().copied().max().unwrap_or(0);
    let gaps: Vec<u32> = (1..=top).filter(|n| !seen.contains(n)).collect();
    assert!(gaps.is_empty(), "objects never delivered: {gaps:?}");

    engine.detach(&account_id).await.expect("detach succeeds");
}

async fn next_live_event(events: &mut bifrost_sync::ChangesReceiver) -> MultiplexerEvent {
    loop {
        let event = events.recv().await.expect("change stream open");
        assert!(!is_lag(&event));
        if matches!(event.checkpoint, Some(Checkpoint::Change(_))) {
            return event;
        }
    }
}

/// The second numbered receiver has no acknowledgement duties, but it still
/// owns unread copies. Acknowledging from the fast receiver cannot free them.
#[tokio::test(start_paused = true)]
async fn live_backpressure_follows_the_slowest_numbered_reader() {
    let account_id = AccountId("slow-numbered-reader".to_owned());
    let scope = CursorScope::Account;
    let mut config = config();
    config.budget.global = 1;
    let engine = SyncEngine::builder(Arc::new(InMemoryCheckpointStore::default()))
        .config(config)
        .build()
        .expect("engine config is valid");
    let ready = Arc::new(AtomicBool::new(false));
    let factory = Arc::new(common::StubFactory::queue(vec![Arc::new(token_stub(
        &scope,
        Arc::clone(&ready),
    ))]));
    engine
        .attach(account_id.clone(), factory)
        .await
        .expect("attach");
    let mut fast = engine
        .account_changes_stream(&account_id)
        .expect("fast reader");
    let mut slow = engine
        .account_changes_stream(&account_id)
        .expect("slow reader");

    ready.store(true, Ordering::Relaxed);

    for n in 1..=RING {
        let event = next_live_event(&mut fast).await;
        assert_eq!(object_ids(&event), [format!("obj{n}")]);
        assert_eq!(
            engine
                .ack(&account_id, event.ack_token().expect("publication").clone())
                .await
                .expect("ack"),
            AckOutcome::Durable
        );
    }

    tokio::time::sleep(Duration::from_secs(2)).await;
    while let Ok(event) = fast.try_recv() {
        assert!(!is_lag(&event));
        assert!(
            object_ids(&event).is_empty(),
            "the slow reader still holds both slots"
        );
    }
    let scheduler = engine.scheduler();
    let permit = tokio::time::timeout(
        Duration::from_secs(1),
        scheduler.admit(
            account_id.clone(),
            bifrost_types::Priority::Normal,
            bifrost_sync::scheduler::lanes::WorkKind::Sync,
        ),
    )
    .await
    .expect("the parked producer released the only scheduler permit")
    .expect("scheduler still running");
    drop(permit);

    assert_eq!(object_ids(&next_live_event(&mut slow).await), ["obj1"]);
    assert_eq!(
        object_ids(&next_live_event(&mut fast).await),
        [format!("obj{}", RING + 1)]
    );
    engine.detach(&account_id).await.expect("detach");
}

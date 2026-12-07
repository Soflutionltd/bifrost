//! The real engine drives an in-process account under the attachment's spans.

mod common;

use std::sync::{Arc, Mutex};

use bifrost_sync::{InMemoryCheckpointStore, SyncEngine};
use bifrost_types::{
    AccountError, AccountFactory, AccountFuture, AccountId, CoverageDomain, CursorScope,
    InventoryCompletion, InventoryEvent, OpenedAccount, PartitionEnd,
};
use tokio::sync::Notify;
use tracing::Instrument as _;

struct LogWriter(Arc<Mutex<Vec<u8>>>);

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogWriter {
    type Writer = tracing_subscriber::fmt::writer::MutexGuardWriter<'a, Vec<u8>>;

    fn make_writer(&'a self) -> Self::Writer {
        self.0.as_ref().make_writer()
    }
}

struct ObservedFactory(common::StubFactory);

impl AccountFactory for ObservedFactory {
    fn open(&self, account_id: AccountId) -> AccountFuture<Result<OpenedAccount, AccountError>> {
        tracing::info!("provider open");
        self.0.open(account_id)
    }
}

fn account(close_label: &'static str) -> common::StubAccount {
    let mut account = common::StubAccount::new(vec![CursorScope::Account]);
    account.lanes.lifecycle.close = Some(Arc::new(move || {
        Box::pin(async move {
            tracing::info!(close_label, "provider close");
            Ok(())
        })
    }));
    account
}

#[tokio::test(start_paused = true)]
async fn engine_telemetry_follows_the_attachment_through_workers_reopen_and_detach() {
    let output = Arc::new(Mutex::new(Vec::new()));
    // Spawned workers use this runtime's thread-local subscriber.
    let _subscriber = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(LogWriter(Arc::clone(&output)))
            .without_time()
            .with_ansi(false)
            .finish(),
    );
    let polled = Arc::new(Notify::new());
    let partitioned = Arc::new(Notify::new());
    let mut initial = account("initial");
    initial.changes_hook = Some(Arc::new({
        let polled = Arc::clone(&polled);
        move |_| {
            tracing::info!("provider poll");
            polled.notify_one();
            Vec::new()
        }
    }));
    initial.partition_hook = Some(Arc::new({
        let partitioned = Arc::clone(&partitioned);
        move |scope, _| {
            tracing::info!("provider partition");
            partitioned.notify_one();
            vec![InventoryEvent::Done(InventoryCompletion::complete(
                CoverageDomain::full(scope.clone()),
                None,
                PartitionEnd::Exhausted,
            ))]
        }
    }));

    let factory: Arc<dyn AccountFactory> =
        Arc::new(ObservedFactory(common::StubFactory::queue(vec![
            Arc::new(initial),
            Arc::new(account("replacement")),
            Arc::new(account("successor")),
        ])));
    let engine = SyncEngine::builder(Arc::new(InMemoryCheckpointStore::new()))
        .build()
        .expect("default engine config");
    let id = AccountId("telemetry-test-account".into());

    async {
        engine
            .attach(id.clone(), Arc::clone(&factory))
            .await
            .unwrap();
        let changes = engine.account_changes_stream(&id).unwrap();
        tokio::join!(polled.notified(), partitioned.notified());
        drop(changes);
        engine.reattach(&id).await.unwrap();
        engine.detach(&id).await.unwrap();
        engine.attach(id.clone(), factory).await.unwrap();
        engine.detach(&id).await.unwrap();
    }
    .instrument(tracing::info_span!("consumer"))
    .await;

    let log = String::from_utf8(output.lock().unwrap().clone()).unwrap();
    let opens: Vec<_> = log
        .lines()
        .filter(|line| line.contains("provider open"))
        .collect();
    assert_eq!(opens.len(), 3, "{log}");
    let attachment = |line: &str| -> u64 {
        assert!(
            line.contains(
                "INFO bifrost.sync.account{account_id=telemetry-test-account attachment="
            ),
            "{line}"
        );
        line.split_once("attachment=")
            .unwrap()
            .1
            .split('}')
            .next()
            .unwrap()
            .parse()
            .unwrap()
    };
    let first = attachment(opens[0]);
    assert_eq!(attachment(opens[1]), first, "{log}");
    let successor = attachment(opens[2]);
    assert_ne!(successor, first, "{log}");

    for (message, role, span) in [
        ("provider poll", "Multiplexer", "bifrost.sync.changes"),
        (
            "provider partition",
            "BackfillOrchestrator",
            "bifrost.sync.backfill",
        ),
    ] {
        let work: Vec<_> = log.lines().filter(|line| line.contains(message)).collect();
        assert!(!work.is_empty(), "{log}");
        for line in work {
            assert_eq!(attachment(line), first, "{log}");
            assert!(
                line.contains(&format!(
                    "}}:bifrost.sync.worker{{role={role}}}:{span}{{scope=Account}}:"
                )),
                "{line}"
            );
            assert!(!line.contains("generation"), "{line}");
        }
    }

    for (label, expected) in [("replacement", first), ("successor", successor)] {
        let close = log
            .lines()
            .find(|line| line.contains(&format!("provider close close_label=\"{label}\"")))
            .expect("provider closes during detach");
        assert_eq!(attachment(close), expected, "{log}");
    }
}

use super::*;
use std::cell::RefCell;
use std::io;
use std::sync::Once;
use tracing::Instrument as _;
use tracing_subscriber::fmt::format::FmtSpan;

struct LogWriter;

thread_local! {
    static CAPTURE: RefCell<Option<Vec<u8>>> = const { RefCell::new(None) };
}

impl io::Write for LogWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        CAPTURE.with_borrow_mut(|capture| {
            if let Some(output) = capture {
                output.extend_from_slice(bytes);
            }
        });
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn start_capture() {
    static SUBSCRIBER: Once = Once::new();
    // Callsite interest is shared with parallel unit tests. Install one
    // subscriber for the harness and capture only this runtime's thread.
    SUBSCRIBER.call_once(|| {
        tracing::subscriber::set_global_default(
            tracing_subscriber::fmt()
                .with_writer(|| LogWriter)
                .without_time()
                .with_ansi(false)
                .with_max_level(tracing::Level::DEBUG)
                .with_span_events(FmtSpan::CLOSE)
                .finish(),
        )
        .expect("test subscriber");
    });
    // A parallel test thread can register a callsite this test later hits
    // (the token_refresh span, the auth events) while the global default is
    // being installed, and cache `Interest::never` from the empty dispatcher
    // list. Re-evaluate every registered callsite now that the subscriber is
    // in place, so a stale cache cannot silently drop lines from the capture.
    tracing::callsite::rebuild_interest_cache();
    CAPTURE.set(Some(Vec::new()));
}

fn finish_capture() -> String {
    String::from_utf8(CAPTURE.take().expect("capture started")).expect("tracing emits UTF-8")
}

#[tokio::test(start_paused = true)]
async fn token_refresh_telemetry_counts_flights_and_keeps_them_at_the_root() {
    start_capture();
    #[cfg(feature = "metrics")]
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    #[cfg(feature = "metrics")]
    let _recorder = metrics::set_default_local_recorder(&recorder);

    async {
        let source = Arc::new(ControlledRefreshSource {
            calls: AtomicUsize::new(0),
            release_replacement: Arc::new(Notify::new()),
        });
        let refresher = OAuthRefresher::new(Arc::clone(&source) as Arc<dyn TokenSource>);
        let rejected = refresher.token().await.expect("initial refresh");
        // Both caller polls run before releasing the shared issuer flight.
        let (first, second, ()) = tokio::join!(
            biased;
            refresher.force_refresh_if_unchanged(&rejected),
            refresher.force_refresh_if_unchanged(&rejected),
            async { source.release_replacement.notify_one() },
        );
        assert_eq!(first.unwrap().as_str(), second.unwrap().as_str());
        assert_eq!(source.calls.load(Ordering::SeqCst), 2);

        let transient = OAuthRefresher::new(Arc::new(FailingRefreshSource {
            calls: AtomicUsize::new(0),
        }));
        assert!(transient.token().await.is_err());

        let fallback = OAuthRefresher::new(Arc::new(FailingRefreshSource {
            calls: AtomicUsize::new(0),
        }));
        *fallback.state.lock().await = RefreshState::Fresh {
            token: AccessToken::new(
                "private-fallback",
                Some(Instant::now() + Duration::from_secs(30)),
            ),
            refreshed_at: tokio::time::Instant::now(),
            refresh_not_before: None,
        };
        assert_eq!(fallback.token().await.unwrap().as_str(), "private-fallback");

        let terminal = OAuthRefresher::new(Arc::new(TerminalRefreshSource {
            calls: AtomicUsize::new(0),
        }));
        assert!(terminal.token().await.is_err());
    }
    .instrument(tracing::info_span!("caller"))
    .await;

    let log = finish_capture();
    for secret in [
        "token-1",
        "token-2",
        "private-fallback",
        "transient refresh failure",
        "invalid_grant",
    ] {
        assert!(!log.contains(secret), "{log}");
    }
    for (message, count) in [
        ("starting a token refresh", 5),
        ("joined an in-flight token refresh", 1),
    ] {
        let events: Vec<_> = log.lines().filter(|line| line.contains(message)).collect();
        assert_eq!(events.len(), count, "{log}");
        assert!(
            events
                .iter()
                .all(|line| line.contains("DEBUG caller: bifrost.net.auth:")),
            "{log}"
        );
    }
    let flights: Vec<_> = log
        .lines()
        .filter(|line| line.contains("bifrost.net.token_refresh{"))
        .collect();
    assert_eq!(flights.len(), 10, "{log}");
    assert!(
        flights.iter().all(|line| !line.contains("caller:")),
        "{log}"
    );
    for (outcome, level, message, error, count) in [
        ("refreshed", "DEBUG", "token refresh ended", "", 2),
        (
            "failed_kept_token",
            "WARN",
            "token refresh failed",
            "error=\"network\" consecutive_failures=0",
            1,
        ),
        (
            "failed",
            "WARN",
            "token refresh failed",
            "error=\"network\" consecutive_failures=1",
            1,
        ),
        (
            "failed_terminal",
            "WARN",
            "token refresh failed",
            "error=\"status\" consecutive_failures=1",
            1,
        ),
    ] {
        let field = format!("outcome=\"{outcome}\"");
        let matching = |line: &&str| line.contains("bifrost.net.auth:") && line.contains(&field);
        assert_eq!(
            flights
                .iter()
                .copied()
                .filter(matching)
                .filter(|line| line.contains("close"))
                .count(),
            count,
            "{log}"
        );
        assert_eq!(
            flights
                .iter()
                .copied()
                .filter(matching)
                .filter(|line| line.contains(level)
                    && line.contains(message)
                    && line.contains(error))
                .count(),
            count,
            "{log}"
        );
    }

    #[cfg(feature = "metrics")]
    #[expect(
        clippy::mutable_key_type,
        reason = "metrics 0.25 Key caches its hash in a cell; the map is only compared"
    )]
    {
        use metrics_util::debugging::DebugValue;
        use metrics_util::{CompositeKey, MetricKind};
        let actual: std::collections::HashMap<_, _> = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, _, _, value)| (key, value))
            .collect();
        let expected = [
            ("refreshed", 2),
            ("failed_kept_token", 1),
            ("failed", 1),
            ("failed_terminal", 1),
        ]
        .into_iter()
        .map(|(outcome, count)| {
            let key = metrics::Key::from_parts(
                "bifrost_net_token_refreshes_total",
                &[("outcome", outcome)],
            );
            (
                CompositeKey::new(MetricKind::Counter, key),
                DebugValue::Counter(count),
            )
        })
        .collect();
        assert_eq!(actual, expected);
    }
}

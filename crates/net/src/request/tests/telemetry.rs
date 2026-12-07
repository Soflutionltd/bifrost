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
    CAPTURE.set(Some(Vec::new()));
}

fn finish_capture() -> String {
    String::from_utf8(CAPTURE.take().expect("capture started")).expect("tracing emits UTF-8")
}

#[tokio::test(start_paused = true)]
async fn request_telemetry_tracks_wire_attempts_and_handoff() {
    start_capture();
    // A current-thread runtime also keeps the recorder in scope across polls.
    #[cfg(feature = "metrics")]
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    #[cfg(feature = "metrics")]
    let _recorder = metrics::set_default_local_recorder(&recorder);

    let mut short_wait = HeaderMap::new();
    short_wait.insert(RETRY_AFTER, hv("2"));
    let mut long_wait = HeaderMap::new();
    long_wait.insert(RETRY_AFTER, hv("120"));
    let script = ScriptedDispatch::new([
        Canned::Error(Error::Network {
            message: "private-transport-text".to_owned(),
            transmission_state: TransmissionState::Unsent,
            source: None,
        }),
        canned_with_headers(
            StatusCode::SERVICE_UNAVAILABLE,
            short_wait.clone(),
            b"private-retry-body",
        ),
        canned(StatusCode::OK, b"private-response-body"),
        canned_with_headers(
            StatusCode::TOO_MANY_REQUESTS,
            long_wait,
            b"private-wait-body",
        ),
        canned(StatusCode::NO_CONTENT, b""),
        canned_with_headers(
            StatusCode::SERVICE_UNAVAILABLE,
            short_wait,
            b"private-cancelled-body",
        ),
    ]);
    let account = scripted_account(
        &script,
        NetConfig::default(),
        vec![RateLimit {
            host: "configured.test".into(),
            quota_scope: crate::QuotaScope::HostOnly,
            quota_per_second: 100.0,
            cost_default: 1,
            burst: 10,
        }],
        RetryPolicy {
            max_attempts: 3,
            ..two_attempts()
        },
    );

    async {
        account
            .get("https://configured.test/private-path?q=private-query")
            .without_bearer_auth()
            .header("x-private", "private-header-value")
            .work_class(bifrost_types::WorkClass::Interactive)
            .send()
            .await
            .expect("two retries then a buffered response");

        let context = bifrost_types::TraceContext::parse(
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            Some("vendor=private-tracestate"),
        )
        .unwrap();
        assert!(
            context
                .scope(account.get("https://private-undeclared.test/wait").send())
                .await
                .is_err()
        );

        let response = account
            .get("https://private-undeclared.test/stream")
            .send_streaming()
            .await
            .expect("streaming header handoff");
        drop(response);

        // Drop during the absorbed wait. It counts as a retry decision,
        // but it must not register a completed wait.
        let mut pending = Box::pin(
            account
                .get("https://private-undeclared.test/pending")
                .send(),
        );
        assert!(futures::poll!(&mut pending).is_pending());
        drop(pending);
    }
    .instrument(tracing::info_span!("consumer"))
    .await;

    let log = finish_capture();
    assert!(!log.contains("private-"), "{log}");
    let requests = script.requests();
    assert_eq!(requests.len(), 6);
    let attempt_events: Vec<_> = log
        .lines()
        .filter(|line| {
            line.contains("attempt answered") || line.contains("attempt failed in transport")
        })
        .collect();
    assert_eq!(attempt_events.len(), 6, "{log}");
    for (index, (event, request)) in attempt_events[..3].iter().zip(&requests[..3]).enumerate() {
        let wire = sent_traceparent(request).unwrap();
        let context = bifrost_types::TraceContext::parse(&wire, None).unwrap();
        assert!(
            event.contains(&format!("trace_id=\"{}\"", context.trace_id_hex())),
            "{event}"
        );
        assert!(
            event.contains(&format!(
                "attempt_span_id=\"{}\"",
                bifrost_types::trace_context::encode_hex(&context.parent_id())
            )),
            "{event}"
        );
        assert!(event.contains(&format!("attempt={}", index + 1)), "{event}");
    }
    for fields in [
        &["DEBUG", "attempt failed in transport", "error=\"network\""][..],
        &["DEBUG", "attempt answered", "status=503"],
        &[
            "INFO",
            "retrying",
            "reason=\"transport\"",
            "after_attempt=1",
            "wait_ms=0",
            "wait_source=\"backoff\"",
        ],
        &[
            "INFO",
            "retrying",
            "reason=\"status\"",
            "after_attempt=2",
            "status=503",
            "wait_ms=2000",
            "wait_source=\"retry_after\"",
        ],
        &[
            "INFO",
            "server wait returned to the caller",
            "status=429",
            "wait_ms=120000",
        ],
        &[
            "DEBUG",
            "request ended",
            "consumer:bifrost.net.request",
            "method=\"GET\"",
            "class=Interactive",
            "host=\"configured.test\"",
            "trace_mode=\"generated\"",
            "attempts=3",
            "status=200",
            "outcome=\"response\"",
        ],
        &[
            "INFO",
            "request failed",
            "trace_mode=\"inherited\"",
            "trace_id=\"4bf92f3577b34da6a3ce929d0e0e4736\"",
            "attempts=1",
            "status=429",
            "outcome=\"rate_limited\"",
        ],
        &[
            "DEBUG",
            "request ended",
            "status=204",
            "outcome=\"response\"",
        ],
        &[
            "DEBUG",
            "request ended",
            "attempts=1",
            "outcome=\"cancelled\"",
        ],
        &["DEBUG", "buffered body drained", "outcome=\"complete\""],
    ] {
        assert!(
            log.lines().any(|line| line.contains("bifrost.net.request:")
                && fields.iter().all(|field| line.contains(field))),
            "missing {fields:?} in:\n{log}"
        );
    }
    assert_eq!(log.matches("buffered body drained").count(), 1, "{log}");
    // The streamed body dropped unread ends once, on its own span, which
    // carries the exchange's trace id rather than holding the request open.
    let streamed: Vec<_> = log
        .lines()
        .filter(|line| line.contains("streamed body ended"))
        .collect();
    assert_eq!(streamed.len(), 1, "{log}");
    let wire = sent_traceparent(&requests[4]).unwrap();
    let context = bifrost_types::TraceContext::parse(&wire, None).unwrap();
    for field in [
        "consumer:bifrost.net.body",
        "outcome=\"dropped\"",
        "method=\"GET\"",
    ] {
        assert!(streamed[0].contains(field), "{field} in {}", streamed[0]);
    }
    assert!(
        streamed[0].contains(&format!("trace_id=\"{}\"", context.trace_id_hex())),
        "{}",
        streamed[0]
    );
    assert_eq!(log.matches("request ended").count(), 3, "{log}");
    assert_eq!(
        log.lines()
            .filter(|line| line.contains("INFO")
                && line.contains("bifrost.net.request: close")
                && !line.contains("bifrost.net.body"))
            .count(),
        4,
        "{log}"
    );
    // The body span shares the request target and closes once, at its end.
    assert_eq!(
        log.lines()
            .filter(|line| line.contains("bifrost.net.body")
                && line.contains("bifrost.net.request: close"))
            .count(),
        1,
        "{log}"
    );

    #[cfg(feature = "metrics")]
    assert_request_metrics(&recorder);
}

#[cfg(feature = "metrics")]
#[expect(
    clippy::mutable_key_type,
    reason = "metrics 0.25 Key caches its hash in a cell; the map is only compared"
)]
fn assert_request_metrics(recorder: &metrics_util::debugging::DebuggingRecorder) {
    use metrics_util::debugging::DebugValue;
    use metrics_util::{CompositeKey, MetricKind};
    use std::collections::HashMap;

    let actual: HashMap<_, _> = recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, _, _, value)| (key, value))
        .collect();

    type Counter = (&'static str, &'static [(&'static str, &'static str)], u64);
    let counters: &[Counter] = &[
        (
            "exchanges",
            &[
                ("method", "GET"),
                ("outcome", "response"),
                ("status", "2xx"),
            ],
            2,
        ),
        (
            "exchanges",
            &[
                ("method", "GET"),
                ("outcome", "rate_limited"),
                ("status", "4xx"),
            ],
            1,
        ),
        (
            "exchanges",
            &[
                ("method", "GET"),
                ("outcome", "cancelled"),
                ("status", "none"),
            ],
            1,
        ),
        (
            "attempts",
            &[("method", "GET"), ("result", "transport_error")],
            1,
        ),
        ("attempts", &[("method", "GET"), ("result", "5xx")], 2),
        ("attempts", &[("method", "GET"), ("result", "4xx")], 1),
        ("attempts", &[("method", "GET"), ("result", "2xx")], 2),
        ("retries", &[("reason", "transport")], 1),
        ("retries", &[("reason", "status")], 2),
        ("returned_waits", &[("status", "4xx")], 1),
        ("buffered_bodies", &[("outcome", "complete")], 1),
        ("streamed_bodies", &[("outcome", "dropped")], 1),
    ];
    let mut expected = HashMap::new();
    for (name, labels, value) in counters {
        let key = metrics::Key::from_parts(format!("bifrost_net_{name}_total"), *labels);
        expected.insert(
            CompositeKey::new(MetricKind::Counter, key),
            DebugValue::Counter(*value),
        );
    }
    for (source, seconds) in [("backoff", 0.0), ("retry_after", 2.0)] {
        let key =
            metrics::Key::from_parts("bifrost_net_absorbed_wait_seconds", &[("source", source)]);
        expected.insert(
            CompositeKey::new(MetricKind::Histogram, key),
            DebugValue::Histogram(vec![seconds.into()]),
        );
    }
    assert_eq!(actual, expected);
}

#[tokio::test(start_paused = true)]
async fn request_telemetry_keeps_one_trace_across_auth_retry_and_redirect() {
    start_capture();
    let mut redirect = HeaderMap::new();
    redirect.insert(LOCATION, hv("/home"));
    let script = ScriptedDispatch::new([
        canned(StatusCode::UNAUTHORIZED, b""),
        canned_with_headers(StatusCode::TEMPORARY_REDIRECT, redirect, b""),
        canned(StatusCode::OK, b""),
    ]);
    let account = scripted_account(&script, NetConfig::default(), Vec::new(), two_attempts());
    let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    account
        .get("https://trace.test/start")
        .header("traceparent", parent)
        .header("tracestate", "vendor=private-state")
        .send()
        .await
        .expect("refresh and follow the same-origin redirect");

    let log = finish_capture();
    assert!(!log.contains("private-state"), "{log}");
    let requests = script.requests();
    assert_eq!(requests.len(), 3);
    for request in &requests {
        assert_eq!(sent_traceparent(request).as_deref(), Some(parent));
        assert_eq!(request.headers["tracestate"], "vendor=private-state");
    }
    let retries: Vec<_> = log
        .lines()
        .filter(|line| line.contains("retrying"))
        .collect();
    assert_eq!(retries.len(), 2, "{log}");
    for (event, reason, status) in [
        (retries[0], "auth_refresh", 401),
        (retries[1], "redirect", 307),
    ] {
        for field in [
            "INFO".to_owned(),
            "trace_mode=\"explicit\"".to_owned(),
            "trace_id=\"4bf92f3577b34da6a3ce929d0e0e4736\"".to_owned(),
            format!("reason=\"{reason}\""),
            format!("status={status}"),
        ] {
            assert!(event.contains(&field), "missing {field}: {event}");
        }
        assert!(
            !event.contains("wait_ms=") && !event.contains("wait_source="),
            "{event}"
        );
    }
    assert_eq!(log.matches("request ended").count(), 1, "{log}");
    assert!(
        log.lines()
            .any(|line| line.contains("request ended") && line.contains("attempts=3")),
        "{log}"
    );
}

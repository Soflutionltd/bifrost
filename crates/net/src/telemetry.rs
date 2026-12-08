//! Request telemetry: the `bifrost.net.request` span, its per-attempt events,
//! and (with the `metrics` feature) the request counters and wait histograms.
//!
//! What is recorded is chosen so no credential or user datum leaves through
//! it: the method, the host only when the account declared it in a
//! `RateLimit` (a configured literal, never a host expanded from a provider
//! template), status codes, typed error kinds (`Error::kind_name`), attempt
//! numbers, waits, the work class and the trace ids this exchange sent. Never
//! a path, query, header value, body, `tracestate` or foreign error text.
//! Account identity is not net's to know: a request nests under whatever span
//! is current, which in the sync engine is the account's.
//!
//! Every name here is documented in `reference/net/observability.md`.

use std::time::Duration;

use reqwest::{Method, StatusCode};

use crate::Error;

/// Log target of every request event.
pub(crate) const TARGET: &str = "bifrost.net.request";

/// A bounded label for a method: the standard ones by name, else `other`.
pub(crate) fn method_label(method: &Method) -> &'static str {
    match *method {
        Method::GET => "GET",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::PATCH => "PATCH",
        Method::DELETE => "DELETE",
        Method::HEAD => "HEAD",
        Method::OPTIONS => "OPTIONS",
        _ => match method.as_str() {
            "PROPFIND" => "PROPFIND",
            "PROPPATCH" => "PROPPATCH",
            "REPORT" => "REPORT",
            "MKCOL" => "MKCOL",
            "MKCALENDAR" => "MKCALENDAR",
            "MOVE" => "MOVE",
            "COPY" => "COPY",
            _ => "other",
        },
    }
}

/// `1xx` .. `5xx`, a bounded label for a status.
#[cfg_attr(not(feature = "metrics"), allow(dead_code))]
pub(crate) fn status_class(status: StatusCode) -> &'static str {
    match status.as_u16() / 100 {
        1 => "1xx",
        2 => "2xx",
        3 => "3xx",
        4 => "4xx",
        _ => "5xx",
    }
}

/// The span of one logical exchange. Its fields are filled as the exchange
/// learns them.
pub(crate) fn exchange_span(method: &Method, class: bifrost_types::WorkClass) -> tracing::Span {
    tracing::info_span!(
        target: TARGET,
        "bifrost.net.request",
        method = method_label(method),
        class = ?class,
        host = tracing::field::Empty,
        trace_mode = tracing::field::Empty,
        trace_id = tracing::field::Empty,
        attempts = tracing::field::Empty,
        status = tracing::field::Empty,
        outcome = tracing::field::Empty,
    )
}

/// Why another wire attempt follows.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RetryReason {
    /// A replayable transport failure.
    Transport,
    /// A retryable status.
    Status,
    /// A 401 answered by a token refresh.
    AuthRefresh,
    /// A followed redirect.
    Redirect,
}

impl RetryReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::Transport => "transport",
            Self::Status => "status",
            Self::AuthRefresh => "auth_refresh",
            Self::Redirect => "redirect",
        }
    }
}

/// Where a chosen wait came from.
#[derive(Debug, Clone, Copy)]
pub(crate) enum WaitSource {
    /// The server's `Retry-After` (never shorter than local backoff).
    Server,
    /// Local exponential backoff.
    Backoff,
}

impl WaitSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::Server => "retry_after",
            Self::Backoff => "backoff",
        }
    }
}

/// One wire attempt was answered.
pub(crate) fn attempt_answered(
    method: &Method,
    attempt: u32,
    status: StatusCode,
    span_id: Option<&str>,
) {
    tracing::debug!(
        target: TARGET,
        attempt,
        status = status.as_u16(),
        attempt_span_id = span_id,
        "attempt answered"
    );
    #[cfg(feature = "metrics")]
    metrics::counter!(
        "bifrost_net_attempts_total",
        "method" => method_label(method),
        "result" => status_class(status),
    )
    .increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = method;
}

/// One wire attempt failed below HTTP.
pub(crate) fn attempt_failed(method: &Method, attempt: u32, error: &Error, span_id: Option<&str>) {
    tracing::debug!(
        target: TARGET,
        attempt,
        error = error.kind_name(),
        attempt_span_id = span_id,
        "attempt failed in transport"
    );
    #[cfg(feature = "metrics")]
    metrics::counter!(
        "bifrost_net_attempts_total",
        "method" => method_label(method),
        "result" => "transport_error",
    )
    .increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = method;
}

/// Another attempt is about to be made, after `wait` (none for an immediate
/// retry).
pub(crate) fn retrying(
    reason: RetryReason,
    attempt: u32,
    wait: Option<(Duration, WaitSource)>,
    status: Option<StatusCode>,
) {
    let (wait_ms, wait_source) = match wait {
        Some((wait, source)) => (
            Some(u64::try_from(wait.as_millis()).unwrap_or(u64::MAX)),
            Some(source.as_str()),
        ),
        None => (None, None),
    };
    tracing::info!(
        target: TARGET,
        reason = reason.as_str(),
        after_attempt = attempt,
        status = status.map(|s| s.as_u16()),
        wait_ms,
        wait_source,
        "retrying"
    );
    #[cfg(feature = "metrics")]
    metrics::counter!("bifrost_net_retries_total", "reason" => reason.as_str()).increment(1);
}

/// A chosen wait was slept in full; `elapsed` is the time actually spent.
pub(crate) fn waited(source: WaitSource, elapsed: Duration) {
    #[cfg(feature = "metrics")]
    metrics::histogram!("bifrost_net_absorbed_wait_seconds", "source" => source.as_str())
        .record(elapsed.as_secs_f64());
    #[cfg(not(feature = "metrics"))]
    let _ = (source, elapsed);
}

/// A server wait too long to absorb (or past the deadline) was returned to
/// the caller instead of slept.
pub(crate) fn wait_returned(status: StatusCode, wait: Duration) {
    tracing::info!(
        target: TARGET,
        status = status.as_u16(),
        wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
        "server wait returned to the caller"
    );
    #[cfg(feature = "metrics")]
    metrics::counter!(
        "bifrost_net_returned_waits_total",
        "status" => status_class(status),
    )
    .increment(1);
}

/// How an exchange ended at header handoff.
pub(crate) enum ExchangeEnd<'a> {
    /// A response was handed to the caller (any status it accepts as data).
    Response(StatusCode),
    /// The exchange failed.
    Failed(&'a Error),
    /// The exchange future was dropped before it finished.
    Cancelled,
}

/// Record the end of an exchange on its span, log it and count it.
pub(crate) fn exchange_ended(span: &tracing::Span, method: &Method, end: &ExchangeEnd<'_>) {
    let (outcome, status) = match end {
        ExchangeEnd::Response(status) => ("response", Some(*status)),
        ExchangeEnd::Failed(error) => (error.kind_name(), final_status(error)),
        ExchangeEnd::Cancelled => ("cancelled", None),
    };
    span.record("outcome", outcome);
    if let Some(status) = status {
        span.record("status", status.as_u16());
    }
    match end {
        ExchangeEnd::Failed(_) => tracing::info!(
            target: TARGET,
            parent: span,
            outcome,
            status = status.map(|s| s.as_u16()),
            "request failed"
        ),
        _ => tracing::debug!(
            target: TARGET,
            parent: span,
            outcome,
            status = status.map(|s| s.as_u16()),
            "request ended"
        ),
    }
    #[cfg(feature = "metrics")]
    metrics::counter!(
        "bifrost_net_exchanges_total",
        "method" => method_label(method),
        "outcome" => outcome,
        "status" => status.map_or("none", status_class),
    )
    .increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = method;
}

/// How a buffered body drain ended.
pub(crate) fn body_drained(span: &tracing::Span, outcome: Result<(), &Error>) {
    let outcome = match outcome {
        Ok(()) => "complete",
        Err(error) => error.kind_name(),
    };
    tracing::debug!(target: TARGET, parent: span, outcome, "buffered body drained");
    #[cfg(feature = "metrics")]
    metrics::counter!("bifrost_net_buffered_bodies_total", "outcome" => outcome).increment(1);
}

/// Observe how a body handed to the caller as a stream ends: `complete` on
/// the first observed end of stream, the error's kind on the first yielded
/// error, `dropped` when the caller drops it before either (never polled
/// included). Exactly one outcome per body.
///
/// The end is recorded on its own `bifrost.net.body` span, made here while
/// the request span is still live: it follows from the request span and
/// carries the exchange's `trace_id`, so the two correlate in any exporter
/// without holding the request span open for the body's lifetime (its close
/// stays the header handoff its fields describe). The span is released at the
/// terminal outcome, so a caller retaining a finished stream holds nothing.
///
/// A consumer that stops reading after the last chunk it wanted, without
/// polling the end of stream, reads as `dropped`: only an observed end is
/// `complete`.
pub(crate) fn observe_streamed_body(
    request: &tracing::Span,
    method: &Method,
    trace_id: Option<&str>,
    body: crate::ByteStream,
) -> crate::ByteStream {
    let span = tracing::info_span!(
        target: TARGET,
        "bifrost.net.body",
        method = method_label(method),
        trace_id,
    );
    span.follows_from(request);
    Box::pin(StreamedBody {
        body,
        span: Some(span),
    })
}

struct StreamedBody {
    body: crate::ByteStream,
    span: Option<tracing::Span>,
}

impl StreamedBody {
    fn finish(&mut self, outcome: &'static str) {
        if let Some(span) = self.span.take() {
            streamed_body_ended(&span, outcome);
        }
    }
}

impl futures::Stream for StreamedBody {
    type Item = Result<bytes::Bytes, Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let polled = self.body.as_mut().poll_next(cx);
        match &polled {
            std::task::Poll::Ready(None) => self.finish("complete"),
            std::task::Poll::Ready(Some(Err(error))) => self.finish(error.kind_name()),
            _ => {}
        }
        polled
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.body.size_hint()
    }
}

impl Drop for StreamedBody {
    fn drop(&mut self) {
        self.finish("dropped");
    }
}

fn streamed_body_ended(span: &tracing::Span, outcome: &'static str) {
    tracing::debug!(target: TARGET, parent: span, outcome, "streamed body ended");
    #[cfg(feature = "metrics")]
    metrics::counter!("bifrost_net_streamed_bodies_total", "outcome" => outcome).increment(1);
}

fn final_status(error: &Error) -> Option<StatusCode> {
    match error {
        Error::AttemptHistory { source, .. } => final_status(source),
        Error::Status { code, .. } => Some(*code),
        Error::UnexpectedResponse { response }
        | Error::RateLimited {
            final_response: response,
        }
        | Error::ProxyAuthenticationResponse {
            final_response: response,
        }
        | Error::UnauthenticatedRedirectHop {
            final_response: response,
            ..
        } => Some(response.status),
        Error::RetryBudgetExhausted { final_response, .. }
        | Error::AuthLost { final_response, .. } => final_response.as_ref().map(|r| r.status),
        _ => None,
    }
}

/// Ends an exchange as cancelled if it is dropped before it ends otherwise.
pub(crate) struct ExchangeGuard {
    pub(crate) span: tracing::Span,
    pub(crate) method: Method,
    pub(crate) ended: bool,
}

impl ExchangeGuard {
    pub(crate) fn end(mut self, end: &ExchangeEnd<'_>) {
        self.ended = true;
        exchange_ended(&self.span, &self.method, end);
    }
}

impl Drop for ExchangeGuard {
    fn drop(&mut self) {
        if !self.ended {
            exchange_ended(&self.span, &self.method, &ExchangeEnd::Cancelled);
        }
    }
}

#[cfg(all(test, feature = "metrics"))]
mod tests {
    use super::*;
    use futures::StreamExt as _;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use metrics_util::{CompositeKey, MetricKind};

    fn body(items: Vec<Result<bytes::Bytes, Error>>) -> crate::ByteStream {
        observe_streamed_body(
            &tracing::Span::none(),
            &Method::GET,
            None,
            Box::pin(futures::stream::iter(items)),
        )
    }

    #[test]
    #[expect(
        clippy::mutable_key_type,
        reason = "metrics 0.25 Key caches its hash in a cell; the map is only compared"
    )]
    fn a_streamed_body_ends_exactly_once_with_what_the_caller_saw() {
        let recorder = DebuggingRecorder::new();
        metrics::with_local_recorder(&recorder, || {
            futures::FutureExt::now_or_never(async {
                // Never polled, then dropped.
                drop(body(vec![Ok(bytes::Bytes::from_static(b"a"))]));
                // Read to the end, polled past it, retained, then dropped.
                let mut complete = body(vec![Ok(bytes::Bytes::from_static(b"a"))]);
                while complete.next().await.is_some() {}
                assert!(complete.next().await.is_none());
                drop(complete);
                // An error, then dropped: the error alone.
                let mut failed = body(vec![Err(Error::Cancelled)]);
                assert!(failed.next().await.expect("item").is_err());
                drop(failed);
                // Read partway, then dropped.
                let mut partial = body(vec![
                    Ok(bytes::Bytes::from_static(b"a")),
                    Ok(bytes::Bytes::from_static(b"b")),
                ]);
                assert!(partial.next().await.expect("item").is_ok());
                drop(partial);
            })
            .expect("in-memory streams are always ready");
        });
        let actual: std::collections::HashMap<_, _> = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, _, _, value)| (key, value))
            .collect();
        let expected = [("dropped", 2), ("complete", 1), ("cancelled", 1)]
            .into_iter()
            .map(|(outcome, count)| {
                let key = metrics::Key::from_parts(
                    "bifrost_net_streamed_bodies_total",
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

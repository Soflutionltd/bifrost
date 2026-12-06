//! `Retry-After` parsing, anchored at the moment the response arrived.

use std::time::Duration;

use http::HeaderMap;
use http::header::{HeaderValue, RETRY_AFTER};

/// The `Retry-After` of a response whose headers arrived at `received`.
/// See `parse_retry_after_hint`.
#[must_use]
pub fn retry_after_hint(
    headers: &HeaderMap,
    received: tokio::time::Instant,
) -> Option<bifrost_types::RetryHint> {
    parse_retry_after_hint(headers.get(RETRY_AFTER), received)
}

/// Parse a server hint, anchoring a relative one at `received`, the moment
/// the response carrying it arrived. Delta-seconds become
/// `RetryHint::Until(received + delta)`, so whoever paces on the hint later
/// waits only what is left of it; anchoring at the reader instead restarted
/// the server's clock at every late reader (a 429 whose body drain stalled,
/// a transport that slept the hint then gave up, a push subscribe whose
/// other chunks ran first). HTTP-dates remain `RetryHint::At`, including
/// elapsed dates, without reading the wall clock. A delta past the clock's
/// range saturates to the furthest deadline it can name rather than being
/// dropped. Invalid or absent values return `None`.
/// The `retry_hint` fields on server causes and retry advice carry this value.
/// Retry policy caps belong to the transport wait, not the server evidence.
#[must_use]
pub fn parse_retry_after_hint(
    value: Option<&HeaderValue>,
    received: tokio::time::Instant,
) -> Option<bifrost_types::RetryHint> {
    let raw = value?.to_str().ok()?.trim();
    if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) {
        let delay = raw
            .parse::<u64>()
            .map_or(Duration::MAX, Duration::from_secs);
        return Some(bifrost_types::RetryHint::until_from(received, delay));
    }
    httpdate::parse_http_date(raw)
        .ok()
        .map(bifrost_types::RetryHint::At)
}

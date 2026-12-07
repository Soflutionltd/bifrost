//! A consumer's W3C Trace Context, carried ambiently into bifrost's requests.
//!
//! A consumer that traces its own work (an OpenTelemetry tracer, for example)
//! installs its current context around a call into an account with
//! [`TraceContext::scope`]. Every bifrost-owned wire exchange made while that
//! scope is polled then forwards the context intact: bifrost is a
//! non-recording intermediary, so the `traceparent` it sends names the
//! consumer's own span as parent and keeps the consumer's flags, and the
//! `tracestate` that came with it rides along unchanged. Retries of one
//! exchange forward the same value; bifrost tells them apart in its own logs by
//! attempt number.
//!
//! Installing a context is the consumer's authorization to disclose it: it is
//! sent to the first-hop destination of every such exchange, which includes
//! provider-issued session URLs (upload sessions, anonymous auxiliary legs) and
//! any URL a caller hands to `bifrost-net` directly. It is never sent on a
//! redirect hop to an origin other than the exchange's first one.
//!
//! Without a scope, `bifrost-net` is the trace root instead: one fresh trace id
//! per logical exchange (shared by its retries, redirects and 401 refresh), a
//! fresh span id per wire attempt, flags `00` because bifrost exports no spans.
//!
//! Like [`crate::WorkClass`], the context is installed per poll: it reaches
//! every request a provider makes inline in the future or stream it returned,
//! across awaits and thread migration. It crosses a `tokio::spawn` only when
//! the operation owner captures it.
//! Work the sync engine runs on its own tasks (live polling, backfill, queued
//! mutations, push reconciliation) runs independently of the consumer's
//! context. One-to-one provider handoffs can carry the initiating context.
//!
//! Only version `00` is understood. A value of any other version is refused by
//! [`TraceContext::parse`], so bifrost never claims to forward fields it cannot
//! read.

use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::Stream;

/// Longest `tracestate` value forwarded (the W3C limit).
pub const MAX_TRACESTATE_LEN: usize = 512;

/// A validated W3C Trace Context (version `00`).
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct TraceContext {
    trace_id: [u8; 16],
    parent_id: [u8; 8],
    flags: u8,
    tracestate: Option<String>,
}

/// Why a `traceparent` / `tracestate` value was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TraceContextError {
    /// Not `00-<32 hex>-<16 hex>-<2 hex>` in lowercase hex.
    Malformed,
    /// A version other than `00`.
    UnsupportedVersion,
    /// An all-zero trace id or parent id.
    ZeroId,
    /// A `tracestate` longer than [`MAX_TRACESTATE_LEN`] or holding bytes
    /// outside printable ASCII.
    InvalidTracestate,
}

impl fmt::Display for TraceContextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Malformed => "malformed traceparent",
            Self::UnsupportedVersion => "unsupported traceparent version",
            Self::ZeroId => "traceparent with an all-zero id",
            Self::InvalidTracestate => "invalid tracestate",
        })
    }
}

impl std::error::Error for TraceContextError {}

thread_local! {
    static CURRENT: RefCell<Option<TraceContext>> = const { RefCell::new(None) };
}

impl TraceContext {
    /// Build a context from its parts. Refuses an all-zero id and an invalid
    /// `tracestate`.
    pub fn new(
        trace_id: [u8; 16],
        parent_id: [u8; 8],
        flags: u8,
        tracestate: Option<String>,
    ) -> Result<Self, TraceContextError> {
        if trace_id == [0; 16] || parent_id == [0; 8] {
            return Err(TraceContextError::ZeroId);
        }
        if let Some(state) = &tracestate
            && !tracestate_is_valid(state)
        {
            return Err(TraceContextError::InvalidTracestate);
        }
        Ok(Self {
            trace_id,
            parent_id,
            flags,
            tracestate,
        })
    }

    /// Parse a `traceparent` header value and an optional `tracestate`.
    pub fn parse(traceparent: &str, tracestate: Option<&str>) -> Result<Self, TraceContextError> {
        let bytes = traceparent.as_bytes();
        if bytes.len() < 2 {
            return Err(TraceContextError::Malformed);
        }
        let version = decode_hex::<1>(&bytes[..2]).ok_or(TraceContextError::Malformed)?;
        if version != [0] {
            return Err(TraceContextError::UnsupportedVersion);
        }
        if bytes.len() != 55 || bytes[2] != b'-' || bytes[35] != b'-' || bytes[52] != b'-' {
            return Err(TraceContextError::Malformed);
        }
        let trace_id = decode_hex::<16>(&bytes[3..35]).ok_or(TraceContextError::Malformed)?;
        let parent_id = decode_hex::<8>(&bytes[36..52]).ok_or(TraceContextError::Malformed)?;
        let [flags] = decode_hex::<1>(&bytes[53..55]).ok_or(TraceContextError::Malformed)?;
        Self::new(trace_id, parent_id, flags, tracestate.map(str::to_owned))
    }

    /// The trace id.
    #[must_use]
    pub fn trace_id(&self) -> [u8; 16] {
        self.trace_id
    }

    /// The parent (caller's span) id.
    #[must_use]
    pub fn parent_id(&self) -> [u8; 8] {
        self.parent_id
    }

    /// The trace flags.
    #[must_use]
    pub fn flags(&self) -> u8 {
        self.flags
    }

    /// The `tracestate` forwarded with this context.
    #[must_use]
    pub fn tracestate(&self) -> Option<&str> {
        self.tracestate.as_deref()
    }

    /// The trace id as 32 lowercase hex characters.
    #[must_use]
    pub fn trace_id_hex(&self) -> String {
        encode_hex(&self.trace_id)
    }

    /// The `traceparent` header value.
    #[must_use]
    pub fn traceparent(&self) -> String {
        format_traceparent(&self.trace_id, &self.parent_id, self.flags)
    }

    /// The context installed on this thread right now.
    #[must_use]
    pub fn current() -> Option<Self> {
        CURRENT.with(|current| current.borrow().clone())
    }

    /// Install this context until the guard drops, restoring the previous
    /// one. For a synchronous call only: never hold the guard across an await.
    #[must_use = "the context is uninstalled when the guard drops"]
    pub fn enter(self) -> TraceGuard {
        Self::enter_optional(Some(self))
    }

    fn enter_optional(context: Option<Self>) -> TraceGuard {
        TraceGuard {
            previous: CURRENT.with(|current| current.replace(context)),
        }
    }

    /// Capture the current context now and reinstall it on each poll.
    /// Call this at the handoff, before spawning the future.
    pub fn capture<F: Future>(future: F) -> TraceScoped<F> {
        Self::scope_optional(Self::current(), future)
    }

    /// Run a delegated future with its saved context, including a saved absence.
    pub fn scope_optional<F: Future>(context: Option<Self>, future: F) -> TraceScoped<F> {
        TraceScoped {
            context,
            inner: Box::pin(future),
        }
    }

    /// Run `future` under this context: every poll of it installs it.
    pub fn scope<F: Future>(self, future: F) -> TraceScoped<F> {
        Self::scope_optional(Some(self), future)
    }

    /// Run `stream` under this context: every poll of it installs it.
    pub fn scope_stream<S: Stream>(self, stream: S) -> TraceScoped<S> {
        TraceScoped {
            context: Some(self),
            inner: Box::pin(stream),
        }
    }
}

impl fmt::Debug for TraceContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The tracestate is vendor data; its presence is enough here.
        f.debug_struct("TraceContext")
            .field("traceparent", &self.traceparent())
            .field("tracestate", &self.tracestate.is_some())
            .finish()
    }
}

/// Format a version-`00` `traceparent` value.
#[must_use]
pub fn format_traceparent(trace_id: &[u8; 16], span_id: &[u8; 8], flags: u8) -> String {
    format!(
        "00-{}-{}-{flags:02x}",
        encode_hex(trace_id),
        encode_hex(span_id)
    )
}

/// Lowercase hex of `bytes`.
#[must_use]
pub fn encode_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn decode_hex<const N: usize>(bytes: &[u8]) -> Option<[u8; N]> {
    if bytes.len() != N * 2 {
        return None;
    }
    let nibble = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let mut out = [0u8; N];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = (nibble(bytes[2 * i])? << 4) | nibble(bytes[2 * i + 1])?;
    }
    Some(out)
}

fn tracestate_is_valid(state: &str) -> bool {
    state.len() <= MAX_TRACESTATE_LEN && state.bytes().all(|b| (0x20..=0x7e).contains(&b))
}

/// Restores the previously installed context on drop, unwinding included.
#[derive(Debug)]
pub struct TraceGuard {
    previous: Option<TraceContext>,
}

impl Drop for TraceGuard {
    fn drop(&mut self) {
        let previous = self.previous.take();
        CURRENT.with(|current| *current.borrow_mut() = previous);
    }
}

/// A future or stream that installs its trace context for every poll.
#[derive(Debug)]
pub struct TraceScoped<T: ?Sized> {
    context: Option<TraceContext>,
    inner: Pin<Box<T>>,
}

impl<F: Future + ?Sized> Future for TraceScoped<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _guard = TraceContext::enter_optional(self.context.clone());
        self.inner.as_mut().poll(cx)
    }
}

impl<S: Stream + ?Sized> Stream for TraceScoped<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let _guard = TraceContext::enter_optional(self.context.clone());
        self.inner.as_mut().poll_next(cx)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    #[test]
    fn a_version_00_value_round_trips_intact() {
        let context = TraceContext::parse(SAMPLE, Some("congo=t61rcWkgMzE")).expect("valid");
        assert_eq!(context.traceparent(), SAMPLE);
        assert_eq!(context.tracestate(), Some("congo=t61rcWkgMzE"));
        assert_eq!(context.trace_id_hex(), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(context.flags(), 1);
    }

    #[test]
    fn invalid_values_are_refused() {
        for (value, expected) in [
            (
                "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                TraceContextError::UnsupportedVersion,
            ),
            (
                "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
                TraceContextError::Malformed,
            ),
            (
                "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
                TraceContextError::ZeroId,
            ),
            (
                "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
                TraceContextError::ZeroId,
            ),
            (
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
                TraceContextError::Malformed,
            ),
            ("", TraceContextError::Malformed),
        ] {
            assert_eq!(TraceContext::parse(value, None), Err(expected), "{value}");
        }
        assert_eq!(
            TraceContext::parse(SAMPLE, Some("bad\nstate")),
            Err(TraceContextError::InvalidTracestate)
        );
    }

    #[test]
    fn non_ascii_traceparent_is_malformed() {
        assert_eq!(
            TraceContext::parse("\u{20ac}", None),
            Err(TraceContextError::Malformed)
        );
        for range in [3..5, 36..38, 53..55] {
            let mut value = SAMPLE.to_owned();
            value.replace_range(range, "\u{e9}");
            assert_eq!(
                TraceContext::parse(&value, None),
                Err(TraceContextError::Malformed),
                "{value}"
            );
        }
    }

    #[test]
    fn the_context_is_installed_per_poll_only() {
        let context = TraceContext::parse(SAMPLE, None).expect("valid");
        let mut seen = Vec::new();
        let mut future = context.clone().scope(futures::future::poll_fn(|_| {
            seen.push(TraceContext::current());
            if seen.len() < 2 {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }));
        let mut cx = Context::from_waker(std::task::Waker::noop());
        assert!(Pin::new(&mut future).poll(&mut cx).is_pending());
        assert_eq!(TraceContext::current(), None);
        assert!(Pin::new(&mut future).poll(&mut cx).is_ready());
        drop(future);
        assert_eq!(seen, [Some(context.clone()), Some(context)]);
    }
}

//! W3C Trace Context on bifrost's outbound exchanges.
//!
//! One [`ExchangeTrace`] belongs to one logical exchange: every wire attempt
//! of it, its 401 refresh retry and its redirect hops. It picks the context
//! once, when the exchange starts:
//!
//! - **Explicit.** The caller put a `traceparent` header on the request. It is
//!   taken out of the ordinary header copy and forwarded intact, with the
//!   `tracestate` beside it if there is exactly one. A malformed, duplicated or
//!   non-`00` explicit value declines propagation for the exchange rather than
//!   being repaired or replaced.
//! - **Inherited.** The consumer installed a [`bifrost_types::TraceContext`]
//!   around the call. Forwarded intact on every attempt: bifrost creates no
//!   exported span, so it is a non-recording intermediary and the server's
//!   parent is the consumer's own span.
//! - **Generated.** Neither: bifrost is the trace root. One fresh trace id for
//!   the exchange, a fresh span id per wire attempt, flags `00` because no span
//!   of bifrost's is exported. The trace id and each attempt's span id are
//!   recorded on bifrost's own request span and attempt events, so a support
//!   engineer can hand a provider the id its logs carry.
//!
//! A `tracestate` with no valid `traceparent` beside it is dropped, never
//! attached to another context. Whatever the mode, the headers go only to the
//! exchange's first-hop origin (scheme, host and effective port): a redirect
//! hop to any other origin carries neither header, and a later hop back to the
//! first origin carries them again.

use bifrost_types::TraceContext;
use bifrost_types::trace_context::{encode_hex, format_traceparent};
use reqwest::header::{HeaderMap, HeaderName};
use uuid::Uuid;

/// The `traceparent` header name.
pub const TRACEPARENT: HeaderName = HeaderName::from_static("traceparent");
/// The `tracestate` header name.
pub const TRACESTATE: HeaderName = HeaderName::from_static("tracestate");

/// How an exchange propagates trace context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TraceMode {
    /// A caller-supplied `traceparent` header, forwarded intact.
    Explicit,
    /// The consumer's ambient [`TraceContext`], forwarded intact.
    Inherited,
    /// bifrost is the trace root.
    Generated,
    /// An explicit value was unusable; nothing is sent.
    Declined,
}

impl TraceMode {
    /// A stable lowercase name for logs.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Explicit => "explicit",
            Self::Inherited => "inherited",
            Self::Generated => "generated",
            Self::Declined => "declined",
        }
    }
}

#[derive(Debug, Clone)]
enum Context {
    Forwarded(TraceContext),
    Generated([u8; 16]),
    Declined,
}

/// The trace context of one logical exchange.
#[derive(Debug, Clone)]
pub struct ExchangeTrace {
    mode: TraceMode,
    context: Context,
    origin: Option<Origin>,
}

/// The trace headers of one wire attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptTrace {
    /// The `traceparent` value.
    pub traceparent: String,
    /// The `tracestate` value, forwarded only with a forwarded context.
    pub tracestate: Option<String>,
    /// The span id bifrost minted for this attempt (generated mode only).
    pub span_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Origin {
    scheme: String,
    host: String,
    port: Option<u16>,
}

impl Origin {
    fn of(url: &reqwest::Url) -> Option<Self> {
        Some(Self {
            scheme: url.scheme().to_ascii_lowercase(),
            host: url.host_str()?.to_ascii_lowercase(),
            port: url.port_or_known_default(),
        })
    }
}

impl ExchangeTrace {
    /// Start an exchange to `first_hop`, taking any explicit `traceparent` /
    /// `tracestate` out of `headers` (they are this exchange's to emit), else
    /// inheriting the ambient [`TraceContext`], else generating a root.
    pub fn begin(first_hop: &reqwest::Url, headers: &mut HeaderMap) -> Self {
        let explicit_parents: Vec<_> = headers.get_all(&TRACEPARENT).iter().cloned().collect();
        let explicit_states: Vec<_> = headers.get_all(&TRACESTATE).iter().cloned().collect();
        headers.remove(&TRACEPARENT);
        headers.remove(&TRACESTATE);
        let (mode, context) = match explicit_parents.as_slice() {
            [] => match TraceContext::current() {
                Some(context) => (TraceMode::Inherited, Context::Forwarded(context)),
                None => (TraceMode::Generated, Context::Generated(fresh_trace_id())),
            },
            [value] => {
                let state = match explicit_states.as_slice() {
                    [] => Ok(None),
                    [state] => state.to_str().map(Some).map_err(|_| ()),
                    _ => Err(()),
                };
                let parsed = match (value.to_str(), state) {
                    (Ok(value), Ok(state)) => TraceContext::parse(value, state).ok(),
                    _ => None,
                };
                match parsed {
                    Some(context) => (TraceMode::Explicit, Context::Forwarded(context)),
                    None => (TraceMode::Declined, Context::Declined),
                }
            }
            _ => (TraceMode::Declined, Context::Declined),
        };
        if mode == TraceMode::Declined {
            tracing::debug!(
                target: "bifrost.net.trace",
                "explicit traceparent unusable (malformed, duplicated or not version 00); \
                 no trace context sent on this exchange"
            );
        }
        Self {
            mode,
            context,
            origin: Origin::of(first_hop),
        }
    }

    /// Start an exchange with no explicit headers (a WebSocket upgrade).
    #[must_use]
    pub fn begin_for(first_hop: &reqwest::Url) -> Self {
        Self::begin(first_hop, &mut HeaderMap::new())
    }

    /// How this exchange propagates.
    #[must_use]
    pub fn mode(&self) -> TraceMode {
        self.mode
    }

    /// The trace id sent on this exchange's attempts, as 32 lowercase hex.
    #[must_use]
    pub fn trace_id(&self) -> Option<String> {
        match &self.context {
            Context::Forwarded(context) => Some(context.trace_id_hex()),
            Context::Generated(trace_id) => Some(encode_hex(trace_id)),
            Context::Declined => None,
        }
    }

    /// The headers for one wire attempt to `url`, or `None` when nothing may
    /// be sent there (declined, or a hop off the first-hop origin).
    #[must_use]
    pub fn attempt(&self, url: &reqwest::Url) -> Option<AttemptTrace> {
        if self.origin.is_none() || Origin::of(url) != self.origin {
            return None;
        }
        match &self.context {
            Context::Forwarded(context) => Some(AttemptTrace {
                traceparent: context.traceparent(),
                tracestate: context.tracestate().map(str::to_owned),
                span_id: None,
            }),
            Context::Generated(trace_id) => {
                let span_id = fresh_span_id();
                Some(AttemptTrace {
                    traceparent: format_traceparent(trace_id, &span_id, 0),
                    tracestate: None,
                    span_id: Some(encode_hex(&span_id)),
                })
            }
            Context::Declined => None,
        }
    }
}

fn fresh_trace_id() -> [u8; 16] {
    loop {
        let id = *Uuid::new_v4().as_bytes();
        if id != [0; 16] {
            return id;
        }
    }
}

fn fresh_span_id() -> [u8; 8] {
    loop {
        let bytes = Uuid::new_v4().into_bytes();
        let mut id = [0u8; 8];
        id.copy_from_slice(&bytes[..8]);
        if id != [0; 8] {
            return id;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;

    const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

    fn url(text: &str) -> reqwest::Url {
        reqwest::Url::parse(text).expect("url")
    }

    #[test]
    fn a_generated_exchange_keeps_its_trace_id_and_mints_a_span_per_attempt() {
        let first = url("https://api.example/a");
        let trace = ExchangeTrace::begin(&first, &mut HeaderMap::new());
        assert_eq!(trace.mode(), TraceMode::Generated);
        let one = trace.attempt(&first).expect("first origin");
        let two = trace.attempt(&first).expect("first origin");
        let trace_id = trace.trace_id().expect("generated id");
        for attempt in [&one, &two] {
            let parsed = TraceContext::parse(&attempt.traceparent, None).expect("valid");
            assert_eq!(parsed.trace_id_hex(), trace_id);
            assert_eq!(parsed.flags(), 0, "bifrost exports no span: not sampled");
            assert_eq!(Some(encode_hex(&parsed.parent_id())), attempt.span_id);
            assert_eq!(attempt.tracestate, None);
        }
        assert_ne!(
            one.span_id, two.span_id,
            "each wire attempt is its own span"
        );
        let other = ExchangeTrace::begin(&first, &mut HeaderMap::new());
        assert_ne!(other.trace_id(), Some(trace_id), "one trace per exchange");
    }

    #[test]
    fn an_ambient_context_is_forwarded_intact() {
        let context = TraceContext::parse(PARENT, Some("vendor=1")).expect("valid");
        let first = url("https://api.example/a");
        let trace = {
            let _scope = context.enter();
            ExchangeTrace::begin(&first, &mut HeaderMap::new())
        };
        assert_eq!(trace.mode(), TraceMode::Inherited);
        let attempt = trace.attempt(&first).expect("first origin");
        assert_eq!(attempt.traceparent, PARENT);
        assert_eq!(attempt.tracestate.as_deref(), Some("vendor=1"));
        assert_eq!(attempt.span_id, None);
    }

    #[test]
    fn an_explicit_pair_wins_and_leaves_the_header_copy() {
        let ambient = TraceContext::parse(
            "00-11111111111111111111111111111111-2222222222222222-01",
            None,
        )
        .expect("valid");
        let mut headers = HeaderMap::new();
        headers.insert(TRACEPARENT, HeaderValue::from_static(PARENT));
        headers.insert(TRACESTATE, HeaderValue::from_static("vendor=2"));
        let first = url("https://api.example/a");
        let trace = {
            let _scope = ambient.enter();
            ExchangeTrace::begin(&first, &mut headers)
        };
        assert!(headers.is_empty(), "the pair is the exchange's to emit");
        assert_eq!(trace.mode(), TraceMode::Explicit);
        let attempt = trace.attempt(&first).expect("first origin");
        assert_eq!(attempt.traceparent, PARENT);
        assert_eq!(attempt.tracestate.as_deref(), Some("vendor=2"));
    }

    #[test]
    fn an_unusable_explicit_value_declines_and_an_orphan_state_is_dropped() {
        let first = url("https://api.example/a");
        for values in [
            vec!["garbage"],
            vec![PARENT, PARENT],
            vec!["01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"],
        ] {
            let mut headers = HeaderMap::new();
            for value in values {
                headers.append(TRACEPARENT, HeaderValue::from_static(value));
            }
            let trace = ExchangeTrace::begin(&first, &mut headers);
            assert_eq!(trace.mode(), TraceMode::Declined);
            assert_eq!(trace.attempt(&first), None);
            assert!(headers.is_empty());
        }
        let mut orphan = HeaderMap::new();
        orphan.insert(TRACESTATE, HeaderValue::from_static("vendor=3"));
        let trace = ExchangeTrace::begin(&first, &mut orphan);
        assert_eq!(trace.mode(), TraceMode::Generated);
        assert!(orphan.is_empty());
        assert_eq!(trace.attempt(&first).expect("sent").tracestate, None);
    }

    #[test]
    fn only_the_first_hop_origin_receives_the_context() {
        let first = url("https://api.example/a");
        let trace = ExchangeTrace::begin(&first, &mut HeaderMap::new());
        assert!(
            trace
                .attempt(&url("https://API.example:443/b?x=1"))
                .is_some()
        );
        assert!(trace.attempt(&url("https://cdn.example/a")).is_none());
        assert!(trace.attempt(&url("http://api.example/a")).is_none());
        assert!(trace.attempt(&url("https://api.example:8443/a")).is_none());
    }
}

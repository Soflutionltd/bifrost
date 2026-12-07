//! Bounded, lossless invalidation intent, independent of any runtime.
use bifrost_types::{CursorScope, HintPayload, MembershipScope};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// A full sweep or specific invalidation targets, never both.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum InvalidationIntent<T> {
    Full,
    Specific(T),
}

impl<T: Default> Default for InvalidationIntent<T> {
    fn default() -> Self {
        Self::Specific(T::default())
    }
}

impl<T> InvalidationIntent<T> {
    /// Only newly merged hints are bounded, never a resolved full sweep.
    pub(crate) fn bound(&mut self, capacity: usize, count: impl FnOnce(&T) -> usize) -> bool {
        if matches!(self, Self::Specific(targets) if count(targets) > capacity) {
            *self = Self::Full;
            true
        } else {
            false
        }
    }
}

/// Specific hints waiting to be resolved against current cursor topology.
#[derive(Debug, Default, Clone)]
pub struct PushHints {
    pub scopes: HashSet<CursorScope>,
    pub memberships: HashSet<MembershipScope>,
}

/// Pending invalidation intent moved out of a [`PushIngress`] by `take`.
#[derive(Debug, Default, Clone)]
pub struct PendingPush {
    pub intent: InvalidationIntent<PushHints>,
    pub closed: bool,
}

/// Local causes are best-effort and bounded independently of hint intent.
#[derive(Debug, Default)]
pub(crate) struct PushLinks(Vec<tracing::Span>);

impl PushLinks {
    const LIMIT: usize = 8;

    fn try_push(&mut self, span: tracing::Span) -> Option<tracing::Span> {
        if self.0.len() < Self::LIMIT && !span.is_disabled() && !self.0.contains(&span) {
            self.0.push(span);
            None
        } else {
            Some(span)
        }
    }

    pub(crate) fn merge(&mut self, other: Self) {
        for span in other.0 {
            drop(self.try_push(span));
        }
    }

    pub(crate) fn reconcile_span(self) -> tracing::Span {
        if self.0.is_empty() {
            return tracing::Span::none();
        }
        let span = tracing::info_span!(target: "bifrost.sync.push", "bifrost.sync.push.reconcile");
        // Span IDs are subscriber-local. Check that the source's subscriber
        // sees this reconcile as current before handing it a source ID.
        span.in_scope(|| {
            if let (Some(id), Some(metadata)) = (span.id(), span.metadata()) {
                for source in self.0 {
                    source.with_subscriber(|(source_id, dispatch)| {
                        let current = dispatch.current_span();
                        if current.id() == Some(&id) && current.metadata() == Some(metadata) {
                            span.follows_from(source_id);
                        }
                    });
                }
            }
        });
        span
    }
}

#[derive(Debug, Default)]
struct IngressState {
    pending: PendingPush,
    links: PushLinks,
}

/// One account's pending push invalidations: distinct hinted scopes and
/// memberships up to a capacity, past which they collapse into one full
/// reconcile. Holds invalidation intent and a bounded set of local causes.
/// Every method is synchronous and safe from any thread, on or off a Tokio
/// runtime.
#[derive(Debug)]
pub struct PushIngress {
    state: Mutex<IngressState>,
    wake: tokio::sync::Notify,
    capacity: usize,
    coarsened: Arc<AtomicU64>,
}

impl PushIngress {
    /// `capacity` 0 is floored to 1. Owns a fresh coarsening counter.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self::with_counter(capacity, Arc::new(AtomicU64::new(0)))
    }
    pub(crate) fn with_counter(capacity: usize, coarsened: Arc<AtomicU64>) -> Self {
        Self {
            state: Mutex::new(IngressState::default()),
            wake: tokio::sync::Notify::new(),
            capacity: capacity.max(1),
            coarsened,
        }
    }
    /// Record one hint. `Unknown` and any future payload request a full
    /// reconcile; exceeding the capacity collapses to one and counts one
    /// coarsening. A no-op once closed.
    pub fn invalidate(&self, payload: &HintPayload) {
        self.invalidate_with_span(payload, tracing::Span::none());
    }

    pub(crate) fn invalidate_from_sink(&self, payload: &HintPayload) {
        self.invalidate_with_span(payload, tracing::Span::current());
    }

    fn invalidate_with_span(&self, payload: &HintPayload, span: tracing::Span) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.pending.closed {
            return;
        }
        if let InvalidationIntent::Specific(hints) = &mut state.pending.intent {
            match payload {
                HintPayload::SpecificCursorScope(scope) => {
                    hints.scopes.insert(scope.clone());
                }
                HintPayload::SpecificMembership(scope) => {
                    hints.memberships.insert(scope.clone());
                }
                _ => state.pending.intent = InvalidationIntent::Full,
            }
            if state.pending.intent.bound(self.capacity, |hints| {
                hints.scopes.len() + hints.memberships.len()
            }) {
                self.count_coarsening();
            }
        }
        let unused = state.links.try_push(span);
        drop(state);
        // A subscriber can run callbacks when the last span handle is dropped.
        drop(unused);
        self.wake.notify_one();
    }
    pub fn request_full(&self) {
        self.invalidate(&HintPayload::Unknown);
    }
    /// Mark closed and wake; later invalidations are ignored.
    pub fn close(&self) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .pending
            .closed = true;
        self.wake.notify_one();
    }
    /// Move the pending state out, leaving an empty state with `closed`
    /// preserved.
    #[must_use]
    pub fn take(&self) -> PendingPush {
        self.take_with_links().0
    }

    pub(crate) fn take_with_links(&self) -> (PendingPush, PushLinks) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let closed = state.pending.closed;
        let taken = std::mem::take(&mut *state);
        state.pending.closed = closed;
        (taken.pending, taken.links)
    }
    /// Wait for a wake. One permit is stored, so a push between the
    /// consumer's `take` and its next wait is never missed.
    pub async fn changed(&self) {
        self.wake.notified().await;
    }
    /// Coarsenings into a full reconcile counted on this ingress's counter
    /// (shared engine-wide when built by the sink).
    #[must_use]
    pub fn coarsened(&self) -> u64 {
        self.coarsened.load(Ordering::Relaxed)
    }
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }
    pub(crate) fn count_coarsening(&self) {
        self.coarsened.fetch_add(1, Ordering::Relaxed);
        crate::telemetry::push_coarsened();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn push_ingress_collapses_to_full_past_capacity() {
        let ingress = PushIngress::new(1);
        ingress.invalidate(&HintPayload::SpecificCursorScope(CursorScope::Account));
        ingress.invalidate(&HintPayload::SpecificMembership(MembershipScope::Folder(
            bifrost_types::FolderId("one".into()),
        )));
        let pending = ingress.take();
        assert!(matches!(pending.intent, InvalidationIntent::Full));
        assert_eq!(ingress.coarsened(), 1);
        for _ in 0..100 {
            ingress.request_full();
        }
        assert!(matches!(ingress.take().intent, InvalidationIntent::Full));
        assert_eq!(ingress.coarsened(), 1);
    }
    #[tokio::test(start_paused = true)]
    async fn push_ingress_wakes_after_a_push_from_a_non_runtime_thread() {
        let ingress = Arc::new(PushIngress::new(1));
        let sender = Arc::clone(&ingress);
        let waiter = ingress.changed();
        std::thread::spawn(move || sender.request_full())
            .join()
            .expect("thread");
        tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
            .await
            .expect("thread wake");
        assert!(matches!(ingress.take().intent, InvalidationIntent::Full));
    }
    #[tokio::test(start_paused = true)]
    async fn push_ingress_keeps_a_push_landing_between_take_and_wait() {
        let ingress = PushIngress::new(1);
        assert!(matches!(
            ingress.take().intent,
            InvalidationIntent::Specific(_)
        ));
        ingress.request_full();
        tokio::time::timeout(std::time::Duration::from_secs(1), ingress.changed())
            .await
            .expect("latched wake");
        assert!(matches!(ingress.take().intent, InvalidationIntent::Full));
    }
    #[tokio::test(start_paused = true)]
    async fn push_ingress_ignores_pushes_after_close() {
        let ingress = PushIngress::new(1);
        ingress.close();
        ingress.request_full();
        tokio::time::timeout(std::time::Duration::from_secs(1), ingress.changed())
            .await
            .expect("latched wake");
        let pending = ingress.take();
        assert!(pending.closed);
        assert!(matches!(pending.intent, InvalidationIntent::Specific(_)));
        assert!(ingress.take().closed);
    }
}

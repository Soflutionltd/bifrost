use std::sync::{Arc, Mutex, Weak};

use futures::StreamExt;
use tokio_util::sync::CancellationToken;

use crate::{AccountStream, ItemOutcome, MutationSuccess, ObjectId, SyncEvent};

/// Controls admission for one bulk submission.
#[derive(Debug, Clone, Default)]
pub struct BulkStop(Arc<CancellationToken>);

impl BulkStop {
    /// Make an independent submission stop that also trips with its parent.
    #[must_use]
    pub fn child_of(parent: &CancellationToken) -> Self {
        Self(Arc::new(parent.child_token()))
    }

    /// Stop admitting units and wake tasks waiting on input or admission.
    pub fn stop(&self) {
        self.0.cancel();
    }

    /// Wait for this submission to stop.
    pub async fn stopped(&self) {
        self.0.cancelled().await;
    }

    /// Whether the submission has been stopped.
    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.0.is_cancelled()
    }

    /// Grant permission to start one unit, ordered against `stop`.
    /// Call at the dispatch boundary, after waiting for transport capacity.
    #[must_use]
    pub fn try_admit(&self) -> bool {
        !self.is_stopped()
    }

    /// Stop the submission when its owner drops the guard.
    pub fn stop_on_drop(&self) -> impl Drop + use<> {
        self.0.as_ref().clone().drop_guard()
    }
}

/// Account-owned registry ordering bulk admission and registration against close.
#[derive(Debug)]
pub struct BulkAdmissionGate {
    // None is permanently closed. Weak entries do not keep submissions alive.
    live: Mutex<Option<Vec<Weak<CancellationToken>>>>,
}

impl Default for BulkAdmissionGate {
    fn default() -> Self {
        Self::new()
    }
}

impl BulkAdmissionGate {
    #[must_use]
    pub fn new() -> Self {
        Self {
            live: Mutex::new(Some(Vec::new())),
        }
    }

    /// Register a submission before polling input or dispatching.
    pub fn register(&self, stop: &BulkStop) {
        let mut registry = self.live.lock().expect("bulk admission gate");
        if let Some(live) = registry.as_mut() {
            live.retain(|token| token.strong_count() != 0);
            let token = Arc::downgrade(&stop.0);
            // The versioned adapter passes one handle through every inner
            // door, so repeated registration must cost one live entry.
            if !live.iter().any(|registered| registered.ptr_eq(&token)) {
                live.push(token);
            }
        } else {
            drop(registry);
            stop.stop();
        }
    }

    /// Grant a registered submission permission to start one unit.
    #[must_use]
    pub fn try_admit(&self, stop: &BulkStop) -> bool {
        let live = self.live.lock().expect("bulk admission gate");
        live.is_some() && stop.try_admit()
    }

    /// Permanently stop admission and wake all registered submissions.
    pub fn close(&self) {
        let tokens = self.live.lock().expect("bulk admission gate").take();
        if let Some(tokens) = tokens {
            for token in tokens.into_iter().filter_map(|token| token.upgrade()) {
                token.cancel();
            }
        }
    }
}

/// The per-target outcome of a bulk mail mutation.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum BulkMutationOutcome {
    Outcome(ItemOutcome<MutationSuccess>),
    /// The provider took this target but can prove its write never started.
    StoppedBeforeDispatch(ObjectId),
}

/// Stream of per-target bulk mail mutation outcomes and completion events.
pub type BulkMutationStream = AccountStream<SyncEvent<BulkMutationOutcome>>;

/// Lift an existing mutation stream into the bulk outcome lane.
pub fn bulk_mutation_outcomes(
    stream: impl futures::Stream<Item = SyncEvent<ItemOutcome<MutationSuccess>>> + Send + 'static,
) -> BulkMutationStream {
    Box::pin(stream.map(|event| {
        match event {
            SyncEvent::Batch(batch) => SyncEvent::Batch(crate::Batch {
                items: batch
                    .items
                    .into_iter()
                    .map(BulkMutationOutcome::Outcome)
                    .collect(),
                page_boundary: batch.page_boundary,
                server_latency: batch.server_latency,
                bytes_in: batch.bytes_in,
                checkpoint: batch.checkpoint,
            }),
            SyncEvent::Progress(progress) => SyncEvent::Progress(progress),
            SyncEvent::Warning(warning) => SyncEvent::Warning(warning),
            SyncEvent::Terminated(error) => SyncEvent::Terminated(error),
            SyncEvent::Done(checkpoint) => SyncEvent::Done(checkpoint),
            SyncEvent::CaughtUp {
                checkpoint,
                frontier,
            } => SyncEvent::CaughtUp {
                checkpoint,
                frontier,
            },
        }
    }))
}

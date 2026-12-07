use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bifrost_types::{BulkAdmissionGate, BulkStop};

pub(crate) struct BulkFence<'a> {
    pub(super) gate: &'a Arc<BulkAdmissionGate>,
    pub(super) stop: &'a BulkStop,
}

struct Dispatch {
    gate: Arc<BulkAdmissionGate>,
    stop: BulkStop,
    admitted: AtomicBool,
    refused: AtomicBool,
}

tokio::task_local! {
    static DISPATCH: Arc<Dispatch>;
}

impl BulkFence<'_> {
    pub(super) async fn preflight<T>(&self, request: impl Future<Output = T>) -> Option<T> {
        self.request(request, false).await
    }

    pub(super) async fn write<T>(&self, request: impl Future<Output = T>) -> Option<T> {
        self.request(request, true).await
    }

    /// Stop wakes capacity waiters. A dispatched write keeps its evidence
    /// if the retry guard subsequently refuses another attempt.
    async fn request<T>(&self, request: impl Future<Output = T>, write: bool) -> Option<T> {
        let dispatch = Arc::new(Dispatch {
            gate: Arc::clone(self.gate),
            stop: self.stop.clone(),
            admitted: AtomicBool::new(false),
            refused: AtomicBool::new(false),
        });
        tokio::select! {
            biased;
            () = async {
                self.stop.stopped().await;
                if dispatch.admitted.load(Ordering::Relaxed) {
                    std::future::pending::<()>().await;
                }
            } => None,
            result = DISPATCH.scope(Arc::clone(&dispatch), request) => {
                (!dispatch.refused.load(Ordering::Relaxed)
                    || (write && dispatch.admitted.load(Ordering::Relaxed))).then_some(result)
            }
        }
    }
}

/// Install the fence at both Graph wire funnels, so capacity, credentials,
/// hold waits and transport retries cannot grant permission to dispatch.
pub(crate) fn guard(builder: bifrost_net::RequestBuilder) -> bifrost_net::RequestBuilder {
    let Ok(dispatch) = DISPATCH.try_with(Arc::clone) else {
        return builder;
    };
    builder.dispatch_guard(move || {
        if dispatch.gate.try_admit(&dispatch.stop) {
            dispatch.admitted.store(true, Ordering::Relaxed);
            true
        } else {
            dispatch.refused.store(true, Ordering::Relaxed);
            false
        }
    })
}

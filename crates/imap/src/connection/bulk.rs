use std::cell::Cell;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bifrost_types::{BulkAdmissionGate, BulkStop};

/// One unit's first wire leg. Preparation can use the same fence for every
/// command because none of its commands commits the mail mutation.
#[derive(Clone)]
pub(crate) struct BulkCommandFence {
    stop: BulkStop,
    dropped: BulkStop,
    admission: Arc<BulkAdmissionGate>,
    rejected: Arc<AtomicBool>,
}

tokio::task_local! {
    static COMMAND_FENCE: (BulkCommandFence, Cell<Scope>);
}

#[derive(Clone, Copy)]
enum Scope {
    All,
    First,
    Spent,
}

impl BulkCommandFence {
    pub(crate) fn new(
        stop: BulkStop,
        dropped: BulkStop,
        admission: Arc<BulkAdmissionGate>,
    ) -> Self {
        Self {
            stop,
            dropped,
            admission,
            rejected: Arc::new(AtomicBool::new(false)),
        }
    }

    pub(crate) async fn scope<T>(&self, first_only: bool, work: impl Future<Output = T>) -> T {
        COMMAND_FENCE
            .scope(
                (
                    self.clone(),
                    Cell::new(if first_only { Scope::First } else { Scope::All }),
                ),
                work,
            )
            .await
    }

    pub(super) fn for_command() -> Option<Self> {
        // The driver gets the fence for COPY itself. After its acknowledged
        // effect, the existing fallback may issue STORE and EXPUNGE.
        COMMAND_FENCE
            .try_with(|(fence, scope)| match scope.get() {
                Scope::All => Some(fence.clone()),
                Scope::First => {
                    scope.set(Scope::Spent);
                    Some(fence.clone())
                }
                Scope::Spent => None,
            })
            .ok()
            .flatten()
    }

    pub(super) fn admit(&self) -> bool {
        if self.dropped.try_admit() && self.admission.try_admit(&self.stop) {
            return true;
        }
        self.reject();
        false
    }

    pub(super) async fn stopped(&self) {
        tokio::select! {
            () = self.stop.stopped() => {}
            () = self.dropped.stopped() => {}
        }
    }

    pub(super) fn reject(&self) {
        self.rejected.store(true, Ordering::Release);
    }

    pub(crate) fn rejected(&self) -> bool {
        self.rejected.load(Ordering::Acquire)
    }
}

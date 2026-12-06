//! Safe-boundary primitive.
//!
//! The engine drives long streams through workers that emit `Batch`s
//! with checkpoints. Pause / checkpoint_now / hard-stop semantics
//! depend on the worker stopping cleanly at a `Batch` boundary - never
//! mid-page - so the checkpoint persists alongside the data.
//!
//! `BoundaryRequest` is a `tokio::sync::watch` value workers peek
//! before pulling the next batch from their underlying stream. The
//! engine flips the request from `Run` to `Pause` / `CheckpointNow` /
//! `Stop` via the `Control` surface; the worker reacts at the next
//! safe boundary.

use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::watch;

/// Per-task safe-boundary request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BoundaryRequest {
    /// Default state. Worker proceeds.
    Run,
    /// Persist the next batch's checkpoint, then park until the
    /// request changes back to `Run` or to `Stop`.
    Pause,
    /// Persist the next batch's checkpoint, then restore the previous
    /// boundary state (`Run` or `Pause`) so checkpoint requests compose
    /// with an already-paused account.
    CheckpointNow,
    /// Persist the most recent checkpoint, emit `Done`, exit the
    /// worker.
    Stop,
}

/// Engine-side handle for flipping the boundary request.
///
/// Every write goes through this type, never a raw `watch::Sender`: the
/// checkpoint latch below is only sound if each write that moves the value
/// also passes through the latch's lock.
#[derive(Debug, Clone)]
pub struct Boundary {
    tx: watch::Sender<BoundaryRequest>,
    latch: Arc<Mutex<LatchState>>,
}

/// Who owns a `CheckpointNow` currently in force.
///
/// Invariant: `installation` is `Some` only while the watch reads
/// `CheckpointNow`. Every other write clears it under the same lock, so a
/// holder whose installation is gone owns nothing and its drop writes nothing.
#[derive(Debug, Default)]
struct LatchState {
    installation: Option<Installation>,
    next_id: u64,
}

#[derive(Debug)]
struct Installation {
    id: u64,
    /// Waiters still depending on this installation. Overlapping
    /// `checkpoint_now` calls JOIN the installation in force rather than
    /// install their own, and only the last one to leave restores, so no
    /// waiter loses the latch while it still waits for its quiescence.
    holders: usize,
    /// The request the installation displaced, restored by its last holder.
    previous: BoundaryRequest,
}

/// One waiter's hold on the `CheckpointNow` latch, from
/// [`Boundary::request_checkpoint`]. Dropping it leaves the latch; the last
/// holder of an installation still in force restores the request that
/// installation displaced. A hold whose installation was superseded - by a
/// pause, resume or stop written since, or by a later installation after
/// one of those - restores nothing, so it can neither clobber that write
/// nor clear a later request's latch.
#[derive(Debug)]
#[must_use = "dropping the hold releases the checkpoint latch at once"]
pub struct CheckpointLatch {
    boundary: Boundary,
    installation: u64,
}

impl Drop for CheckpointLatch {
    fn drop(&mut self) {
        let mut latch = self.boundary.lock_latch();
        let Some(installation) = latch.installation.as_mut() else {
            return;
        };
        if installation.id != self.installation {
            return;
        }
        installation.holders -= 1;
        if installation.holders > 0 {
            return;
        }
        let previous = installation.previous;
        latch.installation = None;
        // The invariant says the watch still reads `CheckpointNow`; the
        // comparison is the belt to it, never a second owner.
        self.boundary.tx.send_if_modified(|current| {
            if *current == BoundaryRequest::CheckpointNow && previous != *current {
                *current = previous;
                true
            } else {
                false
            }
        });
    }
}

impl Boundary {
    #[must_use]
    pub fn new() -> (Self, BoundaryView) {
        let (tx, rx) = watch::channel(BoundaryRequest::Run);
        (
            Self {
                tx,
                latch: Arc::default(),
            },
            BoundaryView { rx },
        )
    }

    fn lock_latch(&self) -> MutexGuard<'_, LatchState> {
        // The critical sections only move plain values, so a poisoned lock
        // still holds a consistent state.
        self.latch
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Unconditional write. `Stop` is not special here: the engine's
    /// own teardown path needs to be able to write it over anything.
    /// All non-teardown writes, including engine recovery, should go through
    /// [`Self::set_unless_stopped`] instead.
    ///
    /// A plain write takes the value away from any checkpoint latch, even
    /// when it writes `CheckpointNow` itself: the latch's holders then own
    /// nothing, and the value stays until another write moves it.
    pub fn set(&self, req: BoundaryRequest) {
        let mut latch = self.lock_latch();
        latch.installation = None;
        self.tx.send_replace(req);
    }

    /// Write `req` unless a stop has already been requested. Returns
    /// whether the value changed.
    ///
    /// `Stop` is terminal: the account is tearing down and its workers
    /// are meant to flush a final checkpoint and exit. A consumer
    /// `pause` or `resume`, or an engine auto-pause, racing teardown
    /// must not resurrect them - a `Pause` written over `Stop` parks
    /// the workers instead of letting them drain, and `detach` waits out its whole
    /// timeout.
    ///
    /// Like [`Self::set`], a write that is not refused takes the value away
    /// from any checkpoint latch, including one that writes the value already
    /// in force: a plain `CheckpointNow` over a latched one is that writer's
    /// request from then on, and the latch's last holder must not restore
    /// over it.
    pub fn set_unless_stopped(&self, req: BoundaryRequest) -> bool {
        let mut latch = self.lock_latch();
        self.tx.send_if_modified(|current| {
            if *current == BoundaryRequest::Stop {
                return false;
            }
            latch.installation = None;
            if *current == req {
                return false;
            }
            *current = req;
            true
        })
    }

    /// Put `CheckpointNow` in force and hold it for the caller. `None`
    /// means the boundary reads `Stop` and nothing was installed.
    ///
    /// Reading the previous value and installing the request in one
    /// atomic step matters: a separate `snapshot()` + `set()` pair
    /// leaves a window where a concurrent `Pause` is overwritten by
    /// `CheckpointNow` and then restored as the stale pre-pause value,
    /// silently undoing the pause. `Stop` is refused outright (see
    /// [`Self::set_unless_stopped`]).
    ///
    /// A request made while an installation is in force joins it instead
    /// of reporting `CheckpointNow` as the value to restore: the latch then
    /// stays in force until every holder has left, so the first waiter to
    /// finish cannot reopen admission under a second one still waiting. A
    /// `CheckpointNow` that no installation owns (a plain write) is
    /// displaced like any other value and restored as itself.
    pub fn request_checkpoint(&self) -> Option<CheckpointLatch> {
        let mut latch = self.lock_latch();
        let mut held = None;
        self.tx.send_if_modified(|current| {
            if *current == BoundaryRequest::Stop {
                return false;
            }
            if let Some(installation) = latch.installation.as_mut() {
                // In force: by the invariant the watch reads `CheckpointNow`.
                // No write, so no spurious wakeup for parked workers.
                installation.holders += 1;
                held = Some(installation.id);
                return false;
            }
            let id = latch.next_id;
            latch.next_id += 1;
            latch.installation = Some(Installation {
                id,
                holders: 1,
                previous: *current,
            });
            held = Some(id);
            if *current == BoundaryRequest::CheckpointNow {
                return false;
            }
            *current = BoundaryRequest::CheckpointNow;
            true
        });
        drop(latch);
        held.map(|installation| CheckpointLatch {
            boundary: self.clone(),
            installation,
        })
    }

    #[must_use]
    pub fn snapshot(&self) -> BoundaryRequest {
        *self.tx.borrow()
    }

    pub fn subscribe(&self) -> BoundaryView {
        BoundaryView {
            rx: self.tx.subscribe(),
        }
    }
}

impl Default for Boundary {
    fn default() -> Self {
        Self::new().0
    }
}

/// Per-worker view of the boundary. Cheaply cloneable.
#[derive(Debug, Clone)]
pub struct BoundaryView {
    rx: watch::Receiver<BoundaryRequest>,
}

impl BoundaryView {
    /// Cheap, non-blocking read of the current request. Workers call
    /// this at the top of each batch iteration.
    #[must_use]
    pub fn peek(&self) -> BoundaryRequest {
        *self.rx.borrow()
    }

    /// Interrupt a producer that is waiting before admitting a publication.
    pub(crate) async fn publication_interrupted(&mut self) -> crate::Error {
        loop {
            match self.peek() {
                BoundaryRequest::Pause => return crate::Error::Paused,
                BoundaryRequest::Stop => return crate::Error::ShuttingDown,
                BoundaryRequest::Run | BoundaryRequest::CheckpointNow => {}
            }
            if self.changed().await.is_none() {
                return crate::Error::ShuttingDown;
            }
        }
    }

    /// Park until the request changes. Returns the new request or
    /// `None` if every sender has dropped (engine teardown).
    pub async fn changed(&mut self) -> Option<BoundaryRequest> {
        if self.rx.changed().await.is_err() {
            return None;
        }
        Some(*self.rx.borrow())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_request_is_run() {
        let (b, v) = Boundary::new();
        assert_eq!(b.snapshot(), BoundaryRequest::Run);
        assert_eq!(v.peek(), BoundaryRequest::Run);
    }

    #[test]
    fn set_propagates() {
        let (b, v) = Boundary::new();
        b.set(BoundaryRequest::Pause);
        assert_eq!(v.peek(), BoundaryRequest::Pause);
        b.set(BoundaryRequest::Stop);
        assert_eq!(v.peek(), BoundaryRequest::Stop);
    }

    #[test]
    fn stop_is_terminal_for_consumer_writes() {
        let (b, _v) = Boundary::new();
        b.set(BoundaryRequest::Stop);

        assert!(!b.set_unless_stopped(BoundaryRequest::Pause));
        assert_eq!(b.snapshot(), BoundaryRequest::Stop);
        assert!(!b.set_unless_stopped(BoundaryRequest::Run));
        assert_eq!(b.snapshot(), BoundaryRequest::Stop);
        assert!(b.request_checkpoint().is_none());
        assert_eq!(b.snapshot(), BoundaryRequest::Stop);
    }

    #[test]
    fn the_latch_holds_until_its_last_overlapping_holder_leaves() {
        let (b, _v) = Boundary::new();
        let first = b.request_checkpoint().expect("installed");
        let second = b.request_checkpoint().expect("joined");
        // The first waiter finishing must not reopen admission under the
        // second, which still waits for its own quiescence.
        drop(first);
        assert_eq!(b.snapshot(), BoundaryRequest::CheckpointNow);
        drop(second);
        assert_eq!(b.snapshot(), BoundaryRequest::Run);
    }

    #[test]
    fn a_superseded_holder_cannot_clear_a_later_installation() {
        let (b, _v) = Boundary::new();
        let first = b.request_checkpoint().expect("installed");
        assert!(b.set_unless_stopped(BoundaryRequest::Run));
        let third = b.request_checkpoint().expect("a fresh installation");
        drop(first);
        assert_eq!(
            b.snapshot(),
            BoundaryRequest::CheckpointNow,
            "the resumed-over holder owns nothing"
        );
        drop(third);
        assert_eq!(b.snapshot(), BoundaryRequest::Run);
    }

    #[test]
    fn the_last_holder_restores_a_pause_it_displaced() {
        let (b, _v) = Boundary::new();
        b.set(BoundaryRequest::Pause);
        let held = b.request_checkpoint().expect("installed");
        assert_eq!(b.snapshot(), BoundaryRequest::CheckpointNow);
        drop(held);
        assert_eq!(b.snapshot(), BoundaryRequest::Pause);
    }

    #[test]
    fn a_write_during_the_latch_wins_over_its_restore() {
        let (b, _v) = Boundary::new();
        let held = b.request_checkpoint().expect("installed");
        assert!(b.set_unless_stopped(BoundaryRequest::Pause));
        drop(held);
        assert_eq!(b.snapshot(), BoundaryRequest::Pause);

        // A plain write of the latched value itself is that writer's request
        // from then on; the latch's last holder must not restore over it.
        let held = b.request_checkpoint().expect("installed over the pause");
        assert!(!b.set_unless_stopped(BoundaryRequest::CheckpointNow));
        drop(held);
        assert_eq!(b.snapshot(), BoundaryRequest::CheckpointNow);
    }
}

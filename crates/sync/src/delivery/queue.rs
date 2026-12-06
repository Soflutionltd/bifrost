use super::MultiplexerEvent;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc};

/// Every publication goes to the entire live set. The unread suffixes of any
/// two subscribers are nested, so a permit shared by all copies charges the
/// slowest reader. A new subscriber starts empty and can accept any already
/// reserved unit. Advisory traffic has its own nonblocking allowance.
#[derive(Debug)]
pub(super) struct NumberedQueues {
    data: Arc<Semaphore>,
    advisory: Arc<Semaphore>,
}

impl NumberedQueues {
    pub(super) fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "numbered delivery capacity must be positive");
        Self {
            data: Arc::new(Semaphore::new(capacity)),
            advisory: Arc::new(Semaphore::new(capacity)),
        }
    }

    pub(super) async fn reserve(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.data).acquire_owned().await.ok()
    }

    pub(super) fn try_reserve(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.data).try_acquire_owned().ok()
    }

    pub(super) fn try_advisory(&self) -> Option<OwnedSemaphorePermit> {
        Arc::clone(&self.advisory).try_acquire_owned().ok()
    }

    /// A termination must reach every numbered reader even when the advisory
    /// allowance is spent, or a consumer drains its queue and waits forever on
    /// a scope that stopped. Grow the allowance by one for it; terminations
    /// are once per scope end, so the growth is bounded by scope churn.
    pub(super) fn force_advisory(&self) -> Option<OwnedSemaphorePermit> {
        if let Some(permit) = self.try_advisory() {
            return Some(permit);
        }
        self.advisory.add_permits(1);
        self.try_advisory()
    }

    pub(super) fn close(&self) {
        self.data.close();
        self.advisory.close();
    }
}

/// The unbounded channel is bounded by the shared permits in its messages.
/// One node can carry a lead and marker so a capacity of one can publish both.
pub(super) type QueueSender = mpsc::UnboundedSender<QueuedPublication>;

#[derive(Debug)]
pub(super) struct QueuedPublication {
    lead: Option<MultiplexerEvent>,
    event: MultiplexerEvent,
    _permit: Arc<OwnedSemaphorePermit>,
}

impl QueuedPublication {
    pub(super) fn new(
        lead: Option<MultiplexerEvent>,
        event: MultiplexerEvent,
        permit: Arc<OwnedSemaphorePermit>,
    ) -> Self {
        Self {
            lead,
            event,
            _permit: permit,
        }
    }
}

pub(super) struct QueueReader {
    rx: mpsc::UnboundedReceiver<QueuedPublication>,
    tail: Option<QueuedPublication>,
}

impl QueueReader {
    pub(super) fn channel() -> (QueueSender, Self) {
        let (tx, rx) = mpsc::unbounded_channel();
        (tx, Self { rx, tail: None })
    }

    pub(super) async fn recv(&mut self) -> Option<QueuedPublication> {
        match self.tail.take() {
            Some(tail) => Some(tail),
            None => self.rx.recv().await,
        }
    }

    pub(super) fn try_recv(&mut self) -> Result<QueuedPublication, broadcast::error::TryRecvError> {
        if let Some(tail) = self.tail.take() {
            return Ok(tail);
        }
        self.rx.try_recv().map_err(|error| match error {
            mpsc::error::TryRecvError::Empty => broadcast::error::TryRecvError::Empty,
            mpsc::error::TryRecvError::Disconnected => broadcast::error::TryRecvError::Closed,
        })
    }

    pub(super) fn read(&mut self, mut publication: QueuedPublication) -> MultiplexerEvent {
        if let Some(lead) = publication.lead.take() {
            self.tail = Some(publication);
            return lead;
        }
        publication.event
    }
}

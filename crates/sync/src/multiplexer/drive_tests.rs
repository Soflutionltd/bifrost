//! The live change drive, exercised through the crate-private test door with
//! the shape every production drive has: a control whose boundary is the one
//! the drive watches, and the registry's own cursor under its drive
//! generation.
//!
//! These were external tests of the public `drive_changes_stream` until that
//! door was removed by owner ruling (2026-12-06); they moved here unchanged in
//! what they pin.

use std::sync::Arc;
use std::time::Duration;

use bifrost_types::{Account, Batch, Checkpoint, CursorScope, PageBoundary, SyncEvent};

use crate::cancel::{Boundary, BoundaryRequest, BoundaryView};
use crate::control::SyncControl;
use crate::cursor::CursorRegistry;
use crate::delivery::{ChangeDelivery, ChangesReceiver};
use crate::error::Error;
use crate::multiplexer::ChangesEvent;
use crate::test_common::{StubAccount, cursor_for};

/// Long enough that a scheduling hiccup cannot fail the test, short enough that
/// a missing arm cannot pass it. The real distinction is unbounded versus
/// prompt, not one duration versus another.
const PROMPT: Duration = Duration::from_secs(5);

struct Harness {
    account: Arc<StubAccount>,
    boundary: Boundary,
    control: SyncControl,
    cursors: Arc<CursorRegistry>,
    delivery: Arc<ChangeDelivery>,
    rx: Option<ChangesReceiver>,
    _watches: (
        tokio::sync::watch::Receiver<bifrost_types::Priority>,
        tokio::sync::watch::Receiver<Option<bifrost_types::BandwidthCap>>,
    ),
}

impl Harness {
    fn new(account: StubAccount) -> Self {
        let (boundary, _) = Boundary::new();
        let (priority, p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, b) = tokio::sync::watch::channel(None);
        let control = SyncControl::new(
            bifrost_types::AccountId("drive".into()),
            boundary.clone(),
            priority,
            bandwidth,
        );
        let delivery = Arc::new(ChangeDelivery::with_ring_capacity(16));
        let rx = delivery.observe();
        let cursors = Arc::new(CursorRegistry::new());
        cursors.put(cursor_for(&CursorScope::Account, b"live"));
        Self {
            account: Arc::new(account),
            boundary,
            control,
            cursors,
            delivery,
            rx: Some(rx),
            _watches: (p, b),
        }
    }

    fn rx(&mut self) -> &mut ChangesReceiver {
        self.rx.as_mut().expect("receiver kept")
    }

    /// An owned future over a drive of the registry's cursor, watching `view`.
    fn drive_with(
        &self,
        view: BoundaryView,
    ) -> impl std::future::Future<Output = Result<ChangesEvent, Error>> + Send + 'static {
        let scope = CursorScope::Account;
        let account = Arc::clone(&self.account);
        let cursors = Arc::clone(&self.cursors);
        let delivery = Arc::clone(&self.delivery);
        let control = self.control.clone();
        let generation = cursors.drive_generation(&scope);
        let cursor = cursors.snapshot(&scope).expect("installed cursor");
        async move {
            super::drive_changes_stream(
                account.as_ref() as &dyn Account,
                scope,
                cursor,
                cursors,
                delivery,
                view,
                control,
                generation,
            )
            .await
        }
    }

    fn drive(
        &self,
    ) -> impl std::future::Future<Output = Result<ChangesEvent, Error>> + Send + 'static {
        self.drive_with(self.boundary.subscribe())
    }
}

/// A provider whose stream never yields nor ends, and a signal raised once the
/// drive has opened it.
fn wedged() -> (
    StubAccount,
    Arc<tokio::sync::Notify>,
    Arc<tokio::sync::Notify>,
) {
    let mut account = StubAccount::new(vec![CursorScope::Account]);
    let release = Arc::new(tokio::sync::Notify::new());
    account.changes_stall = Some(Arc::clone(&release));
    let opened = Arc::new(tokio::sync::Notify::new());
    let signal = Arc::clone(&opened);
    account.changes_hook = Some(Arc::new(move |_| {
        signal.notify_one();
        Vec::new()
    }));
    (account, opened, release)
}

// A provider stream that neither yields nor ends must not park its driver.
//
// The shape these pin is a wedge, not a slow server. Per-scope poll tasks are
// spawned with their `JoinHandle` discarded, so a wedged drive is not among
// the workers `detach` waits on: without the poll arms it SURVIVED detach,
// holding an `Arc<dyn Account>`, a scheduler admission and a `ChangeDelivery`.
// `SyncControl::pause` was wedged by the same stream, because the drive's
// activity guard is held across the poll. Every test here would hang rather
// than fail without the arm, so each is wrapped in a timeout: the assertion IS
// promptness.

/// `Stop` published while the drive is parked on the provider ends it. This is
/// the detach case: `DetachingAccount::begin` publishes `Stop` on the boundary
/// before it cancels the slot.
#[tokio::test]
async fn a_stop_ends_a_drive_parked_on_a_wedged_provider() {
    let (account, opened, release) = wedged();
    let h = Harness::new(account);
    let drive = tokio::spawn(h.drive());
    // The request lands while the drive is parked in the provider poll, so
    // this exercises the select arm rather than an entry check.
    opened.notified().await;
    h.boundary.set(BoundaryRequest::Stop);

    let outcome = tokio::time::timeout(PROMPT, drive)
        .await
        .expect("a stopped drive must not wait on the provider")
        .expect("drive task")
        .expect("stopping is not an error");
    assert!(matches!(outcome, ChangesEvent::Stopped), "{outcome:?}");
    release.notify_waiters();
}

/// `Pause` ends it too, and that is not a nicety: `SyncControl::pause` waits
/// for quiescence while the drive holds its activity guard across the poll,
/// so without this arm a wedged provider hangs `pause` exactly as it hung
/// `detach`.
#[tokio::test]
async fn a_pause_ends_a_drive_parked_on_a_wedged_provider() {
    let (account, opened, release) = wedged();
    let h = Harness::new(account);
    let drive = tokio::spawn(h.drive());
    opened.notified().await;
    h.boundary.set(BoundaryRequest::Pause);

    let outcome = tokio::time::timeout(PROMPT, drive)
        .await
        .expect("a paused drive must not wait on the provider")
        .expect("drive task")
        .expect("pausing is not an error");
    assert!(matches!(outcome, ChangesEvent::Paused), "{outcome:?}");
    release.notify_waiters();
}

/// A `Stop` the view has ALREADY SEEN still ends the drive, before it polls
/// the provider. `changed()` reports only versions its receiver has not
/// observed, so after `spawn_scope_poll_inner`'s pause-park loop consumes the
/// transition nothing would wake the drive again. Since the control shares the
/// boundary, the activity admission refuses first; the poll's own peek is the
/// second guard, for a request landing between admission and the poll.
#[tokio::test]
async fn a_stop_the_view_has_already_seen_still_ends_the_drive() {
    let (account, _opened, release) = wedged();
    let polled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = Arc::clone(&polled);
    let mut account = account;
    account.changes_hook = Some(Arc::new(move |_| {
        seen.store(true, std::sync::atomic::Ordering::SeqCst);
        Vec::new()
    }));
    let h = Harness::new(account);
    let mut view = h.boundary.subscribe();
    h.boundary.set(BoundaryRequest::Stop);
    // Consume the transition, exactly as the poll loop's pause park does.
    assert_eq!(view.changed().await, Some(BoundaryRequest::Stop));

    let outcome = tokio::time::timeout(PROMPT, h.drive_with(view))
        .await
        .expect("a drive entered under Stop must not poll the provider at all")
        .expect("stopping is not an error");
    assert!(matches!(outcome, ChangesEvent::Stopped), "{outcome:?}");
    assert!(!polled.load(std::sync::atomic::Ordering::SeqCst));
    release.notify_waiters();
}

/// `CheckpointNow` does NOT cut the poll. It is the one request whose meaning
/// is "give me a durable cursor", and only a checkpoint-bearing event can
/// supply one. Also the negative half of the arm: the drive is not simply
/// returning on any boundary traffic.
#[tokio::test]
async fn a_checkpoint_request_does_not_cut_a_parked_poll() {
    let (account, opened, release) = wedged();
    let h = Harness::new(account);
    let mut drive = tokio::spawn(h.drive());
    opened.notified().await;
    h.boundary.set(BoundaryRequest::CheckpointNow);
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut drive)
            .await
            .is_err(),
        "a checkpoint request is not satisfied by abandoning the wait for one"
    );

    // The drive is genuinely still driving: releasing the provider ends the
    // stream and the drive completes.
    release.notify_waiters();
    let outcome = tokio::time::timeout(PROMPT, drive)
        .await
        .expect("the released stream ends the drive")
        .expect("drive task")
        .expect("ending is not an error");
    assert!(matches!(outcome, ChangesEvent::Done), "{outcome:?}");
}

/// A transition that is not a cancellation resumes the poll rather than ending
/// the drive: Run -> CheckpointNow -> Run, with no Stop and no Pause.
#[tokio::test]
async fn an_irrelevant_boundary_transition_resumes_the_poll() {
    let (account, opened, release) = wedged();
    let h = Harness::new(account);
    let mut drive = tokio::spawn(h.drive());
    opened.notified().await;
    h.boundary.set(BoundaryRequest::CheckpointNow);
    tokio::task::yield_now().await;
    h.boundary.set(BoundaryRequest::Run);
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut drive)
            .await
            .is_err(),
        "neither transition asked the drive to stop"
    );

    release.notify_waiters();
    let outcome = tokio::time::timeout(PROMPT, drive)
        .await
        .expect("the released stream ends the drive")
        .expect("drive task")
        .expect("ending is not an error");
    assert!(matches!(outcome, ChangesEvent::Done), "{outcome:?}");
}

/// A provider that violates the batch boundary contract must STOP the scope,
/// not be logged and retried. A bare engine error is only logged before the
/// poll loop re-enters from the same unchanged cursor: against a provider that
/// keeps doing it, an unbounded run of requests with no recovery and nothing
/// telling a consumer the scope stopped. The driver must stop at the first bad
/// batch, report a terminal `Terminated`, and publish the termination.
#[tokio::test]
async fn a_partial_batch_carrying_a_checkpoint_terminates_the_scope() {
    let mut account = StubAccount::new(vec![CursorScope::Account]);
    account.changes_hook = Some(Arc::new(|cursor| {
        let bad = || {
            SyncEvent::Batch(Batch {
                items: Vec::new(),
                page_boundary: PageBoundary::Partial,
                server_latency: Duration::ZERO,
                bytes_in: 0,
                checkpoint: Some(Checkpoint::Change(cursor_for(&cursor.scope, b"next"))),
            })
        };
        vec![bad(), bad()]
    }));
    let mut h = Harness::new(account);
    let outcome = h
        .drive()
        .await
        .expect("the violation is reported as a terminated scope, not an engine error");
    let ChangesEvent::Terminated(error) = outcome else {
        panic!("a boundary violation must terminate the scope, got {outcome:?}");
    };
    assert!(
        error.recovery().is_terminal(),
        "a non-terminal class would send the poll loop back at the same cursor: {:?}",
        error.recovery()
    );
    let published = h
        .rx()
        .try_recv()
        .expect("subscribers must be told the scope terminated");
    assert!(
        matches!(published.event.as_ref(), SyncEvent::Terminated(_)),
        "the published event must be the termination, got {:?}",
        published.event
    );
    assert!(
        h.rx().try_recv().is_err(),
        "the driver stops on the first bad batch"
    );
}

/// Every checkpoint the live driver publishes carries a publication id. The
/// acknowledgement path resolves coverage BY PUBLICATION, not by checkpoint
/// equality, so a checkpoint broadcast without one cannot be acknowledged
/// against its own claim.
#[tokio::test]
async fn a_published_change_checkpoint_always_carries_its_publication_id() {
    let mut account = StubAccount::new(vec![CursorScope::Account]);
    account.changes_hook = Some(Arc::new(|cursor| {
        vec![SyncEvent::Batch(Batch {
            items: Vec::new(),
            page_boundary: PageBoundary::Final,
            server_latency: Duration::ZERO,
            bytes_in: 0,
            checkpoint: Some(Checkpoint::Change(cursor_for(&cursor.scope, b"next"))),
        })]
    }));
    let h = Harness::new(account);
    // Read from a numbered receiver: observer ring copies (the harness's
    // observer included) never carry a token.
    let mut numbered = h.delivery.subscribe(h.control.clone());
    h.drive().await.expect("the stub stream completes cleanly");
    let published = numbered.try_recv().expect("a batch reached subscribers");
    assert!(published.checkpoint.is_some());
    assert!(
        published.ack_token().is_some(),
        "a checkpoint published without an id cannot be acknowledged against its own claim"
    );
}

#[tokio::test]
async fn live_exposure_survives_writer_abort_before_any_gap_is_raised() {
    use crate::cursor::{CheckpointStore, InMemoryCheckpointStore};
    use crate::engine::writer::WriterHandle;
    use bifrost_types::{AccountId, Change, ObjectChange, ObjectChangeKind, ObjectId};

    let scope = CursorScope::Account;
    let mut account = StubAccount::new(vec![scope.clone()]);
    account.changes_hook = Some(Arc::new(|_| {
        vec![SyncEvent::Batch(Batch {
            items: vec![Change::ObjectChange(ObjectChange {
                id: ObjectId("deleted".into()),
                kind: ObjectChangeKind::Destroyed,
            })],
            page_boundary: PageBoundary::Page,
            server_latency: Duration::ZERO,
            bytes_in: 0,
            checkpoint: None,
        })]
    }));
    let h = Harness::new(account);
    let id = AccountId("drive".into());
    let store = Arc::new(InMemoryCheckpointStore::new());
    let (writer, task) =
        WriterHandle::spawn(id.clone(), Arc::clone(&store) as _, h.control.clone(), 4);
    let mut receiver = h.delivery.subscribe(h.control.clone());
    let mut drive = std::pin::pin!(h.drive());
    assert!(futures::poll!(&mut drive).is_pending());
    assert!(
        receiver.try_recv().is_err(),
        "must wait for the marker write"
    );
    drive.await.expect("live drive");
    assert!(matches!(
        receiver.try_recv().expect("live deletion").event.as_ref(),
        SyncEvent::Batch(_)
    ));
    assert!(!h.control.publication_ledger().has_delivery_gaps());
    let ledger = store.get_ledger(&id).await.expect("persisted ledger");
    assert_eq!(
        ledger.live_exposure.as_slice(),
        std::slice::from_ref(&scope)
    );
    assert!(ledger.rebaseline_demands().is_empty());

    // Lose the writer and all its in-memory exposure before receiver departure
    // can turn the exposure into a gap. The new control has no access to it.
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    drop(writer);
    let restart = Harness::new(StubAccount::new(vec![scope.clone()]));
    let (writer, task) =
        WriterHandle::spawn(id.clone(), Arc::clone(&store) as _, restart.control, 4);
    writer
        .get_ledger()
        .await
        .expect("recover before serving reads");
    let ledger = store.get_ledger(&id).await.expect("durably recovered");
    assert!(ledger.live_exposure.is_empty());
    assert!(matches!(
        ledger.rebaseline_demands(),
        [demand] if demand.target == crate::RebaselineTarget::Scope(scope)
            && demand.reason == crate::RebaselineReason::DeliveryGap
    ));
    drop(writer);
    task.await.expect("writer drained");
}

/// A provider `Terminated` on a drive whose status event reaches no receiver
/// still owns recovery: the drive answers `Terminated` with the error, never a
/// quiet `Done` that hides it. (The removed control-less door answered `Done`
/// here.)
#[tokio::test]
async fn a_termination_nobody_received_still_reaches_recovery() {
    let mut account = StubAccount::new(vec![CursorScope::Account]);
    account.changes_hook = Some(Arc::new(|_| {
        vec![SyncEvent::Terminated(
            crate::engine_errors::restart_scope_error(
                CursorScope::Account,
                bifrost_types::AccountOperation::SyncChanges,
            ),
        )]
    }));
    let mut h = Harness::new(account);
    // No receiver at all: the harness's observer is dropped before the
    // drive runs.
    h.rx = None;
    let outcome = h.drive().await.expect("drive");
    assert!(
        matches!(outcome, ChangesEvent::Terminated(_)),
        "a provider termination must reach recovery: {outcome:?}"
    );
}

#[tokio::test]
async fn certified_frontier_requires_numbered_terminal_delivery() {
    let mut account = StubAccount::new(vec![CursorScope::Account]);
    let frontier = bifrost_types::LiveFrontier::new(tokio::time::Instant::now());
    account.changes_hook = Some(Arc::new(move |cursor| {
        vec![SyncEvent::CaughtUp {
            checkpoint: Some(Checkpoint::Change(cursor_for(&cursor.scope, b"frontier"))),
            frontier,
        }]
    }));
    let h = Harness::new(account);

    // The broadcast observer is insufficient evidence for a consumer sweep.
    assert!(matches!(
        h.drive().await.expect("drive"),
        ChangesEvent::Done
    ));

    let mut numbered = h.delivery.subscribe(h.control.clone());
    assert!(matches!(
        h.drive().await.expect("drive"),
        ChangesEvent::CaughtUp(certified) if certified == frontier
    ));
    let terminal = numbered.try_recv().expect("numbered terminal publication");
    assert!(matches!(terminal.event.as_ref(), SyncEvent::Done(Some(_))));
    assert!(terminal.ack_token().is_some());
}

#[tokio::test]
async fn replacement_cuts_a_drive_stalled_on_its_provider_stream() {
    use crate::cursor::DriveOutcome;

    let (account, opened, _release) = wedged();
    let h = Harness::new(account);
    let scope = CursorScope::Account;
    let lifetime = h.cursors.scope_cancel(&scope).expect("poll lifetime");
    let drive = h.cursors.with_drive_entry(&scope, |entry, generation| {
        super::changes::drive_changes_stream_admitted(
            h.account.as_ref(),
            scope.clone(),
            entry.cursor.clone(),
            Arc::clone(&h.cursors),
            Arc::clone(&h.delivery),
            h.boundary.subscribe(),
            h.control.clone(),
            generation,
            None,
            Some(entry),
        )
    });
    let mut drive = std::pin::pin!(drive);
    assert!(futures::poll!(&mut drive).is_pending());
    opened.notified().await;
    assert!(h.cursors.put(cursor_for(&scope, b"replacement")));
    assert!(matches!(
        futures::poll!(&mut drive),
        std::task::Poll::Ready(DriveOutcome::Superseded)
    ));
    assert!(!lifetime.is_cancelled());
    let next = h
        .cursors
        .with_drive_entry(&scope, |entry, _| async { entry.cursor })
        .await;
    assert!(
        matches!(next, DriveOutcome::Completed(cursor) if cursor.server_state.bytes == b"replacement")
    );
}

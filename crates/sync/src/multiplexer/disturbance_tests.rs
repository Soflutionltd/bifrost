//! A live drive asks for its scope's fresh walk as soon as a delivery
//! disturbance voids the scope's establishment window, rather than waiting for
//! a publication the voided window would refuse.
//!
//! The shape these pin: an inventory-fusion walk installs its cursor and its
//! `Done` is not yet durable when the receiver holding its prefix departs. If
//! the scope then publishes nothing more, the only thing standing between the
//! consumer and the lost prefix is the restart, and before the drive watched
//! for it nothing asked until the folder next changed.

use std::sync::Arc;

use bifrost_types::{CursorScope, SyncEvent};

use crate::control::SyncControl;
use crate::cursor::{CursorRegistry, PendingCoverage};
use crate::delivery::ChangeDelivery;
use crate::multiplexer::ChangesEvent;
use crate::test_common::{StubAccount, cursor_for};

struct Harness {
    coverage: Arc<PendingCoverage>,
    control: SyncControl,
    delivery: Arc<ChangeDelivery>,
    cursors: Arc<CursorRegistry>,
    _views: (
        crate::cancel::BoundaryView,
        tokio::sync::watch::Receiver<bifrost_types::Priority>,
        tokio::sync::watch::Receiver<Option<bifrost_types::BandwidthCap>>,
    ),
}

impl Harness {
    fn new() -> Self {
        let coverage = Arc::new(PendingCoverage::new());
        let (boundary, view) = crate::cancel::Boundary::new();
        let (priority, p) = tokio::sync::watch::channel(bifrost_types::Priority::Normal);
        let (bandwidth, b) = tokio::sync::watch::channel(None);
        let control = SyncControl::new_with_publications(
            bifrost_types::AccountId("disturbance".into()),
            boundary,
            priority,
            bandwidth,
            Arc::clone(&coverage),
        );
        let (broadcast, _) = tokio::sync::broadcast::channel(64);
        let delivery = Arc::new(ChangeDelivery::new(broadcast));
        let cursors = Arc::new(CursorRegistry::new());
        cursors.put(cursor_for(&CursorScope::Account, b"done"));
        Self {
            coverage,
            control,
            delivery,
            cursors,
            _views: (view, p, b),
        }
    }

    async fn drive(&self, account: &StubAccount) -> ChangesEvent {
        let scope = CursorScope::Account;
        let generation = self.cursors.drive_generation(&scope);
        let cursor = self.cursors.snapshot(&scope).expect("installed cursor");
        super::drive_changes_stream(
            account,
            scope,
            cursor,
            Arc::clone(&self.cursors),
            Arc::clone(&self.delivery),
            self._views.0.clone(),
            Some(self.control.clone()),
            Some(generation),
        )
        .await
        .expect("drive")
    }
}

fn restarts(outcome: &ChangesEvent) -> bool {
    matches!(
        outcome,
        ChangesEvent::Terminated(error) if matches!(
            error.recovery(),
            bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(_))
        )
    )
}

/// A quiet drive - the provider yields nothing and never ends - wakes on the
/// departure that voids its scope's window and asks for the restart.
///
/// Ablation: dropping the disturbance arm from `poll_next_event` leaves the
/// drive parked on the provider forever (the test watchdog fails it).
#[tokio::test]
async fn a_quiet_drive_restarts_its_scope_when_the_window_is_voided() {
    let h = Harness::new();
    let departing = h
        .delivery
        .subscribe(Some(h.control.clone()), Arc::clone(&h.coverage));
    let mut staying = h
        .delivery
        .subscribe(Some(h.control.clone()), Arc::clone(&h.coverage));
    h.coverage.open_establishment(&CursorScope::Account);

    let opened = Arc::new(tokio::sync::Notify::new());
    let signal = Arc::clone(&opened);
    let mut account = StubAccount::new(vec![CursorScope::Account]);
    account.changes_stall = Some(Arc::new(tokio::sync::Notify::new()));
    account.changes_hook = Some(Arc::new(move |_| {
        signal.notify_one();
        Vec::new()
    }));

    let drive = h.drive(&account);
    tokio::pin!(drive);
    // Run the drive until its provider stream is open (and so its watch is
    // subscribed), then depart.
    tokio::select! {
        biased;
        () = opened.notified() => {}
        outcome = &mut drive => panic!("the drive ended before any disturbance: {outcome:?}"),
    }
    drop(departing);
    let outcome = drive.await;
    assert!(restarts(&outcome), "{outcome:?}");
    let mut terminated = false;
    while let Ok(event) = staying.try_recv() {
        terminated |= matches!(event.event.as_ref(), SyncEvent::Terminated(_));
    }
    assert!(
        terminated,
        "the remaining consumer learns the scope stopped"
    );
}

/// A drive that starts on a scope whose window is already void - the cursor a
/// reattach staged and cut over after the disturbance, or one whose drive was
/// between turns - asks for the restart before it opens the provider stream.
///
/// Ablation: dropping the start check opens the stream and parks.
#[tokio::test]
async fn a_drive_starting_on_a_voided_window_restarts_without_polling() {
    let h = Harness::new();
    let departing = h
        .delivery
        .subscribe(Some(h.control.clone()), Arc::clone(&h.coverage));
    h.coverage.open_establishment(&CursorScope::Account);
    drop(departing);
    assert!(h.coverage.establishment_disturbed(&CursorScope::Account));

    let polled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = Arc::clone(&polled);
    let mut account = StubAccount::new(vec![CursorScope::Account]);
    account.changes_stall = Some(Arc::new(tokio::sync::Notify::new()));
    account.changes_hook = Some(Arc::new(move |_| {
        seen.store(true, std::sync::atomic::Ordering::SeqCst);
        Vec::new()
    }));
    let outcome = h.drive(&account).await;
    assert!(restarts(&outcome), "{outcome:?}");
    assert!(!polled.load(std::sync::atomic::Ordering::SeqCst));
}

/// The wake is account-wide. Another scope's disturbance wakes the drive, and
/// the drive goes back to waiting rather than restarting a scope whose own
/// window is clean.
#[tokio::test]
async fn another_scopes_disturbance_leaves_the_drive_running() {
    let h = Harness::new();
    let other = CursorScope::Folder(bifrost_types::FolderId("other".into()));
    let departing = h
        .delivery
        .subscribe(Some(h.control.clone()), Arc::clone(&h.coverage));
    let _staying = h
        .delivery
        .subscribe(Some(h.control.clone()), Arc::clone(&h.coverage));
    h.coverage.open_establishment(&other);

    let opened = Arc::new(tokio::sync::Notify::new());
    let signal = Arc::clone(&opened);
    let release = Arc::new(tokio::sync::Notify::new());
    let mut account = StubAccount::new(vec![CursorScope::Account]);
    account.changes_stall = Some(Arc::clone(&release));
    account.changes_hook = Some(Arc::new(move |_| {
        signal.notify_one();
        Vec::new()
    }));

    let drive = h.drive(&account);
    tokio::pin!(drive);
    tokio::select! {
        biased;
        () = opened.notified() => {}
        outcome = &mut drive => panic!("the drive ended before any disturbance: {outcome:?}"),
    }
    drop(departing);
    assert!(h.coverage.establishment_disturbed(&other));
    // Let the drive observe the wake; it must still be waiting afterwards.
    for _ in 0..16 {
        tokio::select! {
            biased;
            outcome = &mut drive => panic!("another scope's disturbance ended the drive: {outcome:?}"),
            () = tokio::task::yield_now() => {}
        }
    }
    release.notify_one();
    let outcome = drive.await;
    assert!(!restarts(&outcome), "{outcome:?}");
}

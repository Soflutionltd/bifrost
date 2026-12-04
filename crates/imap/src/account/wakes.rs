//! The account's `Account::scope_wakes` channel and the evidence that feeds it.
//!
//! Two producers share one broadcast channel. Retention (`retained.rs`) wakes
//! a folder whose waiter can claim a slot; that hint is unconditional. A data
//! command wakes the folder it ran on when its own response reports a message
//! the command did not name (`observed`): another client changed or removed
//! mail in that folder, the server announced it once on this session, and the
//! next changes pass is the only reader that can turn it into a change. An
//! enterprise Outlook user who marks a message read on their phone while the
//! desktop is moving mail in the same folder expects the desktop to show it
//! promptly, not at the folder's next backed-off poll.
//!
//! Only evidence whose folder is exact is taken: rows inside a command's own
//! response, on a session the operation itself selected on that folder. The
//! typed event queue of a data session is not drained: nothing records which
//! selection a queued response belongs to, and a SELECT flattens the old
//! mailbox's pre-`[CLOSED]` data with the new one's, so a drain at checkin
//! would wake the wrong folder and miss the right one.
//!
//! A wake carries no message state. A misattributed or redundant wake costs one
//! poll; a MODSEQ or Basic `Updated` built from the same evidence could corrupt
//! a cache or invalidate a cursor, so none is built. Without CONDSTORE an
//! ordinary pass reads flags only from what its SELECT happens to carry, so a
//! wake cannot reliably surface a flag change there, which stays the
//! documented Basic limitation.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use bifrost_types::{AccountStream, CursorScope};
use tokio::sync::broadcast;
use tokio::time::Instant;

use crate::types::response::Removal;
use crate::types::{ExpungeResult, FetchResponse, MailboxName};

use super::UidSet;

/// Minimum spacing between two data-derived wakes of one folder. The sync
/// engine treats a hint that arrives during a pass as a reason to skip the
/// next wait, so a provider that reports an out-of-operand row on every pass
/// would otherwise defeat the adaptive poll cadence for good. Retention wakes
/// are not gated.
pub(crate) const OBSERVED_WAKE_INTERVAL: Duration = Duration::from_secs(30);

pub(crate) struct ScopeWakes {
    state: Mutex<State>,
}

struct State {
    /// `None` after account close: subscribers end and nothing is sent.
    tx: Option<broadcast::Sender<CursorScope>>,
    /// When each folder last had a data-derived wake DELIVERED to a
    /// subscriber, pruned to the current interval. A suppressed observation
    /// does not move the window, so steady evidence still wakes once per
    /// interval.
    observed: HashMap<MailboxName, Instant>,
}

impl ScopeWakes {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(State {
                tx: Some(broadcast::channel(64).0),
                observed: HashMap::new(),
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn subscribe(&self) -> Option<AccountStream<CursorScope>> {
        let mut rx = self.lock().tx.as_ref()?.subscribe();
        Some(Box::pin(async_stream::stream! {
            loop {
                match rx.recv().await {
                    Ok(scope) => yield scope,
                    Err(broadcast::error::RecvError::Lagged(_)) => (),
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        }))
    }

    /// An ungated wake (retention: a waiter can claim its slot).
    pub(crate) fn wake(&self, folder: &MailboxName) {
        if let Some(tx) = &self.lock().tx {
            let _ = tx.send(super::folder_scope(folder));
        }
    }

    /// A command's response on `folder` reported a message outside its own
    /// operand. Wakes the folder unless it had a data-derived wake within
    /// [`OBSERVED_WAKE_INTERVAL`]; the dropped hint costs only latency, since
    /// hints are advisory and normal polling stays in place.
    pub(crate) fn observed(&self, folder: &MailboxName) {
        let now = Instant::now();
        let mut state = self.lock();
        let Some(tx) = state.tx.clone() else {
            return;
        };
        if state
            .observed
            .get(folder)
            .is_some_and(|last| now.saturating_duration_since(*last) < OBSERVED_WAKE_INTERVAL)
        {
            return;
        }
        // A send with no subscriber reached nobody, so it opens no window.
        if tx.send(super::folder_scope(folder)).is_ok() {
            // Expired windows suppress nothing; dropping them keeps the map
            // to the folders woken within the last interval.
            state
                .observed
                .retain(|_, last| now.saturating_duration_since(*last) < OBSERVED_WAKE_INTERVAL);
            state.observed.insert(folder.clone(), now);
        }
    }

    pub(crate) fn close(&self) {
        let mut state = self.lock();
        state.tx = None;
        state.observed.clear();
    }
}

/// The folder a data command ran on, for the evidence rules below. Built only
/// where the operation itself selected `folder` on the session the command
/// used, which is what makes the attribution exact.
#[derive(Clone, Copy)]
pub(crate) struct Observer<'a> {
    pub(crate) wakes: &'a ScopeWakes,
    pub(crate) folder: &'a MailboxName,
}

impl Observer<'_> {
    /// FETCH rows a command over `operand` returned. An operand with a
    /// wildcard is no finite target set, so nothing is outside it.
    pub(crate) fn fetches(&self, rows: &[FetchResponse], operand: &crate::types::SequenceSet) {
        if let Some(operand) = UidSet::from_expression(operand)
            && fetches_outside(rows, &operand)
        {
            self.wakes.observed(self.folder);
        }
    }

    /// Removals a MOVE or an EXPUNGE over `operand` reported.
    pub(crate) fn removals(&self, removals: &ExpungeResult, operand: &crate::types::SequenceSet) {
        if let Some(operand) = UidSet::from_expression(operand)
            && removals_outside(removals, &operand)
        {
            self.wakes.observed(self.folder);
        }
    }
}

/// Whether FETCH rows from a command whose operand was `operand` name a UID
/// outside it. A row without a UID is ambiguous (a target's answer with the
/// UID left out reads the same) and is not evidence.
pub(crate) fn fetches_outside(rows: &[FetchResponse], operand: &UidSet) -> bool {
    rows.iter()
        .any(|row| row.uid.is_some_and(|uid| !operand.contains(uid)))
}

/// Whether removals reported inside a MOVE (or its fallback's UID EXPUNGE),
/// or a destroy's expunge, over `operand` include one the command did not cause: a live VANISHED UID
/// outside the operand, or more sequence EXPUNGE frames than the operand has
/// UIDs. Sequence numbers cannot be matched to UIDs, so an unrelated EXPUNGE
/// hidden inside the count (a target already gone, another message expunged
/// in its place) is accepted as a miss. VANISHED (EARLIER) is a historical
/// report, not a removal this exchange observed.
pub(crate) fn removals_outside(removals: &ExpungeResult, operand: &UidSet) -> bool {
    let mut frames = 0usize;
    for removal in &removals.removals {
        match removal {
            Removal::Seq(_) => frames += 1,
            Removal::Uids {
                earlier: false,
                uids,
            } => {
                if operand.intersect_uid_ranges(uids).1 > 0 {
                    return true;
                }
            }
            Removal::Uids { earlier: true, .. } => {}
        }
    }
    frames > operand.uid_count()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use futures::{FutureExt, StreamExt};

    use super::*;
    use crate::types::UidRange;

    fn folder(name: &str) -> MailboxName {
        MailboxName::new(name).unwrap()
    }

    fn row(uid: Option<u32>) -> FetchResponse {
        FetchResponse {
            uid,
            ..FetchResponse::default()
        }
    }

    #[test]
    fn only_an_explicit_uid_outside_the_operand_is_evidence() {
        let operand = UidSet::from_numbers([3, 4]);
        assert!(!fetches_outside(&[row(Some(3)), row(Some(4))], &operand));
        assert!(!fetches_outside(&[row(None)], &operand));
        assert!(fetches_outside(&[row(Some(3)), row(Some(9))], &operand));
    }

    #[test]
    fn removals_outside_counts_frames_and_reads_live_vanished_only() {
        let operand = UidSet::from_numbers([10, 11]);
        let seq = |n| Removal::Seq(n);
        let result = |removals| ExpungeResult { removals };
        assert!(!removals_outside(&result(vec![seq(4), seq(4)]), &operand));
        assert!(removals_outside(
            &result(vec![seq(4), seq(4), seq(7)]),
            &operand
        ));
        assert!(!removals_outside(
            &result(vec![Removal::Uids {
                earlier: false,
                uids: vec![UidRange::range(10, 11)],
            }]),
            &operand
        ));
        assert!(removals_outside(
            &result(vec![Removal::Uids {
                earlier: false,
                uids: vec![UidRange::range(10, 12)],
            }]),
            &operand
        ));
        assert!(!removals_outside(
            &result(vec![Removal::Uids {
                earlier: true,
                uids: vec![UidRange::single(20)],
            }]),
            &operand
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn observed_wakes_are_spaced_per_folder_and_retention_is_not() {
        let wakes = ScopeWakes::new();
        let inbox = folder("INBOX");
        let archive = folder("Archive");
        // Nobody subscribed: the wake reached no one and opens no window.
        wakes.observed(&inbox);
        let mut rx = wakes.subscribe().unwrap();
        wakes.observed(&inbox);
        assert_eq!(rx.next().await, Some(super::super::folder_scope(&inbox)));
        tokio::time::advance(OBSERVED_WAKE_INTERVAL / 2).await;
        wakes.observed(&inbox);
        wakes.observed(&archive);
        assert_eq!(rx.next().await, Some(super::super::folder_scope(&archive)));
        wakes.wake(&inbox);
        assert_eq!(rx.next().await, Some(super::super::folder_scope(&inbox)));
        assert!(rx.next().now_or_never().is_none());
        // The suppressed observation did not move the window.
        tokio::time::advance(OBSERVED_WAKE_INTERVAL / 2).await;
        wakes.observed(&inbox);
        assert_eq!(rx.next().await, Some(super::super::folder_scope(&inbox)));
        wakes.close();
        assert_eq!(rx.next().await, None);
        assert!(wakes.subscribe().is_none());
    }
}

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
//! Only evidence whose folder is exact is taken. Two routes deliver it: rows
//! inside a command's own response, on a session the operation itself selected
//! on that folder (`Observer`); and every response no command kept, which the
//! driver attributes to its selection in wire order as it reads it, `[CLOSED]`
//! boundary included, and publishes through this type's `EvidenceSink` impl
//! (`connection/evidence.rs`) whoever holds the session. The second route
//! replaced the never-read event queue of pooled and retained sessions, and
//! catches what a failing command (a native MOVE or UID EXPUNGE ending in a
//! tagged NO) surrenders.
//!
//! A wake carries no message state, and no MODSEQ is recorded from it: a
//! misattributed MODSEQ could corrupt a guard. A FETCH row carrying FLAGS for
//! a UID of an attributable selection (validated, sticky, its UIDVALIDITY
//! known) also leaves a pending flag check, which the folder's next Basic pass
//! reports as `Updated` if the UID is in both its baseline and its live set,
//! and otherwise drops: never the cursor invalidation an unlisted UID causes
//! on the SELECT path. Without CONDSTORE that is the only way such a pass sees
//! a flag change another client made; MODSEQ passes discard the checks, and
//! not-sticky folders never get them (their retained pass compares flags).

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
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
    /// UIDs whose flags another client changed, per folder and UIDVALIDITY,
    /// waiting for the folder's next Basic changes pass. Keyed by name and
    /// UIDVALIDITY rather than registry incarnation: IMAP never lets one
    /// `(mailbox, UIDVALIDITY, UID)` name two messages, so a stale key only
    /// names UIDs the pass no longer finds, and a harmless re-list cannot
    /// erase the only hint of a real change.
    flag_checks: HashMap<(MailboxName, u32), BTreeSet<u32>>,
}

/// Bounds on pending flag checks. Past them a change still wakes its folder;
/// only the UID hint is lost, which leaves the documented Basic limitation for
/// that message until re-inventory.
const FLAG_CHECK_UIDS: usize = 4096;
const FLAG_CHECK_FOLDERS: usize = 256;

impl ScopeWakes {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(State {
                tx: Some(broadcast::channel(64).0),
                observed: HashMap::new(),
                flag_checks: HashMap::new(),
            }),
        }
    }

    /// Record a UID whose flags changed. Recorded before the folder's wake is
    /// sent, so the pass the wake brings forward finds it.
    fn flag_check(&self, folder: &MailboxName, uidvalidity: u32, uid: u32) {
        let mut state = self.lock();
        if state.tx.is_none() {
            return;
        }
        let key = (folder.clone(), uidvalidity);
        if !state.flag_checks.contains_key(&key) && state.flag_checks.len() >= FLAG_CHECK_FOLDERS {
            // Full, likely with keys of deleted folders or superseded
            // UIDVALIDITY that no pass will take: give one up rather than
            // refuse every new folder for the account's lifetime.
            let evicted = state.flag_checks.keys().next().cloned();
            if let Some(evicted) = evicted {
                state.flag_checks.remove(&evicted);
            }
        }
        let uids = state.flag_checks.entry(key).or_default();
        if uids.len() < FLAG_CHECK_UIDS {
            uids.insert(uid);
        }
    }

    /// Take the pending flag checks of `folder` under `uidvalidity` for one
    /// changes pass, before its SELECT is sent and under the cursor's
    /// UIDVALIDITY (a pass whose SELECT reports another fails, and the drop
    /// restores them). Checks recorded from then on stay pending, so a check
    /// taken is one the SELECT's snapshot can describe; the taken ones return
    /// unless the pass reports them spent.
    pub(crate) fn take_flag_checks(
        self: &Arc<Self>,
        folder: &MailboxName,
        uidvalidity: u32,
    ) -> FlagChecks {
        // Checks under another UIDVALIDITY of this folder are left alone: a
        // delayed pass of an old epoch must not erase a newer epoch's. Stale
        // keys leave by eviction when the table is full (`flag_check`).
        let uids = self
            .lock()
            .flag_checks
            .remove(&(folder.clone(), uidvalidity))
            .unwrap_or_default();
        FlagChecks {
            wakes: Arc::clone(self),
            folder: folder.clone(),
            uidvalidity,
            uids,
            spent: false,
        }
    }

    fn restore_flag_checks(&self, folder: MailboxName, uidvalidity: u32, uids: BTreeSet<u32>) {
        if uids.is_empty() {
            return;
        }
        let mut state = self.lock();
        if state.tx.is_none() {
            return;
        }
        let key = (folder, uidvalidity);
        if !state.flag_checks.contains_key(&key) && state.flag_checks.len() >= FLAG_CHECK_FOLDERS {
            return;
        }
        let pending = state.flag_checks.entry(key).or_default();
        for uid in uids {
            if pending.len() >= FLAG_CHECK_UIDS {
                break;
            }
            pending.insert(uid);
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
        state.flag_checks.clear();
    }
}

/// Evidence the driver attributed to a selection as it read a response no
/// command kept (`connection/evidence.rs`): it reaches this account whoever
/// held the session, and whether or not the command then succeeded.
impl crate::connection::evidence::EvidenceSink for ScopeWakes {
    fn observed(&self, folder: &MailboxName, flag_check: Option<(u32, u32)>) {
        if let Some((uidvalidity, uid)) = flag_check {
            self.flag_check(folder, uidvalidity, uid);
        }
        ScopeWakes::observed(self, folder);
    }

    fn observed_all(&self, folder: &MailboxName, uidvalidity: Option<u32>, uids: &[u32]) {
        if let Some(uidvalidity) = uidvalidity {
            for uid in uids {
                self.flag_check(folder, uidvalidity, *uid);
            }
        }
        ScopeWakes::observed(self, folder);
    }
}

/// A Basic pass's share of the pending flag checks. Dropped unspent (the pass
/// failed or was cancelled), it returns its UIDs to the pending set.
pub(crate) struct FlagChecks {
    wakes: Arc<ScopeWakes>,
    folder: MailboxName,
    uidvalidity: u32,
    uids: BTreeSet<u32>,
    spent: bool,
}

impl FlagChecks {
    pub(crate) fn uids(&self) -> &BTreeSet<u32> {
        &self.uids
    }

    /// The pass completed: its terminal checkpoint was enqueued. Spending is
    /// best effort past that point, like every scope wake: a consumer that
    /// drops the stream later loses the hint and keeps ordinary polling.
    pub(crate) fn spend(mut self) {
        self.spent = true;
    }

    /// A MODSEQ pass completed: spend only the checks whose UID it reported
    /// as `Updated` or proved removed, and return the rest to the pending
    /// set. A replay's HIGHESTMODSEQ does not prove it covered a change
    /// another session saw (RFC 7162 lets a FETCH MODSEQ run ahead of the
    /// tagged HIGHESTMODSEQ), and the check is the only trace a later Basic
    /// pass (after a NOMODSEQ downgrade) would have of it. The return is the
    /// same bounded union as an unspent drop.
    pub(crate) fn spend_covered(mut self, covered: impl Fn(u32) -> bool) {
        self.uids.retain(|uid| !covered(*uid));
    }
}

impl Drop for FlagChecks {
    fn drop(&mut self) {
        if !self.spent {
            self.wakes.restore_flag_checks(
                self.folder.clone(),
                self.uidvalidity,
                std::mem::take(&mut self.uids),
            );
        }
    }
}

/// The folder a data command ran on, for the evidence rules below. Built only
/// where the operation itself selected `folder` on the session the command
/// used, which is what makes the attribution exact.
#[derive(Clone, Copy)]
pub(crate) struct Observer<'a> {
    pub(crate) wakes: &'a ScopeWakes,
    pub(crate) folder: &'a MailboxName,
    /// The selection's UIDVALIDITY when its UIDs may be attributed (sticky,
    /// validated); `None` makes evidence a wake only.
    pub(crate) uidvalidity: Option<u32>,
}

impl Observer<'_> {
    /// FETCH rows a command over `operand` returned. An operand with a
    /// wildcard is no finite target set, so nothing is outside it. A row
    /// outside the operand that carries FLAGS also leaves its UID for the
    /// folder's next Basic pass to report.
    pub(crate) fn fetches(&self, rows: &[FetchResponse], operand: &crate::types::SequenceSet) {
        let Some(operand) = UidSet::from_expression(operand) else {
            return;
        };
        if !fetches_outside(rows, &operand) {
            return;
        }
        if let Some(uidvalidity) = self.uidvalidity {
            for row in rows {
                if let Some(uid) = row.uid
                    && row.flags.is_some()
                    && !operand.contains(uid)
                {
                    self.wakes.flag_check(self.folder, uidvalidity, uid);
                }
            }
        }
        self.wakes.observed(self.folder);
    }

    /// One row the caller already knows is outside its request: wakes the
    /// folder, and leaves a flag check when the row carries FLAGS.
    pub(crate) fn row(&self, row: &FetchResponse) {
        if let (Some(uidvalidity), Some(uid), Some(_)) = (self.uidvalidity, row.uid, &row.flags) {
            self.wakes.flag_check(self.folder, uidvalidity, uid);
        }
        self.wakes.observed(self.folder);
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

    /// A row outside the request leaves a flag check only when it carries
    /// FLAGS on an attributable selection; every such row wakes.
    #[test]
    fn an_outside_row_with_flags_leaves_a_flag_check() {
        let wakes = Arc::new(ScopeWakes::new());
        let inbox = folder("INBOX");
        let flagged = FetchResponse {
            uid: Some(9),
            flags: Some(Vec::new()),
            ..FetchResponse::default()
        };
        let observer = |uidvalidity| Observer {
            wakes: &wakes,
            folder: &inbox,
            uidvalidity,
        };
        observer(Some(5)).row(&row(Some(4)));
        observer(None).row(&flagged);
        observer(Some(5)).row(&flagged);
        let checks = wakes.take_flag_checks(&inbox, 5);
        assert_eq!(checks.uids().iter().copied().collect::<Vec<_>>(), vec![9]);
        // Unspent, they return for the next pass.
        drop(checks);
        assert_eq!(wakes.take_flag_checks(&inbox, 5).uids().len(), 1);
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

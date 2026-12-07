//! Retained selections for folders whose UIDs are not sticky.
//!
//! A mailbox that reports UIDNOTSTICKY (RFC 4315 Section 3) may renumber on
//! every selection, even under an equal UIDVALIDITY, so an id minted by one
//! selection names nothing in the next. UIDs are stable within one selection
//! of one session (RFC 3501 / RFC 9051 Section 2.3.1.1), so the account keeps
//! such a folder selected on a session of its own and serves every lane of
//! that folder from it: inventory, changes, hydration, raw reads, mutation,
//! search and thread expansion. The selection is identified by a
//! client-minted [`HeldGeneration`] carried in every id (`imap3`), snapshot
//! thread handle (`imapthread3`) and cursor (`FolderCursor::Held`) it
//! publishes, so a handle is redeemed only by the selection that minted it.
//!
//! Shapes rejected, so a later reader can disagree with a reason. Pinning every
//! operation to one pooled session fails because RFC 4315 Section 3 and RFC
//! 9051 Section 7.1 bind the UIDVALIDITY change to each selection, so a
//! reselect on the pinned session still invalidates handles (UW IMAP's Tenex
//! driver does exactly that). Bridging a stale id to a new one by Message-ID is
//! unsound: if A (Message-ID M) vanishes and B carrying M arrives, the single
//! match is B and a queued delete of A would delete B; Message-IDs can be
//! missing or shared, SEARCH HEADER is substring matching, and an uncertain
//! COPY cannot say whether replay is safe. Repeating a fresh authoritative
//! inventory per poll, or rolling the generation inside changes, leaves the
//! folder listed but unreadable and destroys the context a retained selection
//! keeps.
//!
//! Ownership. A retained session is detached from the pool's parked list: no
//! checkout can SELECT on it, and only this owner changes its selection, by
//! UNSELECT at expiry. Lanes borrow it with a [`HeldLease`] (a read guard on
//! the entry's gate plus a pin that keeps it from idle release). The session's
//! driver runs commands in submission order, so a command submitted under a
//! lease runs before the owner's UNSELECT, even if its caller is cancelled
//! after submitting; a command not yet submitted when the lease is checked
//! dead is never sent. Expiry removes the entry first, then takes the gate's
//! write guard, so no new lease can start and every running one finishes on
//! the selection it was granted.
//!
//! Expiry is the end of a generation, never reversed: disconnect or an
//! abandoned command, the session leaving the selection, the folder's
//! registry entry being replaced (LIST/NOTIFY reconciliation, deletion and
//! recreation), a DELETE or RENAME of the folder or an ancestor (a hierarchy
//! barrier), account close, and idle release. Ids of an expired generation
//! fail with the stale-generation error (`CursorInvalid`, `RestartScope`):
//! an enterprise Outlook user opening a message whose folder was renumbered
//! sees it as no longer available while the folder refreshes, never a
//! different message.
//!
//! Capacity. Each retained folder holds one physical session, drawn from the
//! account's session cap. Slots are `pool_cap` minus the push carve-out minus
//! one, so ordinary work always keeps a session; zero slots disables
//! retention. A not-sticky folder that finds no slot it may take is served
//! the way it was before retention existed (a fresh selection per operation
//! minting under a one-shot generation, so its rows are listed at once but
//! open as no longer available), and joins the waiter queue.
//!
//! Rotation. When more folders renumber than there are slots, slots take
//! turns, so every such folder becomes readable in bounded time rather than
//! the first ones holding their slots for as long as they stay in sync. An
//! enterprise Outlook user expects every folder to list its mail at once and
//! each to become openable soon, not some folders never. Waiters are served
//! in the order they first asked: every vacancy is granted to the oldest
//! waiter without a grant, and a grant is claimed by that folder's next
//! establishment, however late, so no other folder can take the opportunity
//! first. One exception: a folder the user is viewing (`set_viewed`, bound
//! to its registry incarnation) takes the grant ahead of older waiters
//! without one, except that no waiter is jumped twice while it keeps its
//! place, so view changes delay any folder by at most one turn. Grants
//! already made, residency, minting pins and pool readiness are untouched.
//! While a waiter has no grant and the slots are full, the owner
//! expires a live entry that has had its turn: `MIN_RESIDENCY` after the
//! first completed inventory walk on its generation, or `MAX_HOLD` after
//! establishment when no walk ever completed. An entry with a minting lane
//! running on it (an inventory walk, a search) is never chosen, so a walk is
//! not cut off while it publishes ids. Without the residency floor two
//! folders would invalidate each other's handles on every poll. The guarantee
//! is conditional on the holder's minting lanes ending (the consumer drains
//! them) and on the pool admitting a retained session (see `establish`); a
//! claimable grant raises a scope wake hint after the preceding session
//! is back. The waiter claims it at its next establishment. A waiter that
//! stops asking for `WAITER_TTL` leaves the queue; one whose claim's SELECT
//! fails goes to its back; one found sticky leaves it. Idle release frees a
//! slot whose entry has had no lease for `IDLE_RELEASE`, so a folder that
//! left sync does not keep its session forever.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::connection::ImapConnection;
use crate::error::Error;
use crate::types::{MailboxName, SelectedMailbox, UidValidity};

use super::envelope::HeldGeneration;
use super::folder_registry::FolderEntry;
use super::pool::{Pool, PooledConn};

/// How long an entry with no lease keeps its slot. Twice the engine's
/// default longest poll interval, so a quiet folder still being synced is
/// not released between its polls; a release costs that folder one re-walk
/// at its next poll.
pub(crate) const IDLE_RELEASE: Duration = Duration::from_secs(60 * 60);

/// The readable turn rotation guarantees an entry: it is not expired for
/// another folder until this long after the first inventory walk on its
/// generation completed.
pub(crate) const MIN_RESIDENCY: Duration = Duration::from_secs(10 * 60);

/// How long an entry on which no inventory walk ever completed (it was
/// established by a search, or its walks were cancelled) may hold its slot
/// while others wait.
pub(crate) const MAX_HOLD: Duration = Duration::from_secs(30 * 60);

/// How long a waiter stays queued without asking again. Twice the engine's
/// default longest poll interval: a folder still in sync asks at least once
/// per poll, and a departed one blocks the queue no longer than this.
pub(crate) const WAITER_TTL: Duration = Duration::from_secs(60 * 60);

/// The owner's clock: the monotonic clock, which tests may move forward.
#[derive(Default)]
struct Clock {
    #[cfg(test)]
    skew: Mutex<Duration>,
}

impl Clock {
    fn now(&self) -> Instant {
        #[cfg(test)]
        {
            Instant::now()
                + *self
                    .skew
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
        }
        #[cfg(not(test))]
        {
            Instant::now()
        }
    }

    #[cfg(test)]
    fn advance(&self, by: Duration) {
        *self
            .skew
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) += by;
    }
}

/// One folder waiting for a slot.
struct Waiter {
    folder: MailboxName,
    /// The registry incarnation it asked for; a replaced one leaves the queue.
    registry: Option<Arc<FolderEntry>>,
    last_asked: Instant,
    /// A slot is reserved for this waiter: no other folder may take it.
    granted: bool,
    /// A minting lane already missed this turn and took the fallback.
    awaiting_wake: bool,
    /// A viewed folder was granted ahead of this place once; no later one
    /// may jump it again while it keeps the place.
    bypassed: bool,
}

/// An entry removed but whose session is not back yet.
struct Teardown {
    folder: MailboxName,
    held: Arc<Held>,
    /// Set once the release holds the gate: no lane is left on the session
    /// and its UNSELECT (or retirement) is under way.
    unselecting: bool,
    done: Arc<tokio::sync::Notify>,
}

/// The account's retained selections.
pub(crate) struct RetainedSelections {
    slots: usize,
    pool: Arc<Pool>,
    /// The account's folder registry: an entry whose incarnation it no
    /// longer lists is expired by the next sweep.
    folders: Arc<super::FolderRegistry>,
    timeout: Duration,
    state: Mutex<State>,
    /// Entries removed but whose session is not back yet (a release waits
    /// out its leases). They still hold a session, so they still count
    /// against `slots`: otherwise a new establishment could take the session
    /// ordinary work needs while the old one is still held, and a lane
    /// waiting for an ordinary checkout could wait on a walk that waits on it.
    /// Kept by folder name, so a hierarchy barrier can wait for a teardown
    /// still selected on a mailbox it is about to rename or delete. Locked
    /// after `state` when both are held.
    retiring: Mutex<HashMap<u64, Teardown>>,
    next_teardown: std::sync::atomic::AtomicU64,
    /// Every residency, hold, idle and waiter stamp and deadline is read from
    /// this clock, shared with the entries.
    clock: Arc<Clock>,
    /// Whether the background sweeper runs; changed only under the state
    /// lock, so a publication never misses a sweeper that is just stopping.
    sweeper: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
struct State {
    entries: HashMap<MailboxName, Arc<Held>>,
    /// Establishments between slot reservation and publication (or failure),
    /// with the barrier epoch each began under and the signal its end raises.
    /// Counted against `slots`, so two establishments cannot both take the
    /// last slot, and one per folder name, so a folder is never selected
    /// twice: a second minting lane waits for the first to finish and leases
    /// what it published, rather than minting ids on an ordinary selection
    /// moments before the retained one appears.
    establishing: HashMap<MailboxName, (u64, Arc<tokio::sync::Notify>)>,
    /// Bumped by every hierarchy barrier. An establishment that sees it move
    /// while its SELECT was in flight publishes nothing: the barrier may
    /// have deleted or renamed the mailbox under it.
    barrier_epoch: u64,
    /// Folder names under a hierarchy barrier, with their delimiter so the
    /// barrier covers the subtree.
    barriers: Vec<(u64, MailboxName, Option<char>)>,
    /// Folders waiting for a slot, oldest first, except that a viewed folder
    /// granted ahead of older waiters is moved in front of them: granted
    /// waiters always precede ungranted ones, in the order of their grants,
    /// which is the order `admits` and `wake_claimable` serve claims in.
    waiters: Vec<Waiter>,
    /// The folder incarnations the user is viewing (`set_viewed`).
    viewed: Vec<Arc<FolderEntry>>,
    /// The account's scope-wake channel, shared with data-command evidence
    /// (`wakes.rs`); `None` with no slots to wake for, and after close.
    wakes: Option<Arc<super::wakes::ScopeWakes>>,
    closed: bool,
}

/// One retained selection.
pub(crate) struct Held {
    folder: MailboxName,
    /// The registry incarnation the selection was made for. A lease for a
    /// walk on another incarnation (the folder was deleted and recreated, or
    /// LIST replaced the entry) is refused.
    registry: Option<Arc<FolderEntry>>,
    generation: HeldGeneration,
    uidvalidity: UidValidity,
    /// What the establishing SELECT reported. Counts in it age; lanes read
    /// only the fields that describe the selection itself (read-only mode,
    /// permanent flags, MODSEQ support).
    mailbox: SelectedMailbox,
    conn: Arc<ImapConnection>,
    // The driver owns this permit through teardown. Successful UNSELECT
    // releases it explicitly when the session becomes ordinary again.
    capacity: std::sync::Weak<Mutex<Option<tokio::sync::OwnedSemaphorePermit>>>,
    /// `true` while the selection is live. Leases hold a read guard; expiry
    /// takes the write guard and clears it.
    gate: Arc<tokio::sync::RwLock<bool>>,
    /// Leases plus establishment pins, and when the count last fell to zero.
    pins: Mutex<Pins>,
    /// Leases granted and not yet dropped: lanes that hold, or are about to
    /// hold, the gate's read guard on a published grant. Counted under the
    /// state lock at the grant.
    leases: std::sync::atomic::AtomicUsize,
    /// When the selection was published.
    established: Instant,
    clock: Arc<Clock>,
    /// When the first inventory walk on this generation completed: the
    /// start of its readable turn.
    walked: Mutex<Option<Instant>>,
    /// One mutation at a time on this selection. Leases share the session,
    /// and a destroy's `UID SEARCH DELETED` and plain EXPUNGE (no UIDPLUS)
    /// are two commands: another lane's `\Deleted` between them would be
    /// expunged with them. Ordinary pooled sessions keep that window against
    /// each other and against other clients; one shared session need not.
    mutations: Arc<tokio::sync::Mutex<()>>,
}

impl Held {
    pub(crate) fn generation(&self) -> HeldGeneration {
        self.generation
    }

    pub(crate) fn uidvalidity(&self) -> UidValidity {
        self.uidvalidity
    }

    /// Whether the session is still usable for this selection: alive, no
    /// command abandoned on it, and still Selected on this folder.
    fn usable(&self) -> bool {
        self.conn.is_reusable()
            && matches!(
                self.conn.session_state(),
                crate::connection::SessionState::Selected
            )
            && self.conn.selected_mailbox().as_ref() == Some(&self.folder)
    }

    fn pins(&self) -> std::sync::MutexGuard<'_, Pins> {
        self.pins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn pin(&self, minting: bool) {
        let mut pins = self.pins();
        pins.count += 1;
        pins.minting += usize::from(minting);
    }

    fn unpin(&self, minting: bool) {
        let mut pins = self.pins();
        pins.count = pins.count.saturating_sub(1);
        pins.minting = pins.minting.saturating_sub(usize::from(minting));
        if pins.count == 0 {
            pins.idle_since = self.clock.now();
        }
    }

    fn idle_since(&self) -> Option<Instant> {
        let pins = self.pins();
        (pins.count == 0).then_some(pins.idle_since)
    }

    /// Whether rotation may expire this entry for a waiting folder at `now`:
    /// no minting lane on it, and its turn served.
    fn turn_served(&self, now: Instant) -> bool {
        if self.pins().minting > 0 {
            return false;
        }
        let walked = *self
            .walked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match walked {
            Some(walked) => now.saturating_duration_since(walked) >= MIN_RESIDENCY,
            None => now.saturating_duration_since(self.established) >= MAX_HOLD,
        }
    }
}

/// An entry's pins: every lease or lease being acquired, how many of them
/// mint ids, and when the count last fell to zero.
struct Pins {
    count: usize,
    minting: usize,
    idle_since: Instant,
}

/// A borrow of one retained selection. While it lives the selection is not
/// released under its holder: the release waits for every lease to drop.
/// Acquiring one never waits (see `RetainedSelections::lease`), so a holder
/// that stalls (a walk blocked on its consumer) delays only the release of
/// its own expired generation, never another lane's lease.
pub(crate) struct HeldLease {
    guard: tokio::sync::OwnedRwLockReadGuard<bool>,
    held: Pinned,
    owner: Arc<RetainedSelections>,
}

impl Drop for HeldLease {
    /// A holder that left a command abandoned on the session (its caller was
    /// cancelled mid-exchange), or lost the session, ends the generation
    /// here: otherwise the entry would keep the stalled session and its
    /// permit until some later establishment happened to sweep it.
    fn drop(&mut self) {
        // Uncounted just before the guard itself drops (fields drop after
        // this body), so a barrier that waits on an uncounted teardown waits
        // at most for that.
        self.held
            .leases
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        if !self.held.usable() {
            self.owner.expire(&self.held);
        }
    }
}

/// One pin on an entry, released on drop: a lease or a lease being
/// acquired, so a cancelled acquisition cannot leave the entry pinned
/// against idle release forever.
/// A minting pin (a lane that may hand out ids from this selection) keeps
/// rotation from expiring the entry under it.
struct Pinned(Arc<Held>, bool);

impl Pinned {
    fn new(held: Arc<Held>, minting: bool) -> Self {
        held.pin(minting);
        Self(held, minting)
    }
}

impl Drop for Pinned {
    fn drop(&mut self) {
        self.0.unpin(self.1);
    }
}

impl std::ops::Deref for Pinned {
    type Target = Arc<Held>;
    fn deref(&self) -> &Arc<Held> {
        &self.0
    }
}

impl HeldLease {
    pub(crate) fn connection(&self) -> Arc<ImapConnection> {
        Arc::clone(&self.held.conn)
    }

    pub(crate) fn generation(&self) -> HeldGeneration {
        self.held.generation
    }

    pub(crate) fn uidvalidity(&self) -> UidValidity {
        self.held.uidvalidity
    }

    /// Wait for this selection's mutation turn; hold the guard across every
    /// command of one mutation.
    pub(crate) async fn mutation_turn(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.held.mutations).lock_owned().await
    }

    /// The establishing SELECT's answer with its aging counts withdrawn, in
    /// the shape the lanes read from a fresh selection: no UIDNEXT (a lane
    /// that needs a ceiling searches for it), no replayed changes, and the
    /// UIDNOTSTICKY flag the folder reported.
    pub(crate) fn selection(&self) -> crate::types::SyncSelectResult {
        let mut mailbox = self.held.mailbox.clone();
        mailbox.uid_next = None;
        mailbox.vanished = Vec::new();
        mailbox.changed_messages = Vec::new();
        crate::types::SyncSelectResult {
            mailbox,
            qresync: crate::types::QresyncOutcome::NotRequested,
            condstore_used: false,
        }
    }
}

/// What an establishment attempt produced.
pub(crate) enum Established {
    /// A retained selection, leased to the caller.
    Held(HeldLease),
    /// The SELECT succeeded but nothing is retained (the folder no longer
    /// reports UIDNOTSTICKY, or no other session would be left for ordinary
    /// work); the caller continues on this ordinary read-write selection.
    Ordinary(PooledConn, Box<crate::types::SyncSelectResult>),
    /// No slot, a barrier, or a concurrent establishment of the same folder:
    /// the caller takes the unretained path.
    Unavailable,
}

/// A hierarchy barrier: while it lives no folder under `name` can be
/// retained, and every entry under it was expired before it was granted.
pub(crate) struct HierarchyBarrier {
    owner: Arc<RetainedSelections>,
    id: u64,
}

impl Drop for HierarchyBarrier {
    fn drop(&mut self) {
        let mut state = self.owner.lock();
        state.barriers.retain(|(id, _, _)| *id != self.id);
    }
}

/// Whether `folder` is `root` or below it. Compared on wire identity, as the
/// server names mailboxes: two names that display alike (a modified UTF-7
/// `&AGE-` and a plain `a`) are distinct roots. A non-ASCII delimiter, which
/// wire octets cannot carry as one byte, falls back to the display names.
fn covers(root: &MailboxName, delimiter: Option<char>, folder: &MailboxName) -> bool {
    if root == folder {
        return true;
    }
    let Some(delimiter) = delimiter else {
        return false;
    };
    if !delimiter.is_ascii() {
        return folder
            .as_str()
            .strip_prefix(root.as_str())
            .is_some_and(|rest| rest.starts_with(delimiter));
    }
    let (root_raw, root_bytes) = root.identity();
    let (raw, bytes) = folder.identity();
    root_raw == raw
        && bytes.len() > root_bytes.len()
        && bytes.starts_with(root_bytes)
        && u32::from(bytes[root_bytes.len()]) == u32::from(delimiter)
}

fn same_incarnation(a: Option<&Arc<FolderEntry>>, b: Option<&Arc<FolderEntry>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

impl RetainedSelections {
    pub(crate) fn new(
        slots: usize,
        pool: Arc<Pool>,
        folders: Arc<super::FolderRegistry>,
        timeout: Duration,
        wakes: Arc<super::wakes::ScopeWakes>,
    ) -> Arc<Self> {
        Arc::new(Self {
            slots,
            pool,
            folders,
            timeout,
            state: Mutex::new(State {
                wakes: (slots > 0).then_some(wakes),
                ..State::default()
            }),
            retiring: Mutex::default(),
            next_teardown: std::sync::atomic::AtomicU64::new(0),
            clock: Arc::default(),
            sweeper: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn now(&self) -> Instant {
        self.clock.now()
    }

    #[cfg(test)]
    pub(crate) fn advance(&self, by: Duration) {
        self.clock.advance(by);
    }

    /// Teardowns not yet finished.
    #[cfg(test)]
    pub(crate) fn releasing(&self) -> usize {
        self.teardowns().len()
    }

    fn teardowns(&self) -> std::sync::MutexGuard<'_, HashMap<u64, Teardown>> {
        self.retiring
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Start the background sweeper if it is not running. Called under the
    /// state lock with an entry published: an account that stops touching
    /// its retained folders, and does only ordinary work, still gets their
    /// sessions back after `IDLE_RELEASE`. The sweeper holds the owner
    /// weakly and stops once nothing is retained or the account closed.
    fn ensure_sweeper(self: &Arc<Self>) {
        use std::sync::atomic::Ordering;
        if self.sweeper.swap(true, Ordering::AcqRel) {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.sweeper.store(false, Ordering::Release);
            return;
        };
        let owner = Arc::downgrade(self);
        handle.spawn(async move {
            loop {
                // Often enough that a turn served is rotated soon after,
                // even when no lane touches the owner.
                tokio::time::sleep(MIN_RESIDENCY / 2).await;
                let Some(owner) = owner.upgrade() else {
                    return;
                };
                let mut state = owner.lock();
                owner.sweep_idle(&mut state);
                if state.closed || state.entries.is_empty() {
                    owner.sweeper.store(false, Ordering::Release);
                    return;
                }
            }
        });
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Sessions held by retained selections, live, being established, or
    /// still releasing.
    fn occupied(&self, state: &State) -> usize {
        state.entries.len() + state.establishing.len() + self.teardowns().len()
    }

    #[cfg(test)]
    pub(crate) fn slots(&self) -> usize {
        self.slots
    }

    /// Record that `folder` wants a slot: it joins the back of the queue, or
    /// renews its place.
    fn want(&self, state: &mut State, folder: &MailboxName, registry: Option<&Arc<FolderEntry>>) {
        // A walk on an incarnation the registry has replaced records no
        // demand, and never touches the current incarnation's place.
        if !same_incarnation(self.folders.get(folder).as_ref(), registry) {
            return;
        }
        let now = self.now();
        let at = state.waiters.iter().position(|w| &w.folder == folder);
        if let Some(at) = at {
            let waiter = &mut state.waiters[at];
            if same_incarnation(waiter.registry.as_ref(), registry)
                && now.saturating_duration_since(waiter.last_asked) < WAITER_TTL
            {
                waiter.last_asked = now;
                return;
            }
            // Another incarnation's place, or one that lapsed: not inherited.
            state.waiters.remove(at);
        }
        state.waiters.push(Waiter {
            folder: folder.clone(),
            registry: registry.cloned(),
            last_asked: now,
            granted: false,
            awaiting_wake: false,
            bypassed: false,
        });
    }

    /// Replace the folders the user is viewing. Records only: the next grant
    /// decision (any lookup, an establishment, the sweeper) reads it, and
    /// grants already made stand.
    pub(crate) fn set_viewed(&self, viewed: Vec<Arc<FolderEntry>>) {
        self.lock().viewed = viewed;
    }

    /// Take `folder` out of the queue; its grant, if any, passes on at the
    /// next rotation.
    fn unwant(state: &mut State, folder: &MailboxName) {
        state.waiters.retain(|waiter| &waiter.folder != folder);
    }

    /// Send `folder` to the back of the queue without a grant: its claim
    /// failed, and a folder that cannot be served must not hold the queue.
    /// The reservation ends under the same lock, so no sweep sees the folder
    /// both at the back of the queue and still establishing (it would be
    /// granted again with its grant uncounted).
    fn requeue(&self, mut reservation: Reservation) {
        let mut state = self.lock();
        Self::requeue_locked(&mut state, &mut reservation);
        drop(state);
        reservation.signal.notify_waiters();
    }

    fn requeue_locked(state: &mut State, reservation: &mut Reservation) {
        let folder = &reservation.key;
        if let Some(at) = state.waiters.iter().position(|w| &w.folder == folder) {
            let mut waiter = state.waiters.remove(at);
            waiter.granted = false;
            waiter.awaiting_wake = false;
            // A new place: the protection of the old one does not move with it.
            waiter.bypassed = false;
            state.waiters.push(waiter);
        }
        reservation.end(state);
    }

    /// Whether `folder` may take a slot now: its grant is backed by a free
    /// slot (grants are served oldest first), or, holding none, a slot is
    /// free beyond every grant.
    fn admits(&self, state: &State, folder: &MailboxName) -> bool {
        let occupied = self.occupied(state);
        let mut ahead = 0;
        for waiter in state
            .waiters
            .iter()
            .filter(|waiter| waiter.granted && !state.establishing.contains_key(&waiter.folder))
        {
            if &waiter.folder == folder {
                return occupied + ahead < self.slots;
            }
            ahead += 1;
        }
        occupied + ahead < self.slots
    }

    /// Whether an establishment for `folder` could get a slot now. A hint
    /// for a lane deciding whether to give up the selection it holds; the
    /// establishment itself decides under the lock. A folder that cannot is
    /// queued for a turn.
    pub(crate) fn may_establish(
        self: &Arc<Self>,
        folder: &MailboxName,
        registry: Option<&Arc<FolderEntry>>,
    ) -> bool {
        let mut state = self.lock();
        if state.closed || self.slots == 0 {
            return false;
        }
        if state.establishing.contains_key(folder) || state.entries.contains_key(folder) {
            return true;
        }
        self.want(&mut state, folder, registry);
        self.sweep_idle(&mut state);
        let admitted = self.admits(&state, folder);
        if !admitted {
            Self::await_wake(&mut state, folder, registry);
        }
        admitted
    }

    fn await_wake(state: &mut State, folder: &MailboxName, registry: Option<&Arc<FolderEntry>>) {
        if let Some(waiter) = state.waiters.iter_mut().find(|waiter| {
            &waiter.folder == folder && same_incarnation(waiter.registry.as_ref(), registry)
        }) {
            waiter.awaiting_wake = true;
        }
    }

    /// Keep the last listing visible while a folder that has already had a
    /// readable turn waits. First visits still owe a listing, and a live
    /// selection can drive changes or establish its current generation.
    pub(super) fn defer_capacity(self: &Arc<Self>, entry: &Arc<FolderEntry>) -> bool {
        let folder = &entry.name;
        let registry = Some(entry);
        let mut state = self.lock();
        if state.closed || self.slots == 0 || !entry.completed_retained_walk() {
            return false;
        }
        self.sweep_idle(&mut state);
        if !same_incarnation(self.folders.get(folder).as_ref(), registry)
            || !entry.selectable()
            || entry.uid_stickiness() != super::folder_registry::UidStickiness::NotSticky
            || state.entries.contains_key(folder)
            || state.establishing.contains_key(folder)
            || state
                .barriers
                .iter()
                .any(|(_, root, delimiter)| covers(root, *delimiter, folder))
        {
            return false;
        }
        self.want(&mut state, folder, registry);
        self.sweep_idle(&mut state);
        if self.admits(&state, folder) && self.pool.long_lived_slots().available_permits() != 0 {
            return false;
        }
        // Shared capacity may be released by a different account instance;
        // the next scheduled poll also checks it.
        Self::await_wake(&mut state, folder, registry);
        true
    }

    /// The live generation retained for this folder incarnation, if any.
    pub(crate) fn current(
        self: &Arc<Self>,
        folder: &MailboxName,
        registry: Option<&Arc<FolderEntry>>,
    ) -> Option<HeldGeneration> {
        let mut state = self.lock();
        self.sweep_idle(&mut state);
        state
            .entries
            .get(folder)
            .filter(|held| same_incarnation(held.registry.as_ref(), registry) && held.usable())
            .map(|held| held.generation)
    }

    /// Lease the retained selection of `folder` whose generation is
    /// `generation` (any live generation when `None`). `None` means the
    /// generation has expired or never existed here: its handles are stale.
    ///
    /// Never waits. The gate gets a writer (a release, a hierarchy
    /// barrier) only after the entry was removed from the map, so an entry
    /// still published under the state lock has a gate any reader takes at
    /// once, and a reader that would have to queue behind a writer is
    /// asking for a generation that is already over. Waiting there was a
    /// deadlock: a retained walk blocked on its consumer holds its lease, a
    /// hierarchy edit queues the release behind it, and the consumer's
    /// hydration of an id the walk just emitted would queue its read behind
    /// that writer (tokio's lock is write-preferring) while the walk waits
    /// for the consumer. Refusing at once gives the hydration the
    /// stale-generation answer the expiry already decided. It also means a
    /// task holding one lease can ask for another on the same entry.
    // Kept async so callers need not change shape if admission ever has to
    // wait for something other than the gate.
    #[allow(clippy::unused_async)]
    pub(crate) async fn lease(
        self: &Arc<Self>,
        folder: &MailboxName,
        registry: Option<&Arc<FolderEntry>>,
        generation: Option<HeldGeneration>,
    ) -> Option<HeldLease> {
        let mut state = self.lock();
        // Every lookup sweeps, so an entry whose folder the registry
        // dropped, or which sat idle past `IDLE_RELEASE`, frees its
        // session even on an account that only works on other folders.
        self.sweep_idle(&mut state);
        let held = Arc::clone(state.entries.get(folder)?);
        if generation.is_some_and(|wanted| wanted != held.generation)
            || !same_incarnation(held.registry.as_ref(), registry)
            || !same_incarnation(self.folders.get(folder).as_ref(), held.registry.as_ref())
        {
            return None;
        }
        if !held.usable() {
            drop(state);
            self.expire(&held);
            return None;
        }
        // Published, so no writer exists (see above); a failure here would
        // mean the invariant broke, and the safe answer is still "stale".
        let guard = Arc::clone(&held.gate).try_read_owned().ok()?;
        if !*guard {
            return None;
        }
        // Pinned and counted under the map lock, so the idle sweep never
        // releases an entry under a lease, rotation never expires one a
        // minting lane (any lease not naming the generation it redeems) is
        // minting from, and a barrier that finds the entry's teardown
        // without a counted lease knows no lane holds the gate.
        let pinned = Pinned::new(held, generation.is_none());
        pinned
            .leases
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        drop(state);
        Some(HeldLease {
            guard,
            held: pinned,
            owner: Arc::clone(self),
        })
    }

    /// Commit a retained walk's terminal output: under the lock that
    /// withdraws entries, check `generation` is still the published,
    /// usable selection of the current incarnation of `folder`, and if so
    /// run `commit` (which must not block: it enqueues the reserved terminal
    /// events and records the cursor) and start the generation's readable
    /// turn. `false` when the generation is over: nothing was published.
    ///
    /// A consumer takes the walk's `Done` as proof of coverage under that
    /// generation, so a walk whose generation was withdrawn while it waited
    /// on its consumer must not certify it afterwards; an expiry after this
    /// commit is the ordinary end of a live baseline.
    pub(crate) fn commit_walk(
        &self,
        folder: &MailboxName,
        generation: HeldGeneration,
        commit: impl FnOnce(),
    ) -> bool {
        let state = self.lock();
        let Some(held) = state
            .entries
            .get(folder)
            .filter(|held| held.generation == generation)
        else {
            return false;
        };
        if !held.usable()
            || !same_incarnation(self.folders.get(folder).as_ref(), held.registry.as_ref())
        {
            return false;
        }
        commit();
        held.walked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get_or_insert_with(|| self.now());
        true
    }

    /// Retain `walk`'s folder: reserve a slot, SELECT it read-write on a
    /// pool session, and publish the selection under a fresh generation.
    /// Read-write so mutation never needs a reselection, which would itself
    /// renumber the folder; a server that answers READ-ONLY keeps the
    /// selection read-only and its writes fail as they would anywhere.
    pub(crate) async fn establish(
        self: &Arc<Self>,
        account: &super::ImapAccount,
        walk: &super::FolderWalk,
    ) -> Result<Established, Error> {
        let key = walk.name.clone();
        let current_incarnation = || {
            same_incarnation(
                account.folders.get(&walk.name).as_ref(),
                walk.entry.as_ref(),
            )
        };
        // An establishment of this folder already under way is waited for,
        // whenever it is found, and the caller then leases what it published
        // (or takes its own path when it published nothing).
        if self.wait_for_establishment(&key).await {
            return Ok(Established::Unavailable);
        }
        let reserved = 'reserve: {
            let mut state = self.lock();
            if state.closed || self.slots == 0 {
                return Ok(Established::Unavailable);
            }
            if state.establishing.contains_key(&key) {
                // Reserved between the wait above and this lock.
                break 'reserve None;
            }
            if let Some(held) = state.entries.get(&key).cloned() {
                if same_incarnation(held.registry.as_ref(), walk.entry.as_ref()) && held.usable() {
                    // Another lane established it meanwhile; the caller
                    // leases it instead.
                    return Ok(Established::Unavailable);
                }
                if held.usable() && !current_incarnation() {
                    // This walk began on an incarnation the registry has
                    // since replaced; the live entry may serve the current
                    // one, and only a walk on the current one may replace it.
                    return Ok(Established::Unavailable);
                }
                if let Some(taken) = self.take(&mut state, &key) {
                    self.retire(taken);
                }
            }
            // Queued (or its place renewed) before the sweep, so a vacancy
            // or a turn served is granted in queue order, this folder
            // included; a covered or replaced incarnation is pruned again.
            self.want(&mut state, &key, walk.entry.as_ref());
            self.sweep_idle(&mut state);
            if !self.admits(&state, &key)
                || state
                    .barriers
                    .iter()
                    .any(|(_, root, delimiter)| covers(root, *delimiter, &walk.name))
            {
                Self::await_wake(&mut state, &key, walk.entry.as_ref());
                return Ok(Established::Unavailable);
            }
            let epoch = state.barrier_epoch;
            let signal = Arc::new(tokio::sync::Notify::new());
            state
                .establishing
                .insert(key.clone(), (epoch, Arc::clone(&signal)));
            Some((epoch, signal))
        };
        let Some((epoch, signal)) = reserved else {
            self.wait_for_establishment(&key).await;
            return Ok(Established::Unavailable);
        };
        let mut reservation = Reservation {
            owner: Arc::clone(self),
            key: key.clone(),
            signal,
            armed: true,
        };
        let Ok(capacity) = Arc::clone(self.pool.long_lived_slots()).try_acquire_owned() else {
            // The grant remains claimable when the shared reservation returns.
            return Ok(Established::Unavailable);
        };
        let mut conn = account.checkout_for_folder(&walk.name).await?;
        let selected = match account
            .select_walk(&mut conn, walk, super::SelectPurpose::Mutate)
            .await
        {
            Ok(selected) => selected,
            // A folder the account may read but not write refuses SELECT
            // where EXAMINE succeeds: it is retained read-only, so its mail
            // stays readable across operations; its writes fail as they
            // would on any read-only selection. When EXAMINE fails too the
            // caller takes its ordinary path and reports that path's outcome.
            Err(_) if conn.connection().is_reusable() => match account
                .select_walk(&mut conn, walk, super::SelectPurpose::Read)
                .await
            {
                // Recorded read-only whatever the response code said, so
                // mutation refuses before its first command (a move's COPY
                // must not land when its source STORE cannot).
                Ok(mut selected) => {
                    selected.mailbox.read_only = true;
                    selected
                }
                Err(_) => {
                    drop(conn);
                    self.requeue(reservation);
                    return Ok(Established::Unavailable);
                }
            },
            Err(_) => {
                drop(conn);
                self.requeue(reservation);
                return Ok(Established::Unavailable);
            }
        };
        if !selected.mailbox.uid_not_sticky {
            // Sticky again: it no longer wants a slot.
            Self::unwant(&mut self.lock(), &key);
        }
        // A sticky folder can use this ordinary selection. A hierarchy
        // barrier that began meanwhile must take it off the edited folder.
        if !selected.mailbox.uid_not_sticky {
            if self.lock().barrier_epoch != epoch {
                // Closed before the reservation ends, so the barrier waiting
                // on it never resumes while this session is still ours.
                conn.discard();
                drop(reservation);
                return Ok(Established::Unavailable);
            }
            return Ok(Established::Ordinary(conn, Box::new(selected)));
        }
        let uidvalidity = super::selected_uidvalidity(&selected.mailbox)?;
        let mut state = self.lock();
        // Checked under the lock that publishes, so the registry cannot be
        // seen current and then replaced before the entry appears; a later
        // replacement is swept at the next lookup.
        if state.closed
            || state.barrier_epoch != epoch
            || !current_incarnation()
            || state.entries.contains_key(&key)
        {
            drop(state);
            // Not parked: a barrier may be renaming or deleting this folder
            // (or an ancestor) right now, and the pool's own deselection
            // looks only at the edited name, not at a selected descendant.
            // The session closes instead, before the reservation ends and
            // wakes that barrier.
            conn.discard();
            drop(reservation);
            return Ok(Established::Unavailable);
        }
        let conn = conn.detach();
        let capacity = Arc::new(Mutex::new(Some(capacity)));
        let capacity_ref = Arc::downgrade(&capacity);
        conn.driver_task().retain_until_exit(Box::new(capacity));
        let held = Arc::new(Held {
            folder: walk.name.clone(),
            registry: walk.entry.clone(),
            generation: HeldGeneration::random(),
            uidvalidity,
            mailbox: selected.mailbox,
            conn,
            capacity: capacity_ref,
            gate: Arc::new(tokio::sync::RwLock::new(true)),
            pins: Mutex::new(Pins {
                count: 0,
                minting: 0,
                idle_since: self.now(),
            }),
            // The establishing lane's own lease, counted before publication.
            leases: std::sync::atomic::AtomicUsize::new(1),
            established: self.now(),
            clock: Arc::clone(&self.clock),
            walked: Mutex::new(None),
            mutations: Arc::default(),
        });
        // The lease is taken before the entry is visible, so no release can
        // hold the gate first; it is a minting lease (establishment serves
        // minting lanes), so rotation cannot expire the entry before its
        // first walk is under way.
        let pinned = Pinned::new(Arc::clone(&held), true);
        let guard = Arc::clone(&pinned.gate)
            .try_read_owned()
            .expect("an unpublished gate has no writer");
        state.establishing.remove(&key);
        Self::unwant(&mut state, &key);
        state.entries.insert(key, held);
        self.ensure_sweeper();
        drop(state);
        reservation.armed = false;
        reservation.signal.notify_waiters();
        Ok(Established::Held(HeldLease {
            guard,
            held: pinned,
            owner: Arc::clone(self),
        }))
    }

    /// Wait out an establishment of `key` under way, if any; `true` when
    /// there was one.
    pub(crate) async fn wait_for_establishment(&self, key: &MailboxName) -> bool {
        let pending = self
            .lock()
            .establishing
            .get(key)
            .map(|(_, signal)| Arc::clone(signal));
        let Some(signal) = pending else {
            return false;
        };
        let notified = signal.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        // Re-checked after enabling, so an end signalled in between is not
        // missed.
        let still = self
            .lock()
            .establishing
            .get(key)
            .is_some_and(|(_, current)| Arc::ptr_eq(current, &signal));
        if still {
            notified.await;
        }
        true
    }

    /// Expire `held` if it is still the published entry for its folder.
    pub(crate) fn expire(self: &Arc<Self>, held: &Arc<Held>) {
        let removed = {
            let mut state = self.lock();
            match state.entries.get(&held.folder) {
                Some(current) if Arc::ptr_eq(current, held) => self.take(&mut state, &held.folder),
                _ => None,
            }
        };
        if let Some(taken) = removed {
            self.retire(taken);
        }
    }

    /// Expire whatever is retained for `folder`.
    pub(crate) fn expire_folder(self: &Arc<Self>, folder: &MailboxName) {
        let removed = {
            let mut state = self.lock();
            self.take(&mut state, folder)
        };
        if let Some(taken) = removed {
            self.retire(taken);
        }
    }

    /// Remove `folder`'s entry and count it as retiring, under the lock that
    /// removes it: between the removal and the end of its release, the slot
    /// check sees the session it still holds.
    fn take(
        self: &Arc<Self>,
        state: &mut State,
        folder: &MailboxName,
    ) -> Option<(Arc<Held>, Retiring)> {
        let held = state.entries.remove(folder)?;
        let retiring = Retiring::new(self, &held);
        Some((held, retiring))
    }

    /// Teardowns under `root` that must finish before a hierarchy edit goes
    /// out: those whose release already holds the gate, and those with no
    /// granted lease (their release takes the gate at once: a lane still
    /// acquiring finds the entry unpublished and lets go). One a granted
    /// lease still holds is left to finish on its own, the busy-lease rule
    /// below.
    fn covered_teardowns(
        &self,
        root: &MailboxName,
        delimiter: Option<char>,
    ) -> Vec<(u64, Arc<tokio::sync::Notify>)> {
        self.teardowns()
            .iter()
            .filter(|(_, teardown)| {
                covers(root, delimiter, &teardown.folder)
                    && (teardown.unselecting
                        || teardown
                            .held
                            .leases
                            .load(std::sync::atomic::Ordering::Acquire)
                            == 0)
            })
            .map(|(id, teardown)| (*id, Arc::clone(&teardown.done)))
            .collect()
    }

    /// Wait until teardown `id` has ended.
    async fn wait_for_teardown(&self, id: u64, done: Arc<tokio::sync::Notify>) {
        let notified = done.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.teardowns().contains_key(&id) {
            notified.await;
        }
    }

    /// Install a hierarchy barrier over `root` (and its subtree when
    /// `delimiter` is known) before a DELETE or RENAME goes out: every
    /// covered entry is expired, no covered folder can be established while
    /// the barrier lives, and an establishment whose SELECT straddled it
    /// publishes nothing. A rename installs one for the source and one for
    /// the destination.
    ///
    /// An expired entry nobody is using has its UNSELECT completed before
    /// this returns. One a lane is still using is released when that lane
    /// lets go, the same rule the pool applies to checked-out members
    /// (`PooledConn::deselect_target`): waiting for it here could wait on a
    /// walk that is itself waiting for the caller of the hierarchy edit to
    /// drain its stream. Its generation is over either way; the lane
    /// finishes on the selection it was granted.
    pub(crate) async fn barrier(
        self: &Arc<Self>,
        root: &MailboxName,
        delimiter: Option<char>,
    ) -> HierarchyBarrier {
        let (id, covered, establishing, earlier) = {
            let mut state = self.lock();
            state.barrier_epoch = state.barrier_epoch.wrapping_add(1);
            let id = state.barrier_epoch;
            state.barriers.push((id, root.clone(), delimiter));
            // Covered waiters leave the queue now, not at a sweep that may
            // only run after this barrier is gone (a refused edit), so their
            // grants pass on.
            state
                .waiters
                .retain(|waiter| !covers(root, delimiter, &waiter.folder));
            // Entries removed before this barrier (idle release, rotation,
            // expiry) whose session may still be selected on a covered name.
            let earlier = self.covered_teardowns(root, delimiter);
            // Establishments under the root are already doomed by the epoch
            // bump; they are waited for below, so the edit never goes out
            // while one of them still holds its SELECT on a covered name.
            let establishing: Vec<MailboxName> = state
                .establishing
                .keys()
                .filter(|name| covers(root, delimiter, name))
                .cloned()
                .collect();
            let keys: Vec<MailboxName> = state
                .entries
                .iter()
                .filter(|(_, held)| covers(root, delimiter, &held.folder))
                .map(|(key, _)| key.clone())
                .collect();
            let covered: Vec<(Arc<Held>, Retiring)> = keys
                .iter()
                .filter_map(|key| self.take(&mut state, key))
                .collect();
            (id, covered, establishing, earlier)
        };
        let barrier = HierarchyBarrier {
            owner: Arc::clone(self),
            id,
        };
        let mut idle = Vec::new();
        for (held, retiring) in covered {
            match Arc::clone(&held.gate).try_write_owned() {
                Ok(mut gate) => {
                    // Closed here, not inside the release future: a caller
                    // that drops this barrier before the future runs must
                    // not hand the gate back open to a pending lease.
                    *gate = false;
                    retiring.unselecting();
                    idle.push(async move {
                        self.release_closed(held, gate).await;
                        retiring.finish();
                    });
                }
                Err(_) => self.retire((held, retiring)),
            }
        }
        futures::future::join_all(idle).await;
        for (teardown, done) in earlier {
            self.wait_for_teardown(teardown, done).await;
        }
        for name in &establishing {
            self.wait_for_establishment(name).await;
        }
        barrier
    }

    /// Stop retaining: account close. Every entry is withdrawn, so no lease
    /// starts after this, and nothing new is established. The sessions are
    /// left to the pool's close, which terminates every registered session;
    /// releasing them here would race its drain with UNSELECTs.
    pub(crate) fn close(self: &Arc<Self>) {
        let mut state = self.lock();
        state.closed = true;
        state.wakes = None;
        state.entries.clear();
    }

    /// Expire every entry whose session is unusable, whose folder incarnation
    /// the registry no longer lists (LIST or NOTIFY dropped or replaced it),
    /// or which has had no lease for `IDLE_RELEASE`.
    fn sweep_idle(self: &Arc<Self>, state: &mut State) {
        let now = self.now();
        let stale: Vec<MailboxName> = state
            .entries
            .iter()
            .filter(|(_, held)| {
                !held.usable()
                    || !same_incarnation(
                        self.folders.get(&held.folder).as_ref(),
                        held.registry.as_ref(),
                    )
                    || held
                        .idle_since()
                        .is_some_and(|since| now.saturating_duration_since(since) >= IDLE_RELEASE)
            })
            .map(|(key, _)| key.clone())
            .collect();
        for key in stale {
            if let Some(taken) = self.take(state, &key) {
                self.retire(taken);
            }
        }
        if !state.closed {
            self.rotate(state, now);
            self.wake_claimable(state);
        }
    }

    /// A grant can be assigned while the previous session is still draining.
    /// Wake only the waiters that can claim now, and only after a lane has
    /// missed its slot. An immediately successful first ask needs no wake.
    fn wake_claimable(&self, state: &mut State) {
        let Some(wakes) = &state.wakes else {
            return;
        };
        let available = self.slots.saturating_sub(self.occupied(state));
        if available == 0 || self.pool.long_lived_slots().available_permits() == 0 {
            return;
        }
        for waiter in state
            .waiters
            .iter_mut()
            .filter(|waiter| waiter.granted && !state.establishing.contains_key(&waiter.folder))
            .take(available)
        {
            if std::mem::take(&mut waiter.awaiting_wake) {
                wakes.wake(&waiter.folder);
            }
        }
    }

    /// Serve the waiter queue: prune waiters that left, grant every slot
    /// that is free or being released to the oldest waiters without a
    /// grant, and while one is still left without a grant, expire a live
    /// entry whose turn is served (least recently used first) and grant its
    /// slot. A grant is a slot nobody else may take until its waiter claims
    /// it (see `admits`).
    fn rotate(self: &Arc<Self>, state: &mut State, now: Instant) {
        let folders = &self.folders;
        let barriers = state.barriers.clone();
        state.waiters.retain(|waiter| {
            // A folder whose last selection (on any path) reported it sticky
            // no longer wants a slot, and must not hold a grant others wait
            // for.
            let sticky = waiter.registry.as_ref().is_some_and(|entry| {
                entry.uid_stickiness() == super::folder_registry::UidStickiness::Sticky
            });
            !sticky
                && now.saturating_duration_since(waiter.last_asked) < WAITER_TTL
                && same_incarnation(
                    folders.get(&waiter.folder).as_ref(),
                    waiter.registry.as_ref(),
                )
                && !barriers
                    .iter()
                    .any(|(_, root, delimiter)| covers(root, *delimiter, &waiter.folder))
        });
        // A waiter already retained (another lane published it) needs none.
        let entries = &state.entries;
        state
            .waiters
            .retain(|waiter| !entries.contains_key(&waiter.folder));
        loop {
            let Some(next) = Self::next_grantee(state) else {
                return;
            };
            // A granted waiter whose establishment is under way already
            // counts as that establishment.
            let granted = state
                .waiters
                .iter()
                .filter(|waiter| waiter.granted && !state.establishing.contains_key(&waiter.folder))
                .count();
            // Slots not held by a live entry or an establishment: free now,
            // or free once their release ends.
            let coming = self
                .slots
                .saturating_sub(state.entries.len() + state.establishing.len());
            if granted < coming {
                Self::grant(state, next);
                continue;
            }
            let victim = state
                .entries
                .iter()
                .filter(|(_, held)| held.turn_served(now))
                .min_by_key(|(_, held)| held.idle_since().unwrap_or(now))
                .map(|(key, _)| key.clone());
            let Some(victim) = victim else {
                return;
            };
            if let Some(taken) = self.take(state, &victim) {
                self.retire(taken);
            }
            Self::grant(state, next);
        }
    }

    /// The waiter the next grant goes to: the oldest without a grant, unless
    /// a younger one is a folder the user is viewing and no waiter it would
    /// jump has been jumped before. An enterprise Outlook user expects the
    /// folder in front of them to become readable first, and every other
    /// folder still to get its turn however often the view changes: a place
    /// held continuously without a grant has at most one younger grant
    /// ahead of it. Read only; `grant` commits the choice, so a decision
    /// that finds no slot to give spends no place's bypass.
    fn next_grantee(state: &State) -> Option<usize> {
        let mut oldest = None;
        for (at, waiter) in state.waiters.iter().enumerate() {
            if waiter.granted {
                continue;
            }
            oldest.get_or_insert(at);
            let viewed = waiter
                .registry
                .as_ref()
                .is_some_and(|entry| state.viewed.iter().any(|seen| Arc::ptr_eq(seen, entry)));
            if viewed {
                return Some(at);
            }
            if waiter.bypassed {
                break;
            }
        }
        oldest
    }

    /// Grant the waiter at `at`. A waiter granted ahead of older ungranted
    /// ones marks them bypassed and moves in front of them, so the queue
    /// stays in grant order for claims.
    fn grant(state: &mut State, at: usize) {
        let Some(first) = state.waiters.iter().position(|waiter| !waiter.granted) else {
            return;
        };
        let mut waiter = state.waiters.remove(at);
        for skipped in &mut state.waiters[first..at] {
            skipped.bypassed = true;
        }
        waiter.granted = true;
        state.waiters.insert(first, waiter);
    }

    /// Release a removed entry on an owned task, so a caller cancelled after
    /// removal cannot strand its session. Its retiring count ends with the
    /// release.
    fn retire(self: &Arc<Self>, (held, retiring): (Arc<Held>, Retiring)) {
        let owner = Arc::clone(self);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                owner.release(held, &retiring).await;
                retiring.finish();
            });
        }
    }

    /// Close the gate (waiting out every lease), then bring the session off
    /// the folder and back to the pool, or retire it when UNSELECT is not
    /// available or fails: retirement is the one outcome that proves the
    /// session no longer has the folder selected.
    async fn release(&self, held: Arc<Held>, retiring: &Retiring) {
        let gate = Arc::clone(&held.gate).write_owned().await;
        retiring.unselecting();
        self.release_closed(held, gate).await;
    }

    /// `release` once the gate's write guard is held.
    async fn release_closed(
        &self,
        held: Arc<Held>,
        mut gate: tokio::sync::OwnedRwLockWriteGuard<bool>,
    ) {
        *gate = false;
        drop(gate);
        let conn = Arc::clone(&held.conn);
        let reusable = conn.is_reusable()
            && matches!(
                conn.session_state(),
                crate::connection::SessionState::Selected
            );
        if reusable && conn.unselect(self.timeout).await.is_ok() {
            if let Some(capacity) = held.capacity.upgrade() {
                capacity
                    .lock()
                    .expect("retained capacity lock poisoned")
                    .take();
            }
            self.pool.adopt(conn);
        } else {
            self.pool.retire_detached(conn).await;
        }
    }
}

/// One removed entry whose session is still being released, counted against
/// the slots until the release ends (or is dropped).
struct Retiring(Arc<RetainedSelections>, u64);

impl Retiring {
    fn new(owner: &Arc<RetainedSelections>, held: &Arc<Held>) -> Self {
        let id = owner
            .next_teardown
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        owner.teardowns().insert(
            id,
            Teardown {
                folder: held.folder.clone(),
                held: Arc::clone(held),
                unselecting: false,
                done: Arc::default(),
            },
        );
        Self(Arc::clone(owner), id)
    }

    /// Once the session is back, grants reserved against this teardown can
    /// be claimed. Recheck the queue before sending in case a waiter left
    /// while the teardown awaited the wire.
    fn finish(self) {
        let owner = Arc::clone(&self.0);
        let mut state = owner.lock();
        drop(self);
        owner.sweep_idle(&mut state);
    }

    /// The release holds the gate: no lane is left on the session.
    fn unselecting(&self) {
        if let Some(teardown) = self.0.teardowns().get_mut(&self.1) {
            teardown.unselecting = true;
        }
    }
}

impl Drop for Retiring {
    fn drop(&mut self) {
        let removed = self.0.teardowns().remove(&self.1);
        if let Some(teardown) = removed {
            teardown.done.notify_waiters();
        }
    }
}

/// A slot reserved for an establishment in flight; dropping it (failure or
/// cancellation) gives the slot back.
struct Reservation {
    owner: Arc<RetainedSelections>,
    key: MailboxName,
    /// Raised when the establishment ends, published or not, so lanes that
    /// waited on it go on.
    signal: Arc<tokio::sync::Notify>,
    /// Cleared once the establishment published under the state lock,
    /// which removes the reservation itself.
    armed: bool,
}

impl Reservation {
    /// Remove this reservation under a held state lock and disarm it; the
    /// caller raises the signal once the lock is released.
    fn end(&mut self, state: &mut State) {
        if state
            .establishing
            .get(&self.key)
            .is_some_and(|(_, signal)| Arc::ptr_eq(signal, &self.signal))
        {
            state.establishing.remove(&self.key);
        }
        self.armed = false;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.armed {
            let owner = Arc::clone(&self.owner);
            let mut state = owner.lock();
            self.end(&mut state);
            drop(state);
            self.signal.notify_waiters();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::account::test_support::scripted_account_parts;
    use crate::connection::test_support::{driver_pair, preauth_greeting};

    #[tokio::test]
    async fn failed_claim_requeues_and_ends_reservation_before_unlock() {
        let (conn, _peer) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
        let account = super::super::ImapAccount::new(scripted_account_parts(conn, 2));
        let owner = &account.retained;
        let folder = MailboxName::new("Failed").unwrap();
        let next = MailboxName::new("Next").unwrap();
        let signal = Arc::new(tokio::sync::Notify::new());
        let mut reservation = Reservation {
            owner: Arc::clone(owner),
            key: folder.clone(),
            signal: Arc::clone(&signal),
            armed: true,
        };
        let mut state = owner.lock();
        owner.want(&mut state, &folder, None);
        owner.want(&mut state, &next, None);
        RetainedSelections::grant(&mut state, 0);
        state.establishing.insert(folder.clone(), (0, signal));

        RetainedSelections::requeue_locked(&mut state, &mut reservation);
        assert!(!state.establishing.contains_key(&folder));
        assert_eq!(state.waiters[0].folder, next);
        assert_eq!(state.waiters[1].folder, folder);
        assert!(!state.waiters[1].granted);
    }
}

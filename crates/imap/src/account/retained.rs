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
//! retention. Slots are granted first come at establishment and never taken
//! from a live entry for another folder: evicting a folder to serve another
//! would make two folders invalidate each other's handles on every poll. A
//! not-sticky folder that finds no free slot is served the way it was before
//! retention existed (a fresh selection per operation, whose ids the
//! admission guard refuses once a later selection reports UIDNOTSTICKY), and
//! takes a slot at its next establishment after one frees. Idle release frees
//! a slot whose entry has had no lease for `IDLE_RELEASE`, so a folder that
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

/// How long an entry with no lease keeps its slot. Longer than any engine
/// poll interval, so a folder still being synced is never released between
/// polls; a release costs that folder one re-walk at its next poll.
pub(crate) const IDLE_RELEASE: Duration = Duration::from_secs(30 * 60);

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
    retiring: std::sync::atomic::AtomicUsize,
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
    /// `true` while the selection is live. Leases hold a read guard; expiry
    /// takes the write guard and clears it.
    gate: Arc<tokio::sync::RwLock<bool>>,
    /// Leases plus establishment pins, and when the count last fell to zero.
    pins: Mutex<(usize, Instant)>,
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

    fn pin(&self) {
        let mut pins = self
            .pins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pins.0 += 1;
    }

    fn unpin(&self) {
        let mut pins = self
            .pins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pins.0 = pins.0.saturating_sub(1);
        if pins.0 == 0 {
            pins.1 = Instant::now();
        }
    }

    fn idle_since(&self) -> Option<Instant> {
        let pins = self
            .pins
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (pins.0 == 0).then_some(pins.1)
    }
}

/// A borrow of one retained selection. While it lives the selection is not
/// released under its holder: the release waits for every lease to drop.
/// Hold one lease per task at a time; a task that holds a lease and asks for
/// another on the same entry can wait behind a queued release forever.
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
        if !self.held.usable() {
            self.owner.expire(&self.held);
        }
    }
}

/// One pin on an entry, released on drop: a lease or a lease being
/// acquired, so a cancelled acquisition cannot leave the entry pinned
/// against idle release forever.
struct Pinned(Arc<Held>);

impl Pinned {
    fn new(held: Arc<Held>) -> Self {
        held.pin();
        Self(held)
    }
}

impl Drop for Pinned {
    fn drop(&mut self) {
        self.0.unpin();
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
    ) -> Arc<Self> {
        Arc::new(Self {
            slots,
            pool,
            folders,
            timeout,
            state: Mutex::new(State::default()),
            retiring: std::sync::atomic::AtomicUsize::new(0),
            sweeper: std::sync::atomic::AtomicBool::new(false),
        })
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
                tokio::time::sleep(IDLE_RELEASE / 2).await;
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
        state.entries.len()
            + state.establishing.len()
            + self.retiring.load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn slots(&self) -> usize {
        self.slots
    }

    /// Whether an establishment for `folder` could get a slot now. A hint
    /// for a lane deciding whether to give up the selection it holds; the
    /// establishment itself decides under the lock.
    pub(crate) fn may_establish(self: &Arc<Self>, folder: &MailboxName) -> bool {
        let mut state = self.lock();
        if state.closed || self.slots == 0 {
            return false;
        }
        self.sweep_idle(&mut state);
        state.establishing.contains_key(folder)
            || state.entries.contains_key(folder)
            || self.occupied(&state) < self.slots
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
    pub(crate) async fn lease(
        self: &Arc<Self>,
        folder: &MailboxName,
        registry: Option<&Arc<FolderEntry>>,
        generation: Option<HeldGeneration>,
    ) -> Option<HeldLease> {
        let pinned = {
            let mut state = self.lock();
            // Every lookup sweeps, so an entry whose folder the registry
            // dropped, or which sat idle past `IDLE_RELEASE`, frees its
            // session even on an account that only works on other folders.
            self.sweep_idle(&mut state);
            let held = Arc::clone(state.entries.get(folder)?);
            if generation.is_some_and(|wanted| wanted != held.generation)
                || !same_incarnation(held.registry.as_ref(), registry)
            {
                return None;
            }
            if !held.usable() {
                drop(state);
                self.expire(&held);
                return None;
            }
            // Pinned under the map lock, so the idle sweep never releases an
            // entry between this lookup and the lease.
            Pinned::new(held)
        };
        let guard = Arc::clone(&pinned.gate).read_owned().await;
        if !*guard {
            return None;
        }
        // Still published? An expiry that found the gate busy (another lease
        // held it) removes the entry and leaves closing the gate to its
        // release task, which may not have queued yet; the removal alone ends
        // the generation.
        let published = self
            .lock()
            .entries
            .get(folder)
            .is_some_and(|current| Arc::ptr_eq(current, &pinned))
            && same_incarnation(self.folders.get(folder).as_ref(), pinned.registry.as_ref());
        if !published {
            return None;
        }
        if !pinned.usable() {
            let held = Arc::clone(&pinned);
            drop(guard);
            drop(pinned);
            self.expire(&held);
            return None;
        }
        Some(HeldLease {
            guard,
            held: pinned,
            owner: Arc::clone(self),
        })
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
            self.sweep_idle(&mut state);
            if self.occupied(&state) >= self.slots
                || state
                    .barriers
                    .iter()
                    .any(|(_, root, delimiter)| covers(root, *delimiter, &walk.name))
            {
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
                Err(_) => return Ok(Established::Unavailable),
            },
            Err(_) => return Ok(Established::Unavailable),
        };
        // A folder now sticky needs no retention; and a selection is retained
        // only while another session still serves ordinary work (the budget
        // may be shared with other instances of this account, each with its
        // own slots). Either way the caller runs on this ordinary selection,
        // unless a hierarchy barrier began meanwhile: then the session, which
        // may be selected on a folder being renamed or deleted, closes.
        if !selected.mailbox.uid_not_sticky || !self.pool.has_spare_session() {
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
        let held = Arc::new(Held {
            folder: walk.name.clone(),
            registry: walk.entry.clone(),
            generation: HeldGeneration::random(),
            uidvalidity,
            mailbox: selected.mailbox,
            conn: conn.detach(),
            gate: Arc::new(tokio::sync::RwLock::new(true)),
            pins: Mutex::new((0, Instant::now())),
            mutations: Arc::default(),
        });
        // The lease is taken before the entry is visible, so no release can
        // hold the gate first.
        let pinned = Pinned::new(Arc::clone(&held));
        let guard = Arc::clone(&pinned.gate)
            .try_read_owned()
            .expect("an unpublished gate has no writer");
        state.establishing.remove(&key);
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
        Some((held, Retiring::new(self)))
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
        let (id, covered, establishing) = {
            let mut state = self.lock();
            state.barrier_epoch = state.barrier_epoch.wrapping_add(1);
            let id = state.barrier_epoch;
            state.barriers.push((id, root.clone(), delimiter));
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
            (id, covered, establishing)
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
                    idle.push(async move {
                        self.release_closed(held, gate).await;
                        drop(retiring);
                    });
                }
                Err(_) => self.retire((held, retiring)),
            }
        }
        futures::future::join_all(idle).await;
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
        state.entries.clear();
    }

    /// Expire every entry whose session is unusable, whose folder incarnation
    /// the registry no longer lists (LIST or NOTIFY dropped or replaced it),
    /// or which has had no lease for `IDLE_RELEASE`.
    fn sweep_idle(self: &Arc<Self>, state: &mut State) {
        let now = Instant::now();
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
                        .is_some_and(|since| now.duration_since(since) >= IDLE_RELEASE)
            })
            .map(|(key, _)| key.clone())
            .collect();
        for key in stale {
            if let Some(taken) = self.take(state, &key) {
                self.retire(taken);
            }
        }
    }

    /// Release a removed entry on an owned task, so a caller cancelled after
    /// removal cannot strand its session. Its retiring count ends with the
    /// release.
    fn retire(self: &Arc<Self>, (held, retiring): (Arc<Held>, Retiring)) {
        let owner = Arc::clone(self);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                owner.release(held).await;
                drop(retiring);
            });
        }
    }

    /// Close the gate (waiting out every lease), then bring the session off
    /// the folder and back to the pool, or retire it when UNSELECT is not
    /// available or fails: retirement is the one outcome that proves the
    /// session no longer has the folder selected.
    async fn release(&self, held: Arc<Held>) {
        let gate = Arc::clone(&held.gate).write_owned().await;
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
            self.pool.adopt(conn);
        } else {
            self.pool.retire_detached(conn).await;
        }
    }
}

/// One removed entry whose session is still being released, counted against
/// the slots until the release ends (or is dropped).
struct Retiring(Arc<RetainedSelections>);

impl Retiring {
    fn new(owner: &Arc<RetainedSelections>) -> Self {
        owner
            .retiring
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self(Arc::clone(owner))
    }
}

impl Drop for Retiring {
    fn drop(&mut self) {
        self.0
            .retiring
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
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

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.armed {
            let mut state = self.owner.lock();
            if state
                .establishing
                .get(&self.key)
                .is_some_and(|(_, signal)| Arc::ptr_eq(signal, &self.signal))
            {
                state.establishing.remove(&self.key);
            }
            drop(state);
            self.signal.notify_waiters();
        }
    }
}

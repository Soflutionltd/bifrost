//! Overlapped establishment snapshots for one opened DAV account.
//!
//! A DAV cursor establishment is a full collection snapshot (the collection's
//! sync-token or ctag and its href/etag listing), and the engine asks for
//! establishments one scope at a time: in attach, and under the reopen lock in
//! a reattach. An account with many calendars or address books therefore paid
//! one snapshot round trip after another on every cold attach or replacement.
//! The engine loop stays serial by ruling, and the `Account` trait carries no
//! signal saying which scopes the engine is about to establish, so the overlap
//! is provider-side: once a burst of fresh establishments is evident, the
//! account fetches the next collections' snapshots ahead of the calls that
//! will ask for them.
//!
//! The rules, each guarding against a way speculation could change what an
//! enterprise user sees or what the server is asked for:
//!
//! - **Trigger.** Nothing is speculated until two distinct collections have
//!   established by a successful direct fetch, neither of them polled live on
//!   this account, within [`SEED_WINDOW`] of account open; once per opened
//!   account. A single scope's restart (a routine expired sync token), a
//!   retry of the same collection or a failed fetch never lists the rest of
//!   the account; two distinct fresh scopes right after open are the cold
//!   attach or a replacement whose scopes are mostly fresh.
//! - **Bound.** At most [`SEED_LOOKAHEAD`] seeds are ever unclaimed. Each
//!   claim starts one replacement, in discovery order (the engine's
//!   establishment order), so speculation runs only as far ahead as the
//!   engine is actually consuming. No collection is ever seeded twice. Seeds
//!   run as [`WorkClass::Backfill`], never in the capacity `bifrost-net`
//!   reserves for work a user is waiting on; a claimed seed keeps that class.
//! - **Freshness.** A seed is taken once, and only while its read started at
//!   most [`SEED_WINDOW`] ago; an older or failed seed falls back to a direct
//!   fetch, so a seed never decides an error the direct path would not have.
//!   A seed holds exactly the snapshot the direct fetch builds (same
//!   operation, same partial-member and token-withholding rules), only
//!   observed earlier. An earlier observation is a valid delta origin: it
//!   widens what the first poll covers, it never skips a change.
//! - **Live cursors win.** A collection whose live poll has started on this
//!   account ([`EstablishmentSeeds::invalidate`]) is never served a seed from
//!   then on. A restart that follows such a poll (an expired token) always
//!   fetches fresh, unlike the JMAP open-time seed, which accepts one stale
//!   take because it cannot tell. Collections are compared by
//!   [`crate::dav_href_key`], so a stored cursor spelling its URL differently
//!   from discovery still invalidates the discovered collection's seed.
//! - **Teardown.** Once closed, the manager sends nothing: a call answers
//!   `account_closed`, and a claim that loses to close sends no fallback.
//!   Dropping the manager aborts every task. Tasks capture only the fetch,
//!   never the account.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use bifrost_types::{AccountError, AccountOperation, WorkClass};
use futures::future::BoxFuture;
use tokio::{sync::oneshot, task::AbortHandle, time::Instant};

use crate::collection_account::CollectionSnapshot;
use crate::{DavHrefKey, DavProtocol, dav_href_key};

/// How long after open speculation may start, and the oldest a seed's read
/// may be when it is taken. Matches the JMAP open-time seed window.
pub const SEED_WINDOW: Duration = Duration::from_secs(60);

/// The most seeds that may be fetched or held unclaimed at once.
pub const SEED_LOOKAHEAD: usize = 4;

/// One collection's establishment snapshot, as the account's direct path
/// fetches it.
pub type SnapshotFetch = Arc<
    dyn Fn(String) -> BoxFuture<'static, Result<CollectionSnapshot, AccountError>> + Send + Sync,
>;

type SeedResult = Result<CollectionSnapshot, AccountError>;

struct Seed {
    started: Instant,
    result: oneshot::Receiver<SeedResult>,
    abort: AbortHandle,
}

#[derive(Default)]
struct State {
    closed: bool,
    triggered: bool,
    /// Never seeded again: fetched directly, seeded, or live.
    spent: HashSet<DavHrefKey>,
    /// Established by a successful direct fetch while not live.
    direct: HashSet<DavHrefKey>,
    /// Live polling started: never served a seed.
    live: HashSet<DavHrefKey>,
    unclaimed: HashMap<DavHrefKey, Seed>,
    /// Claimed seeds still in flight, kept so close and a live poll can stop
    /// them under the waiting claim.
    claimed: HashMap<DavHrefKey, AbortHandle>,
}

/// Per opened account; see the module documentation.
pub struct EstablishmentSeeds {
    protocol: DavProtocol,
    opened: Instant,
    collections: Vec<String>,
    state: Mutex<State>,
}

impl std::fmt::Debug for EstablishmentSeeds {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f.debug_struct("EstablishmentSeeds")
            .field("triggered", &state.triggered)
            .field("closed", &state.closed)
            .field("unclaimed", &state.unclaimed.len())
            .finish_non_exhaustive()
    }
}

impl EstablishmentSeeds {
    /// `collections` in discovery order, the order the engine establishes in.
    pub fn new(protocol: DavProtocol, collections: Vec<String>) -> Self {
        Self {
            protocol,
            opened: Instant::now(),
            collections,
            state: Mutex::new(State::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("seed lock poisoned")
    }

    fn closed_error(&self) -> AccountError {
        AccountError::account_closed(AccountOperation::EstablishCursor, self.protocol.protocol())
    }

    /// The establishment snapshot of `collection`: a seed when one is ready
    /// and still valid, else `fetch` directly.
    pub async fn snapshot(
        &self,
        collection: String,
        fetch: SnapshotFetch,
    ) -> Result<CollectionSnapshot, AccountError> {
        let key = dav_href_key(&collection);
        let claim = {
            let mut state = self.lock();
            if state.closed {
                return Err(self.closed_error());
            }
            Self::expire(&mut state);
            let claim = state.unclaimed.remove(&key);
            if let Some(seed) = &claim {
                state.claimed.insert(key.clone(), seed.abort.clone());
                self.replenish(&mut state, &fetch, 1);
            }
            state.spent.insert(key.clone());
            claim
        };
        if let Some(seed) = claim {
            let started = seed.started;
            let abort = seed.abort;
            let result = seed.result.await;
            let mut state = self.lock();
            state.claimed.remove(&key);
            if state.closed {
                abort.abort();
                return Err(self.closed_error());
            }
            if let Ok(Ok(snapshot)) = result
                && !state.live.contains(&key)
                && started.elapsed() <= SEED_WINDOW
            {
                return Ok(snapshot);
            }
        }
        let result = fetch(collection).await;
        let mut state = self.lock();
        if state.closed {
            return Err(self.closed_error());
        }
        if result.is_ok() && !state.live.contains(&key) {
            state.direct.insert(key);
            if !state.triggered && state.direct.len() >= 2 && self.in_episode() {
                state.triggered = true;
                self.replenish(&mut state, &fetch, SEED_LOOKAHEAD);
            }
        }
        result
    }

    /// The collection's live poll has started: stop and never serve its seed.
    /// Call before the poll's first request.
    pub fn invalidate(&self, collection: &str) {
        let key = dav_href_key(collection);
        let mut state = self.lock();
        state.live.insert(key.clone());
        state.spent.insert(key.clone());
        if let Some(seed) = state.unclaimed.remove(&key) {
            seed.abort.abort();
        }
        if let Some(abort) = state.claimed.get(&key) {
            abort.abort();
        }
    }

    /// Stop all speculative work; the manager sends nothing afterwards.
    pub fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        Self::abort_all(&mut state);
    }

    fn abort_all(state: &mut State) {
        for (_, seed) in state.unclaimed.drain() {
            seed.abort.abort();
        }
        for abort in state.claimed.values() {
            abort.abort();
        }
    }

    fn in_episode(&self) -> bool {
        self.opened.elapsed() < SEED_WINDOW
    }

    fn expire(state: &mut State) {
        state.unclaimed.retain(|_, seed| {
            let keep = seed.started.elapsed() <= SEED_WINDOW;
            if !keep {
                seed.abort.abort();
            }
            keep
        });
    }

    fn replenish(&self, state: &mut State, fetch: &SnapshotFetch, count: usize) {
        if state.closed || !state.triggered || !self.in_episode() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let room = SEED_LOOKAHEAD
            .saturating_sub(state.unclaimed.len())
            .min(count);
        let next: Vec<(DavHrefKey, String)> = self
            .collections
            .iter()
            .map(|collection| (dav_href_key(collection), collection))
            .filter(|(key, _)| !state.spent.contains(key))
            .take(room)
            .map(|(key, collection)| (key, collection.clone()))
            .collect();
        for (key, collection) in next {
            state.spent.insert(key.clone());
            let (sender, result) = oneshot::channel();
            let snapshot = WorkClass::Backfill.scope(fetch(collection));
            let task = runtime.spawn(async move {
                let _ = sender.send(snapshot.await);
            });
            state.unclaimed.insert(
                key,
                Seed {
                    started: Instant::now(),
                    result,
                    abort: task.abort_handle(),
                },
            );
        }
    }
}

impl Drop for EstablishmentSeeds {
    fn drop(&mut self) {
        if let Ok(state) = self.state.get_mut() {
            Self::abort_all(state);
        }
    }
}

#[cfg(test)]
#[path = "establish_seeds_tests.rs"]
mod tests;

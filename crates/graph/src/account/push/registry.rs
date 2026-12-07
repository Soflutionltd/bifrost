//! Who owns a Graph webhook subscription: the factory-shared row store, and
//! each opened account's lease view onto it.
//!
//! Graph refuses a second subscription with the same `resource` and
//! `changeType` (409, "Subscription Id <> already exists for the requested
//! combination"). Every subscription this crate creates uses the same
//! `changeType`, so one resource can have exactly one server row, and every
//! consumer of that resource must share it. Two consumers meet routinely: a
//! reopen subscribes on the replacement account while the old account's
//! handles are still live (the engine only tears them down afterwards, so the
//! old account stays installed and retryable if the swap aborts), and two
//! subscribe calls whose scopes share a resource (every calendar scope maps to
//! the mailbox-wide `/events`, every contact scope to `/contacts`) meet on the
//! same account. When rows belonged to handles, both cases 409ed.
//!
//! So the STORE owns rows, their generations and their recovery, and a handle
//! only holds LEASES on rows. The store is shared by every account one
//! `GraphAccountFactory` opens (one credential, one notification URL and
//! clientState); each opened account is an instance that owns its leases and
//! its push-event delivery.
//!
//! - A subscribe attaches to a live row without a POST, or creates the row.
//! - A release removes the lease and DELETEs the row only when no other live
//!   lease remains, condemning every lease on it first. A failed DELETE
//!   leaves the condemned leases, which keep it reachable for a retry and for
//!   `close()`.
//! - A lease is live only while it is not condemned AND its instance is still
//!   alive, so a dropped, never-closed account cannot pin a row forever.
//! - Every row-lifecycle network effect (create, attach recovery, renewal,
//!   recreate) runs under the lifecycle locks of the resources it touches,
//!   held through its local commit, inside a task the caller's cancellation
//!   cannot reach. Locks are per resource, so a slow create for one resource
//!   never stalls row work on another; a transaction takes its whole set at
//!   once, in sorted order. A RELEASE condemns the row under its lock and
//!   claims its DELETE in the store's DELETE ledger; the DELETE itself runs
//!   in its own task without any lock, and every other caller that meets the
//!   same server id joins that attempt and its verdict.
//! - Generations come from one counter that never resets, so a queued event
//!   naming `(resource, generation)` can never match a later incarnation.
//!
//! Not covered: two independently built factories for the same credentials
//! do not share a store, and a row left by a previous process, or by a create
//! in this one whose response was lost (it lives up to the expiry we request),
//! is unknown to the store. A create that meets any of them still answers 409
//! and fails the whole request. The recovery `run_subscribe` documents in
//! `webhook.rs` (delete the verified orphan, create once more) is decided but
//! not built.
use bifrost_types::{AccountError, CursorScope, SubscriptionHandle};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use tokio::sync::{OwnedMutexGuard, watch};

/// One opened account's identity in the store. Clones and metered views of
/// an account share it.
pub(crate) type InstanceId = u64;

/// One handle's claim on a row.
#[derive(Debug, Clone)]
pub(crate) struct Lease {
    pub(crate) instance: InstanceId,
    /// The scopes this handle asked this row to cover.
    pub(crate) scopes: Vec<CursorScope>,
    /// Its release failed to DELETE the row. The lease stays so a retry or
    /// `close()` can finish the job, but it no longer wants coverage: it is
    /// never renewed for, never attributed, and never keeps a row alive.
    pub(crate) condemned: bool,
}

/// One Graph server subscription.
#[derive(Debug, Clone)]
pub(crate) struct Row {
    pub(crate) server_id: String,
    /// Bumped by every change of the row's identity or health (a fresh
    /// server id, a terminal verdict, a recovery), from the store-wide
    /// counter.
    pub(crate) generation: u64,
    // Retain malformed server expiry alongside server_id, rather than fail
    // creation before registration and orphan a subscription with a known id.
    // Outlook users expect push to recover: the renewal fallback keeps coverage
    // alive and this row reachable for close/unsubscribe.
    pub(crate) expires_at: String,
    /// The renewal session already warned about an unparseable `expires_at`
    /// for this row, so the warning fires once per row, not once per tick.
    pub(crate) warned_unparseable_expiry: bool,
    /// A renewal or recreate failed terminally (auth lost, permission
    /// revoked, the folder deleted), so nothing renews it. The row stays: a
    /// subscription we stopped renewing is not one that stopped existing,
    /// and release and `close()` still DELETE it (ruled 2026-10-04). A
    /// subscribe that attaches to it recovers it first.
    pub(crate) terminated: bool,
    pub(crate) leases: HashMap<SubscriptionHandle, Lease>,
}

/// What an instance's renewal session owes the engine.
#[derive(Debug, Clone)]
pub(crate) enum InstanceEvent {
    /// The row covering this scope was recreated or recovered, and Graph
    /// does not replay what happened while it was missing.
    Gap(CursorScope),
    /// The row failed terminally at this generation. Attributed at delivery
    /// to the instance's live scopes on the row, and dropped if the row has
    /// since moved on.
    Terminal {
        resource: String,
        generation: u64,
        error: AccountError,
    },
}

#[derive(Default)]
struct ScopeControl {
    withdrawn: HashSet<CursorScope>,
    // A handle keeps its accepted intent even if withdrawal deletes its row.
    intents: HashMap<SubscriptionHandle, BTreeMap<String, Vec<CursorScope>>>,
    revision: u64,
    /// Set by `close()`'s walk (`WebhookStore::retire_instance`) in the same
    /// store-state step that enumerates what it walks. Every lease install
    /// of this instance (`commit_leases`, `set_live_scopes`) checks it under
    /// that same lock and refuses once set, so an install either precedes the
    /// walk's enumeration and is released by it, or never happens.
    retired: bool,
}

/// Per-instance delivery state, shared by every clone of one opened account.
pub(crate) struct InstanceSink {
    id: InstanceId,
    events: Mutex<VecDeque<InstanceEvent>>,
    topology: watch::Sender<u64>,
    scopes: Mutex<ScopeControl>,
    runtime: std::sync::OnceLock<tokio::runtime::Handle>,
    scope_revision: watch::Sender<u64>,
    /// This instance's debt sweeper has been started (`webhook::
    /// ensure_debt_sweeper`); it runs until the account closes or is dropped.
    debt_sweeper: std::sync::atomic::AtomicBool,
}

impl InstanceSink {
    fn scopes(&self) -> MutexGuard<'_, ScopeControl> {
        self.scopes.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, event: InstanceEvent) {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push_back(event);
    }

    fn poke(&self) {
        self.topology.send_modify(|n| *n = n.wrapping_add(1));
    }
}

#[derive(Default)]
struct StoreState {
    next_generation: u64,
    rows: BTreeMap<String, Row>,
    instances: HashMap<InstanceId, Weak<InstanceSink>>,
    /// The DELETE ledger, keyed by server id: every release-shaped DELETE
    /// (a release, a withdrawal, close's walk, a subscribe's prerequisite
    /// DELETE of an unowned row, and a handle-only orphan id) goes through
    /// one entry here, so concurrent callers share one attempt and its real
    /// verdict instead of each sending their own.
    deletes: HashMap<String, DeleteEntry>,
    next_claim: u64,
    /// Factory-wide pacing of the open accounts' debt sweeps (see
    /// `WebhookStore::begin_debt_pass`): sibling accounts share one schedule,
    /// so two open accounts do not each retry the same debt.
    debt_pass: DebtPacing,
}

#[derive(Default)]
struct DebtPacing {
    /// The earliest moment the next sweep pass may start. Set an interval
    /// ahead when debt is first waited on, and again when a pass starts.
    next_at: Option<tokio::time::Instant>,
    /// A pass is in flight; no sibling starts another until it ends.
    running: bool,
}

/// One debt sweep pass's claim on the factory-wide schedule. Dropping it,
/// however the pass ends, lets the next one start once it is due.
pub(crate) struct DebtPassPermit {
    store: Arc<WebhookStore>,
}

impl Drop for DebtPassPermit {
    fn drop(&mut self) {
        self.store.state().debt_pass.running = false;
    }
}

/// What a server id in the DELETE ledger is.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DeleteTarget {
    /// The id a row currently names. A failed DELETE leaves the row's
    /// condemned leases as the debt, so the entry lives only while claimed.
    Row(String),
    /// An id no row holds: named by a handle from an earlier process. Its
    /// debt has nowhere else to live, so a failed DELETE keeps the entry,
    /// unclaimed, for any later release or close to retry.
    Bare,
}

struct DeleteEntry {
    target: DeleteTarget,
    claim: Option<(u64, DeleteCompletion)>,
}

/// One DELETE attempt's verdict, shared by every caller that joined it.
pub(crate) type DeleteCompletion =
    futures::future::Shared<futures::future::BoxFuture<'static, Result<(), AccountError>>>;

/// What a caller gets when it asks for a DELETE of a server id.
pub(crate) enum DeleteTicket {
    /// Another caller's attempt is in flight; await its verdict.
    Join {
        server_id: String,
        done: DeleteCompletion,
    },
    /// This caller owns a fresh attempt and must run it (see
    /// `OwnedDelete`).
    Own(OwnedDelete),
}

impl DeleteTicket {
    pub(crate) fn server_id(&self) -> &str {
        match self {
            Self::Join { server_id, .. } => server_id,
            Self::Own(owned) => &owned.server_id,
        }
    }
}

/// A claimed DELETE attempt. Settles its ledger entry exactly once: through
/// `settle`, or on drop (a task that panicked, or was dropped before its
/// first poll) as a failure, so a joiner never waits on a claim nobody
/// runs and the debt stays retryable.
pub(crate) struct OwnedDelete {
    store: Arc<WebhookStore>,
    pub(crate) server_id: String,
    claim: u64,
    answer: Option<futures::channel::oneshot::Sender<Result<(), AccountError>>>,
    done: DeleteCompletion,
}

impl OwnedDelete {
    pub(crate) fn completion(&self) -> DeleteCompletion {
        self.done.clone()
    }

    /// Test seam between the DELETE's answer and its settlement.
    pub(crate) async fn pass_commit_gate(&self) {
        self.store.pass_commit_gate().await;
    }

    pub(crate) fn settle(mut self, result: Result<(), AccountError>) {
        self.finish(result);
    }

    fn finish(&mut self, result: Result<(), AccountError>) {
        let Some(answer) = self.answer.take() else {
            return;
        };
        self.store
            .settle_delete(&self.server_id, self.claim, result.is_ok());
        let _ = answer.send(result);
    }
}

impl Drop for OwnedDelete {
    fn drop(&mut self) {
        self.finish(Err(abandoned_delete_error()));
    }
}

fn abandoned_delete_error() -> AccountError {
    crate::account::graph_error::into_account_error(
        crate::error::GraphError::RuntimeFailure {
            message: "a Graph webhook DELETE task ended without settling".to_string(),
        },
        crate::account::graph_error::GraphErrorContext::graph(
            bifrost_types::AccountOperation::PushUnsubscribe,
        ),
    )
}

impl StoreState {
    fn generation(&mut self) -> u64 {
        self.next_generation += 1;
        self.next_generation
    }

    fn lease_live(&self, lease: &Lease) -> bool {
        !lease.condemned
            && self.sink(lease.instance).is_some_and(|sink| {
                let control = sink.scopes();
                lease
                    .scopes
                    .iter()
                    .any(|scope| !control.withdrawn.contains(scope))
            })
    }

    fn row_has_live_lease(&self, row: &Row) -> bool {
        row.leases.values().any(|lease| self.lease_live(lease))
    }

    fn sink(&self, instance: InstanceId) -> Option<Arc<InstanceSink>> {
        self.instances.get(&instance).and_then(Weak::upgrade)
    }

    /// Every live instance holding a live lease on `row`, once each.
    fn live_instances(&self, row: &Row) -> Vec<Arc<InstanceSink>> {
        let mut seen = HashSet::new();
        row.leases
            .values()
            .filter(|lease| self.lease_live(lease) && seen.insert(lease.instance))
            .filter_map(|lease| self.sink(lease.instance))
            .collect()
    }
}

/// The factory-shared row store. See the module doc.
pub(crate) struct WebhookStore {
    /// One async lock per resource, held weakly so an unused resource's lock
    /// goes away: lookup and upgrade happen under this one mutex, so a
    /// waiter or holder always shares the identity a new locker finds.
    locks: Mutex<HashMap<String, Weak<tokio::sync::Mutex<()>>>>,
    state: Mutex<StoreState>,
    next_instance: AtomicU64,
    /// Bumped whenever an owned DELETE settles as a failure: the one point
    /// where cleanup debt is left behind, whoever claimed the attempt, so the
    /// open accounts' debt sweepers wake on it without a list of call sites.
    debt: watch::Sender<u64>,
    /// Test seam: every commit that follows a network effect passes through
    /// this, so a test can park a task between "the server answered" and
    /// "the store recorded it".
    #[cfg(test)]
    pub(crate) commit_gate: tokio::sync::RwLock<()>,
    /// Test seam: a fresh create parks here after its row is recorded and
    /// before the step returns, still under the row's lock, so a test can
    /// move the world (a scope change, a retirement) before the install.
    #[cfg(test)]
    pub(crate) create_gate: tokio::sync::RwLock<()>,
    /// Test probe: how many DELETE tickets joined an attempt in flight, so a
    /// test can tell a joiner that reached the ledger from one never run.
    #[cfg(test)]
    pub(crate) joins: AtomicU64,
}

impl Default for WebhookStore {
    fn default() -> Self {
        Self {
            locks: Mutex::default(),
            state: Mutex::default(),
            next_instance: AtomicU64::new(1),
            debt: watch::Sender::new(0),
            #[cfg(test)]
            commit_gate: tokio::sync::RwLock::new(()),
            #[cfg(test)]
            create_gate: tokio::sync::RwLock::new(()),
            #[cfg(test)]
            joins: AtomicU64::new(0),
        }
    }
}

/// Proof that the holder owns the lifecycle locks of a set of resources.
/// Internal row operations take it by reference and check (in debug builds)
/// that the resource they touch is in the set, so only the owned-task entry
/// points ever acquire locks and nothing re-enters one.
///
/// A transaction takes its whole set at once, in sorted order, so two
/// transactions over overlapping sets cannot deadlock; nothing that holds a
/// set acquires another.
pub(crate) struct Exchange {
    resources: std::collections::BTreeSet<String>,
    _guards: Vec<OwnedMutexGuard<()>>,
}

impl Exchange {
    pub(crate) fn covers(&self, resource: &str) -> bool {
        self.resources.contains(resource)
    }

    fn check(&self, resource: &str) {
        debug_assert!(
            self.covers(resource),
            "row step on {resource} without its lifecycle lock"
        );
    }
}

/// The state of one row as a lifecycle step sees it under the row's lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RowStatus {
    Absent,
    /// Has a live lease and is healthy: attach without a request.
    Live,
    /// Has a live lease but failed terminally: recover before attaching.
    Terminated {
        server_id: String,
    },
    /// No live lease at all (condemned leases only, or rollback debt): the
    /// server row may or may not still exist, so DELETE it before creating.
    Unowned {
        server_id: String,
    },
}

/// What close's walk visits; see `WebhookStore::retire_instance`.
pub(crate) struct WalkPlan {
    pub(crate) handles: Vec<SubscriptionHandle>,
    pub(crate) own: BTreeSet<String>,
    pub(crate) unowned: Vec<String>,
}

/// One resource's step in a subscribe transaction; see
/// `WebhookStore::plan_rows`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RowPlan {
    /// No row: create one.
    Create,
    /// A healthy row held live: attach, no request.
    Attach,
    /// A terminated row held live: PATCH it back (or recreate on 404/410).
    Recover { server_id: String },
    /// Nobody holds it live, or its DELETE is in flight: delete it first.
    Debt,
}

/// One row due for renewal, as snapshotted by a session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DueRow {
    pub(crate) resource: String,
    pub(crate) server_id: String,
    pub(crate) generation: u64,
}

impl WebhookStore {
    fn state(&self) -> MutexGuard<'_, StoreState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take the lifecycle locks of `resources`, all of them, in sorted order.
    pub(crate) async fn lock(&self, resources: impl IntoIterator<Item = String>) -> Exchange {
        let resources: std::collections::BTreeSet<String> = resources.into_iter().collect();
        let mutexes: Vec<Arc<tokio::sync::Mutex<()>>> = {
            let mut locks = self.locks.lock().unwrap_or_else(PoisonError::into_inner);
            locks.retain(|_, lock| lock.strong_count() > 0);
            resources
                .iter()
                .map(|resource| {
                    if let Some(lock) = locks.get(resource).and_then(Weak::upgrade) {
                        return lock;
                    }
                    let lock = Arc::new(tokio::sync::Mutex::new(()));
                    locks.insert(resource.clone(), Arc::downgrade(&lock));
                    lock
                })
                .collect()
        };
        let mut guards = Vec::with_capacity(mutexes.len());
        for mutex in mutexes {
            guards.push(mutex.lock_owned().await);
        }
        Exchange {
            resources,
            _guards: guards,
        }
    }

    /// Ask for a DELETE of `server_id`: join the attempt in flight, or claim
    /// a fresh one. Called under the state lock by the planners below.
    fn ticket(
        self: &Arc<Self>,
        state: &mut StoreState,
        server_id: &str,
        target: DeleteTarget,
    ) -> DeleteTicket {
        use futures::FutureExt;
        if let Some(entry) = state.deletes.get_mut(server_id) {
            if let Some((_, done)) = &entry.claim {
                #[cfg(test)]
                self.joins.fetch_add(1, Ordering::SeqCst);
                return DeleteTicket::Join {
                    server_id: server_id.to_string(),
                    done: done.clone(),
                };
            }
            entry.target = target.clone();
        }
        state.next_claim += 1;
        let claim = state.next_claim;
        let (answer, verdict) = futures::channel::oneshot::channel();
        let done = verdict
            .map(|verdict| verdict.unwrap_or_else(|_| Err(abandoned_delete_error())))
            .boxed()
            .shared();
        state.deletes.insert(
            server_id.to_string(),
            DeleteEntry {
                target,
                claim: Some((claim, done.clone())),
            },
        );
        DeleteTicket::Own(OwnedDelete {
            store: Arc::clone(self),
            server_id: server_id.to_string(),
            claim,
            answer: Some(answer),
            done,
        })
    }

    /// Settle the claim `claim` on `server_id`, and only that claim. A
    /// success forgets the row if it still names the id (a subscribe that
    /// replaced it meanwhile installed a new id, which must stay) and any
    /// bare debt; a failure leaves the debt where it lives (the row's
    /// condemned leases, or the bare entry) for a later release or close.
    fn settle_delete(&self, server_id: &str, claim: u64, ok: bool) {
        let mut state = self.state();
        let Some(entry) = state.deletes.get_mut(server_id) else {
            return;
        };
        if entry.claim.as_ref().map(|(id, _)| *id) != Some(claim) {
            return;
        }
        entry.claim = None;
        let target = entry.target.clone();
        if ok || matches!(target, DeleteTarget::Row(_)) {
            state.deletes.remove(server_id);
        }
        if ok
            && let DeleteTarget::Row(resource) = target
            && state
                .rows
                .get(&resource)
                .is_some_and(|row| row.server_id == server_id)
        {
            state.rows.remove(&resource);
        }
        drop(state);
        if !ok {
            self.debt.send_modify(|n| *n = n.wrapping_add(1));
        }
    }

    #[cfg(test)]
    pub(crate) async fn pass_commit_gate(&self) {
        drop(self.commit_gate.read().await);
    }

    #[cfg(not(test))]
    #[allow(clippy::unused_async)]
    pub(crate) async fn pass_commit_gate(&self) {}

    #[cfg(test)]
    pub(crate) async fn pass_create_gate(&self) {
        drop(self.create_gate.read().await);
    }

    #[cfg(not(test))]
    #[allow(clippy::unused_async)]
    pub(crate) async fn pass_create_gate(&self) {}

    fn new_instance(&self) -> Arc<InstanceSink> {
        let id = self.next_instance.fetch_add(1, Ordering::Relaxed);
        let sink = Arc::new(InstanceSink {
            id,
            events: Mutex::default(),
            topology: watch::Sender::new(0),
            scopes: Mutex::default(),
            runtime: std::sync::OnceLock::new(),
            scope_revision: watch::Sender::new(0),
            debt_sweeper: std::sync::atomic::AtomicBool::new(false),
        });
        let mut state = self.state();
        state.instances.retain(|_, sink| sink.strong_count() > 0);
        state.instances.insert(id, Arc::downgrade(&sink));
        sink
    }

    pub(crate) fn status(&self, exchange: &Exchange, resource: &str) -> RowStatus {
        exchange.check(resource);
        let state = self.state();
        match state.rows.get(resource) {
            None => RowStatus::Absent,
            Some(row) if !state.row_has_live_lease(row) => RowStatus::Unowned {
                server_id: row.server_id.clone(),
            },
            Some(row) if row.terminated => RowStatus::Terminated {
                server_id: row.server_id.clone(),
            },
            Some(_) => RowStatus::Live,
        }
    }

    /// Record a freshly created row with no lease yet: provisional to the
    /// transaction that created it, and cleanup debt if it never commits.
    pub(crate) fn insert_row(
        &self,
        exchange: &Exchange,
        resource: String,
        server_id: String,
        expires_at: String,
    ) {
        exchange.check(&resource);
        let mut state = self.state();
        let generation = state.generation();
        state.rows.insert(
            resource,
            Row {
                server_id,
                generation,
                expires_at,
                warned_unparseable_expiry: false,
                terminated: false,
                leases: HashMap::new(),
            },
        );
    }

    /// The row came back (a PATCH succeeded on a terminated row, or a
    /// subscribe's replacement create took a vanished one's place; a renewal
    /// recreate commits through `commit_recreate` instead). Every live holder is owed a gap: Graph
    /// does not replay what happened while the row was missing or unrenewed.
    /// The new server id is recorded whoever holds the row, so it stays
    /// reachable by release. Returns false, changing nothing, when the row is
    /// gone.
    pub(crate) fn recover(
        &self,
        exchange: &Exchange,
        resource: &str,
        server_id: Option<String>,
        expires_at: String,
    ) -> bool {
        exchange.check(resource);
        let mut state = self.state();
        if !state.rows.contains_key(resource) {
            return false;
        }
        let generation = state.generation();
        let mut owed = Vec::new();
        {
            let row = state.rows.get(resource).expect("checked above");
            for lease in row.leases.values() {
                if state.lease_live(lease)
                    && let Some(sink) = state.sink(lease.instance)
                {
                    let scopes = {
                        let control = sink.scopes();
                        lease
                            .scopes
                            .iter()
                            .filter(|scope| !control.withdrawn.contains(*scope))
                            .cloned()
                            .collect::<Vec<_>>()
                    };
                    owed.push((sink, scopes));
                }
            }
        }
        let row = state.rows.get_mut(resource).expect("checked above");
        if let Some(server_id) = server_id {
            row.server_id = server_id;
        }
        row.generation = generation;
        row.expires_at = expires_at;
        row.warned_unparseable_expiry = false;
        row.terminated = false;
        drop(state);
        for (sink, scopes) in owed {
            for scope in scopes {
                sink.push(InstanceEvent::Gap(scope));
            }
            sink.poke();
        }
        true
    }

    /// A renewal recreate's replacement create answered with `server_id`:
    /// install it or dispose of it, decided in ONE state-lock step under the
    /// row's lifecycle lock. `None` means installed: some live lease holds the
    /// row, and every live holder captured in this step is owed a gap. A
    /// `Some` ticket means nobody holds it live any more: the row is pointed
    /// at the new id with every lease condemned, and its DELETE claimed in the
    /// ledger for the caller to start after dropping the lock.
    ///
    /// One step, so a scope restoration (which takes the state lock but not
    /// the lifecycle lock) either lands first and gets the replacement with
    /// its gap, or lands after and finds a condemned lease, so it reacquires
    /// coverage the way it does after any ledger DELETE rather than reviving
    /// a lease onto an id whose DELETE may already have taken effect. A
    /// failed DELETE leaves an all-condemned row: debt the open account's
    /// sweeper, the next subscribe of the resource and close all see.
    ///
    /// A row that vanished meanwhile (unreachable today: removing it needs a
    /// ledger claim, which condemns the leases `still_due` read) is recorded
    /// again as a zero-lease row, so the id stays visible to the next
    /// subscribe's plan rather than hidden as bare debt it would create
    /// beside.
    pub(crate) fn commit_recreate(
        self: &Arc<Self>,
        exchange: &Exchange,
        resource: &str,
        server_id: String,
        expires_at: String,
    ) -> Option<DeleteTicket> {
        exchange.check(resource);
        let mut state = self.state();
        let generation = state.generation();
        let mut owed = Vec::new();
        if let Some(row) = state.rows.get(resource) {
            for lease in row.leases.values() {
                if state.lease_live(lease)
                    && let Some(sink) = state.sink(lease.instance)
                {
                    let scopes = {
                        let control = sink.scopes();
                        lease
                            .scopes
                            .iter()
                            .filter(|scope| !control.withdrawn.contains(*scope))
                            .cloned()
                            .collect::<Vec<_>>()
                    };
                    owed.push((sink, scopes));
                }
            }
        }
        let row = state
            .rows
            .entry(resource.to_string())
            .or_insert_with(|| Row {
                server_id: String::new(),
                generation,
                expires_at: String::new(),
                warned_unparseable_expiry: false,
                terminated: false,
                leases: HashMap::new(),
            });
        row.server_id.clone_from(&server_id);
        row.generation = generation;
        row.expires_at = expires_at;
        row.warned_unparseable_expiry = false;
        row.terminated = false;
        if owed.is_empty() {
            Self::condemn_all(row);
            return Some(self.ticket(
                &mut state,
                &server_id,
                DeleteTarget::Row(resource.to_string()),
            ));
        }
        drop(state);
        for (sink, scopes) in owed {
            for scope in scopes {
                sink.push(InstanceEvent::Gap(scope));
            }
            sink.poke();
        }
        None
    }

    /// Commit one subscribe's leases in one step, or refuse them all (false)
    /// once `close()`'s walk has retired the instance: decided under the
    /// store-state lock the walk enumerates under, so a committed lease is
    /// always one the walk sees. A row recovered for this subscribe owes the
    /// new lease a gap too.
    pub(crate) fn commit_leases(
        &self,
        exchange: &Exchange,
        sink: &InstanceSink,
        handle: &SubscriptionHandle,
        leases: Vec<(String, Vec<CursorScope>, bool)>,
    ) -> bool {
        for (resource, _, _) in &leases {
            exchange.check(resource);
        }
        let mut state = self.state();
        let mut control = sink.scopes();
        if control.retired {
            return false;
        }
        for (resource, scopes, recovered) in leases {
            control
                .intents
                .entry(handle.clone())
                .or_default()
                .insert(resource.clone(), scopes.clone());
            let Some(row) = state.rows.get_mut(&resource) else {
                continue;
            };
            if recovered {
                for scope in &scopes {
                    sink.push(InstanceEvent::Gap(scope.clone()));
                }
            }
            row.leases.insert(
                handle.clone(),
                Lease {
                    instance: sink.id,
                    scopes,
                    condemned: false,
                },
            );
        }
        drop(control);
        drop(state);
        sink.poke();
        true
    }

    pub(super) fn lease(
        &self,
        exchange: &Exchange,
        resource: &str,
        handle: &SubscriptionHandle,
    ) -> Option<Lease> {
        exchange.check(resource);
        self.state().rows.get(resource)?.leases.get(handle).cloned()
    }

    /// A withdrawal pass's install of `handle`'s lease on `resource` with
    /// `scopes`, decided under the store-state lock: refused (false) once
    /// the instance is retired (see `ScopeControl::retired`), when a scope
    /// change superseded the pass's `revision`, or when the handle's wanted
    /// scopes on the resource are no longer exactly `scopes` (a release
    /// revoked the intent, or a mask change landed while the pass worked).
    /// The sink's scope lock is taken after the state lock, like every other
    /// reader, and held through the insert.
    pub(super) fn set_live_scopes(
        &self,
        exchange: &Exchange,
        sink: &InstanceSink,
        handle: &SubscriptionHandle,
        resource: &str,
        scopes: Vec<CursorScope>,
        revision: u64,
    ) -> bool {
        exchange.check(resource);
        let mut state = self.state();
        // The scope guard is held through the insert: the revision can move
        // without the store lock (`refresh_withdrawn_revision`), so only the
        // sink's own lock makes check and install one step.
        let control = sink.scopes();
        let wanted: Option<Vec<CursorScope>> = control.intents.get(handle).and_then(|intent| {
            intent.get(resource).map(|scopes| {
                scopes
                    .iter()
                    .filter(|scope| !control.withdrawn.contains(*scope))
                    .cloned()
                    .collect()
            })
        });
        if control.retired || control.revision != revision || wanted.as_ref() != Some(&scopes) {
            return false;
        }
        if let Some(row) = state.rows.get_mut(resource) {
            let previous = row.leases.insert(
                handle.clone(),
                Lease {
                    instance: sink.id,
                    scopes: scopes.clone(),
                    condemned: false,
                },
            );
            for scope in scopes {
                if previous
                    .as_ref()
                    .is_none_or(|lease| lease.condemned || !lease.scopes.contains(&scope))
                {
                    sink.push(InstanceEvent::Gap(scope));
                }
            }
        }
        drop(control);
        drop(state);
        sink.poke();
        true
    }

    pub(crate) fn server_id(&self, exchange: &Exchange, resource: &str) -> Option<String> {
        exchange.check(resource);
        self.state()
            .rows
            .get(resource)
            .map(|row| row.server_id.clone())
    }

    /// Every resource `handle` holds a lease on, condemned or not.
    #[cfg(test)]
    pub(crate) fn leased_by(&self, handle: &SubscriptionHandle) -> Vec<String> {
        self.state()
            .rows
            .iter()
            .filter(|(_, row)| row.leases.contains_key(handle))
            .map(|(resource, _)| resource.clone())
            .collect()
    }

    /// Phase one of a release, under the row's lifecycle lock and ONE state
    /// lock: if another live lease holds the row, only `handle`'s lease goes
    /// and `None` is returned. Otherwise every lease on the row is condemned
    /// and a ticket for its DELETE is returned.
    ///
    /// The DELETE then runs WITHOUT the lock (a release the engine may no
    /// longer be waiting for must not hold up other row work on it),
    /// so the row has to be unattachable while it is in flight. Condemning
    /// EVERY lease is what makes it so: the row reads `Unowned`, so a
    /// subscribe deletes and replaces it rather than attaching; renewal and
    /// the reconcile fast path both require a live, uncondemned lease. A
    /// sibling lease that is merely not live now (a withdrawn scope) is
    /// condemned too, as the row's removal on a successful DELETE would drop it anyway;
    /// its restoration reacquires a row with a gap. Scope-mask changes take
    /// this same state lock (`WebhookRegistry::set_scope_withdrawn`), so a
    /// restoration is ordered wholly before or after this decision; `abandon`
    /// runs under it too, so a caller whose own decision to release rests on
    /// the mask (a withdrawal pass) re-checks it there and backs out of a
    /// restoration that won.
    ///
    /// The DELETE is claimed in the store's DELETE ledger: a second release,
    /// close's walk, or a subscribe meeting a row whose DELETE is already in
    /// flight JOINS that attempt and gets its real verdict, rather than
    /// sending a redundant DELETE (which, serially in close's walk, spent
    /// budget other rows needed) or skipping with a success it cannot vouch
    /// for. A failed attempt clears its claim and leaves the condemned
    /// leases, so a later release or close makes a fresh one.
    ///
    /// `skip` names server ids the caller has already attempted in this
    /// pass (close's walk over two handles on one row): the lease is still
    /// condemned, but no second attempt is started for it.
    pub(crate) fn begin_release(
        self: &Arc<Self>,
        exchange: &Exchange,
        resource: &str,
        handle: &SubscriptionHandle,
        skip: &HashSet<String>,
        abandon: impl FnOnce() -> bool,
    ) -> Option<DeleteTicket> {
        exchange.check(resource);
        let mut state = self.state();
        self.begin_release_locked(&mut state, resource, handle, skip, abandon)
    }

    fn begin_release_locked(
        self: &Arc<Self>,
        state: &mut StoreState,
        resource: &str,
        handle: &SubscriptionHandle,
        skip: &HashSet<String>,
        abandon: impl FnOnce() -> bool,
    ) -> Option<DeleteTicket> {
        let shared = {
            let row = state.rows.get(resource)?;
            if !row.leases.contains_key(handle) {
                return None;
            }
            row.leases
                .iter()
                .any(|(other, lease)| other != handle && state.lease_live(lease))
        };
        if abandon() {
            return None;
        }
        let row = state.rows.get_mut(resource)?;
        if shared {
            row.leases.remove(handle);
            return None;
        }
        Self::condemn_all(row);
        let server_id = row.server_id.clone();
        if skip.contains(&server_id) {
            return None;
        }
        Some(self.ticket(state, &server_id, DeleteTarget::Row(resource.to_string())))
    }

    /// Phase one of `close()`'s sweep of a row nobody holds live: re-check,
    /// under the state lock, that no live lease and no lease of `closing`
    /// holds it, condemn every lease, and claim (or join) its DELETE.
    pub(crate) fn begin_sweep(
        self: &Arc<Self>,
        exchange: &Exchange,
        resource: &str,
        closing: InstanceId,
    ) -> Option<DeleteTicket> {
        exchange.check(resource);
        let mut state = self.state();
        let eligible = {
            let row = state.rows.get(resource)?;
            !state.row_has_live_lease(row)
                && !row.leases.values().any(|lease| lease.instance == closing)
        };
        if !eligible {
            return None;
        }
        let row = state.rows.get_mut(resource)?;
        Self::condemn_all(row);
        let server_id = row.server_id.clone();
        Some(self.ticket(
            &mut state,
            &server_id,
            DeleteTarget::Row(resource.to_string()),
        ))
    }

    /// A subscribe's prerequisite DELETE of a row nobody holds live: join the
    /// attempt already in flight on its id, or claim one. `None` when the row
    /// is no longer unowned (gone, or held live again).
    pub(crate) fn begin_prerequisite_delete(
        self: &Arc<Self>,
        exchange: &Exchange,
        resource: &str,
    ) -> Option<DeleteTicket> {
        exchange.check(resource);
        let mut state = self.state();
        let row = state.rows.get(resource)?;
        // A DELETE already in flight on the row's id is joined whatever the
        // row's liveness reads now: its answer may remove the row.
        let in_flight = state
            .deletes
            .get(&row.server_id)
            .is_some_and(|entry| entry.claim.is_some());
        if !in_flight && state.row_has_live_lease(row) {
            return None;
        }
        // Condemn every lease first, as a release does: a lease that is merely
        // not live (its scopes withdrawn) must not be restored onto a row
        // whose DELETE may have taken effect on Graph even if its answer was
        // lost. Its restoration then reacquires a row, with a gap.
        let row = state.rows.get_mut(resource)?;
        Self::condemn_all(row);
        let server_id = row.server_id.clone();
        Some(self.ticket(
            &mut state,
            &server_id,
            DeleteTarget::Row(resource.to_string()),
        ))
    }

    fn condemn_all(row: &mut Row) {
        for lease in row.leases.values_mut() {
            lease.condemned = true;
            lease.scopes.clear();
        }
    }

    /// Every resource a release of `handle` must lock: those it holds a lease
    /// on, and those any account of the factory keeps an intent for under it
    /// (a withdrawal pass may be re-acquiring one with no lease yet; a
    /// reopened account may release its predecessor's handle).
    pub(crate) fn release_set(&self, handle: &SubscriptionHandle) -> BTreeSet<String> {
        let state = self.state();
        Self::release_set_locked(&state, handle)
    }

    fn release_set_locked(state: &StoreState, handle: &SubscriptionHandle) -> BTreeSet<String> {
        let mut set: BTreeSet<String> = state
            .rows
            .iter()
            .filter(|(_, row)| row.leases.contains_key(handle))
            .map(|(resource, _)| resource.clone())
            .collect();
        for sink in state.instances.values().filter_map(Weak::upgrade) {
            if let Some(intent) = sink.scopes().intents.get(handle) {
                set.extend(intent.keys().cloned());
            }
        }
        set
    }

    /// Phase one of a handle release, in ONE state-lock acquisition: confirm
    /// the held locks still cover every resource the handle touches (`None`
    /// if the set grew: drop the locks and retry), revoke its intent on
    /// every account, and plan its DELETEs.
    ///
    /// A handle with no lease is either managed (an intent whose rows were
    /// all withdrawn: nothing to delete) or an orphan from an earlier
    /// process, whose `bare` ids (decoded from the handle) are claimed in the
    /// ledger unless a row in the store holds them, so a stale or forged
    /// handle cannot tear down a row another lease renews.
    pub(crate) fn plan_handle_release(
        self: &Arc<Self>,
        exchange: &Exchange,
        handle: &SubscriptionHandle,
        bare: Vec<String>,
        skip: &HashSet<String>,
    ) -> Option<Vec<DeleteTicket>> {
        let mut state = self.state();
        let needed = Self::release_set_locked(&state, handle);
        if !needed.iter().all(|resource| exchange.covers(resource)) {
            return None;
        }
        let mut managed = false;
        for sink in state.instances.values().filter_map(Weak::upgrade) {
            managed |= sink.scopes().intents.remove(handle).is_some();
        }
        let resources: Vec<String> = state
            .rows
            .iter()
            .filter(|(_, row)| row.leases.contains_key(handle))
            .map(|(resource, _)| resource.clone())
            .collect();
        if resources.is_empty() {
            if managed {
                return Some(Vec::new());
            }
            let tickets = bare
                .into_iter()
                .filter(|id| !skip.contains(id))
                .filter_map(|id| self.bare_ticket_locked(&mut state, &id))
                .collect();
            return Some(tickets);
        }
        Some(
            resources
                .into_iter()
                .filter_map(|resource| {
                    self.begin_release_locked(&mut state, &resource, handle, skip, || false)
                })
                .collect(),
        )
    }

    /// For close's walk, in ONE store-state step: retire `sink`'s instance
    /// (every later lease install of it is refused, see
    /// `ScopeControl::retired`), take its handles (those it leases through
    /// and those it keeps an intent for), revoke those handles' intents on
    /// every account, and enumerate what the walk visits: every resource one
    /// of the handles leases, and every row no live lease holds that this
    /// instance has no lease on (debt nobody else will release).
    ///
    /// One step is what makes the walk exact without waiting for the
    /// account's subscribe transactions and withdrawal passes: an install
    /// that took the state lock first is in this enumeration; one after it is
    /// refused. Handles are read here, not before, so a subscribe committing
    /// a new handle between a separate read and the retirement cannot slip
    /// past both. Scope locks are taken in short sections, each after the
    /// state lock, never two at once.
    pub(crate) fn retire_instance(&self, sink: &InstanceSink) -> WalkPlan {
        let state = self.state();
        let mut handles: HashSet<SubscriptionHandle> = {
            let mut control = sink.scopes();
            control.retired = true;
            control.intents.keys().cloned().collect()
        };
        handles.extend(
            state
                .rows
                .values()
                .flat_map(|row| row.leases.iter())
                .filter(|(_, lease)| lease.instance == sink.id)
                .map(|(handle, _)| handle.clone()),
        );
        for other in state.instances.values().filter_map(Weak::upgrade) {
            let mut control = other.scopes();
            for handle in &handles {
                control.intents.remove(handle);
            }
        }
        let own = state
            .rows
            .iter()
            .filter(|(_, row)| row.leases.keys().any(|handle| handles.contains(handle)))
            .map(|(resource, _)| resource.clone())
            .collect();
        let unowned = state
            .rows
            .iter()
            .filter(|(_, row)| {
                !state.row_has_live_lease(row)
                    && !row.leases.values().any(|lease| lease.instance == sink.id)
            })
            .map(|(resource, _)| resource.clone())
            .collect();
        let mut handles: Vec<SubscriptionHandle> = handles.into_iter().collect();
        handles.sort_by(|a, b| a.0.cmp(&b.0));
        WalkPlan {
            handles,
            own,
            unowned,
        }
    }

    /// A transaction that introduced `server_id` on `resource` (a create, or
    /// a recovery's replacement create) and is leaving without committing a
    /// lease on it: keep the row if some live lease holds it (a recovered
    /// row's other holders still want it), otherwise condemn it and claim
    /// (or join) its DELETE in the ledger. Re-decided under the state lock
    /// while the caller still holds the row's lifecycle lock; the caller
    /// starts the ticket only after dropping that lock.
    pub(crate) fn dispose_introduced(
        self: &Arc<Self>,
        exchange: &Exchange,
        resource: &str,
        server_id: &str,
    ) -> Option<DeleteTicket> {
        exchange.check(resource);
        let mut state = self.state();
        let row = state.rows.get(resource)?;
        if row.server_id != server_id || state.row_has_live_lease(row) {
            return None;
        }
        let row = state.rows.get_mut(resource)?;
        Self::condemn_all(row);
        Some(self.ticket(
            &mut state,
            server_id,
            DeleteTarget::Row(resource.to_string()),
        ))
    }

    /// Whether a row is pure cleanup debt an open account may sweep on its own
    /// timer: no DELETE in flight on its id, and every lease on it condemned
    /// (a failed release, rollback or disposal), or no lease at all (a
    /// rollback or disposal of a row nothing ever leased). A non-condemned
    /// lease, live or withdrawn, belongs to its holder's own pass; one of a
    /// dropped, unclosed account is left to close's walk. A zero-lease row
    /// that is still provisional is safe to test here only under its
    /// lifecycle lock, which its creator holds until it installs or disposes.
    fn is_sweepable_debt(state: &StoreState, row: &Row) -> bool {
        row.leases.values().all(|lease| lease.condemned)
            && state
                .deletes
                .get(&row.server_id)
                .is_none_or(|entry| entry.claim.is_none())
    }

    /// The resources holding sweepable debt, plus whether any bare id is
    /// waiting unclaimed: candidates only, re-decided under each row's lock.
    pub(crate) fn debt_candidates(&self) -> (Vec<String>, bool) {
        let state = self.state();
        let rows = state
            .rows
            .iter()
            .filter(|(_, row)| Self::is_sweepable_debt(&state, row))
            .map(|(resource, _)| resource.clone())
            .collect();
        let bare = state
            .deletes
            .values()
            .any(|entry| entry.target == DeleteTarget::Bare && entry.claim.is_none());
        (rows, bare)
    }

    /// A debt sweep's step on one row: re-decide sweepability under the row's
    /// lock, condemn every lease and claim the DELETE. `None` when the row is
    /// gone, held again, or its DELETE is already in flight (that attempt's
    /// settlement publishes any failure again).
    pub(crate) fn begin_debt_sweep(
        self: &Arc<Self>,
        exchange: &Exchange,
        resource: &str,
    ) -> Option<DeleteTicket> {
        exchange.check(resource);
        let mut state = self.state();
        let row = state.rows.get(resource)?;
        if !Self::is_sweepable_debt(&state, row) {
            return None;
        }
        let row = state.rows.get_mut(resource)?;
        Self::condemn_all(row);
        let server_id = row.server_id.clone();
        Some(self.ticket(
            &mut state,
            &server_id,
            DeleteTarget::Row(resource.to_string()),
        ))
    }

    /// Claim a DELETE for every bare id waiting unclaimed, in one state-lock
    /// step: an entry an earlier attempt already cleared is not turned back
    /// into work, and one in flight is left to its owner.
    pub(crate) fn unclaimed_bare_tickets(self: &Arc<Self>) -> Vec<DeleteTicket> {
        let mut state = self.state();
        let ids: Vec<String> = state
            .deletes
            .iter()
            .filter(|(_, entry)| entry.target == DeleteTarget::Bare && entry.claim.is_none())
            .map(|(id, _)| id.clone())
            .collect();
        ids.into_iter()
            .filter_map(|id| self.bare_ticket_locked(&mut state, &id))
            .collect()
    }

    /// A receiver of the debt signal (see the `debt` field).
    pub(crate) fn debt_signal(&self) -> watch::Receiver<u64> {
        self.debt.subscribe()
    }

    /// How long until the next debt pass may start. A schedule with no
    /// deadline starts one interval out: an immediate retry of a DELETE that
    /// just failed would most likely fail the same way. An armed deadline is
    /// kept, lapsed or not, until a pass consumes it (`begin_debt_pass`), so
    /// a wait interrupted at its due instant does not push the pass back.
    /// While a sibling's pass is in flight, wait a whole interval.
    pub(crate) fn debt_pass_wait(&self, now: tokio::time::Instant) -> std::time::Duration {
        let interval = super::renewal::RENEWAL_CHECK_INTERVAL;
        let mut state = self.state();
        let pacing = &mut state.debt_pass;
        if pacing.running {
            return interval;
        }
        pacing
            .next_at
            .get_or_insert(now + interval)
            .saturating_duration_since(now)
    }

    /// A scan found no debt: disarm the schedule, so debt that appears later
    /// waits a full interval from when it is first waited on rather than
    /// inheriting a deadline that lapsed while there was nothing to sweep.
    pub(crate) fn debt_cleared(&self) {
        let mut state = self.state();
        if !state.debt_pass.running {
            state.debt_pass.next_at = None;
        }
    }

    /// Start a debt pass if one is due and no sibling's is in flight,
    /// scheduling the next one an interval out in the same step.
    pub(crate) fn begin_debt_pass(
        self: &Arc<Self>,
        now: tokio::time::Instant,
    ) -> Option<DebtPassPermit> {
        let mut state = self.state();
        let pacing = &mut state.debt_pass;
        if pacing.running || pacing.next_at.is_some_and(|at| now < at) {
            return None;
        }
        pacing.running = true;
        pacing.next_at = Some(now + super::renewal::RENEWAL_CHECK_INTERVAL);
        Some(DebtPassPermit {
            store: Arc::clone(self),
        })
    }

    /// How a subscribe transaction will treat each of its resources, read in
    /// ONE state-lock step under the transaction's whole lock set. A row with
    /// a DELETE claim in flight on its id, or with no live lease, is `Debt`
    /// (it must be deleted first). Any other row is pinned with its server
    /// id: while the set is held nothing can condemn it or start its DELETE
    /// (both need its lifecycle lock), so it stays attachable for this
    /// transaction even if its last holder withdraws meanwhile.
    pub(crate) fn plan_rows(
        &self,
        exchange: &Exchange,
        resources: impl IntoIterator<Item = String>,
    ) -> Vec<(String, RowPlan)> {
        let state = self.state();
        resources
            .into_iter()
            .map(|resource| {
                exchange.check(&resource);
                let plan = match state.rows.get(&resource) {
                    None => RowPlan::Create,
                    Some(row)
                        if !state.row_has_live_lease(row)
                            || state
                                .deletes
                                .get(&row.server_id)
                                .is_some_and(|entry| entry.claim.is_some()) =>
                    {
                        RowPlan::Debt
                    }
                    Some(row) if row.terminated => RowPlan::Recover {
                        server_id: row.server_id.clone(),
                    },
                    Some(_) => RowPlan::Attach,
                };
                (resource, plan)
            })
            .collect()
    }

    fn bare_ticket_locked(
        self: &Arc<Self>,
        state: &mut StoreState,
        server_id: &str,
    ) -> Option<DeleteTicket> {
        if state.rows.values().any(|row| row.server_id == server_id) {
            return None;
        }
        Some(self.ticket(state, server_id, DeleteTarget::Bare))
    }

    /// Every bare id the ledger knows (pending debt or in flight), for
    /// close's walk to claim or join.
    pub(crate) fn bare_tickets(self: &Arc<Self>, skip: &HashSet<String>) -> Vec<DeleteTicket> {
        let mut state = self.state();
        let ids: Vec<String> = state
            .deletes
            .iter()
            .filter(|(id, entry)| entry.target == DeleteTarget::Bare && !skip.contains(*id))
            .map(|(id, _)| id.clone())
            .collect();
        ids.into_iter()
            .filter_map(|id| self.bare_ticket_locked(&mut state, &id))
            .collect()
    }

    /// The bare ids the ledger keeps as debt, for tests.
    #[cfg(test)]
    pub(crate) fn bare_debt_for_tests(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .state()
            .deletes
            .iter()
            .filter(|(_, entry)| entry.target == DeleteTarget::Bare)
            .map(|(id, _)| id.clone())
            .collect();
        ids.sort();
        ids
    }

    /// The rows this instance should renew: healthy, held live by one of its
    /// leases. Expiry is judged by `due`, so the threshold logic stays with
    /// the renewal session.
    pub(crate) fn renewable(
        &self,
        instance: InstanceId,
        mut due: impl FnMut(&mut Row) -> bool,
    ) -> Vec<DueRow> {
        let mut state = self.state();
        let wanted: Vec<String> = state
            .rows
            .iter()
            .filter(|(_, row)| {
                !row.terminated
                    && row
                        .leases
                        .values()
                        .any(|lease| lease.instance == instance && state.lease_live(lease))
            })
            .map(|(resource, _)| resource.clone())
            .collect();
        let mut out = Vec::new();
        for resource in wanted {
            let row = state.rows.get_mut(&resource).expect("collected above");
            if due(row) {
                out.push(DueRow {
                    resource,
                    server_id: row.server_id.clone(),
                    generation: row.generation,
                });
            }
        }
        out
    }

    /// Re-read a snapshotted row under its lock: same identity, still
    /// wanted by this instance, still healthy, and (by `due`) still due.
    pub(crate) fn still_due(
        &self,
        exchange: &Exchange,
        instance: InstanceId,
        snapshot: &DueRow,
        due: impl FnOnce(&mut Row) -> bool,
    ) -> bool {
        exchange.check(&snapshot.resource);
        let mut state = self.state();
        let wanted = state.rows.get(&snapshot.resource).is_some_and(|row| {
            row.server_id == snapshot.server_id
                && row.generation == snapshot.generation
                && !row.terminated
                && row
                    .leases
                    .values()
                    .any(|lease| lease.instance == instance && state.lease_live(lease))
        });
        wanted && state.rows.get_mut(&snapshot.resource).is_some_and(due)
    }

    /// Whether some live lease, of any instance, still holds the row.
    pub(crate) fn wanted(&self, exchange: &Exchange, resource: &str) -> bool {
        exchange.check(resource);
        let state = self.state();
        state
            .rows
            .get(resource)
            .is_some_and(|row| state.row_has_live_lease(row))
    }

    /// Whether the row still has the identity a recreate started from.
    pub(crate) fn unchanged(&self, exchange: &Exchange, snapshot: &DueRow) -> bool {
        exchange.check(&snapshot.resource);
        self.state()
            .rows
            .get(&snapshot.resource)
            .is_some_and(|row| {
                row.server_id == snapshot.server_id && row.generation == snapshot.generation
            })
    }

    pub(crate) fn renewed(&self, exchange: &Exchange, snapshot: &DueRow, expires_at: String) {
        exchange.check(&snapshot.resource);
        if let Some(row) = self.state().rows.get_mut(&snapshot.resource)
            && row.generation == snapshot.generation
        {
            row.expires_at = expires_at;
        }
    }

    /// Record a terminal verdict and owe it to every instance holding the
    /// row live, each of which attributes it to its own scopes at delivery.
    pub(crate) fn terminate(&self, exchange: &Exchange, snapshot: &DueRow, error: &AccountError) {
        exchange.check(&snapshot.resource);
        let mut state = self.state();
        let Some(row) = state.rows.get(&snapshot.resource) else {
            return;
        };
        if row.generation != snapshot.generation {
            return;
        }
        let sinks = state.live_instances(row);
        let generation = state.generation();
        let row = state
            .rows
            .get_mut(&snapshot.resource)
            .expect("checked above");
        row.terminated = true;
        row.generation = generation;
        drop(state);
        for sink in sinks {
            sink.push(InstanceEvent::Terminal {
                resource: snapshot.resource.clone(),
                generation,
                error: error.clone(),
            });
            sink.poke();
        }
    }

    /// This instance's live scopes on `resource` if the row is still at
    /// `generation`; `None` when the verdict is obsolete.
    pub(crate) fn terminal_scopes(
        &self,
        instance: InstanceId,
        resource: &str,
        generation: u64,
    ) -> Option<Vec<CursorScope>> {
        // One lock for the check and the read: a recovery between them would
        // attribute an obsolete verdict to the recovered row.
        let state = self.state();
        let row = state.rows.get(resource)?;
        if row.generation != generation {
            return None;
        }
        let scopes = Self::scopes_in(&state, row, instance);
        (!scopes.is_empty()).then_some(scopes)
    }

    /// This instance's live scopes on `resource`.
    pub(crate) fn scopes_of(&self, instance: InstanceId, resource: &str) -> Vec<CursorScope> {
        let state = self.state();
        state
            .rows
            .get(resource)
            .map_or_else(Vec::new, |row| Self::scopes_in(&state, row, instance))
    }

    /// The distinct union: two leases covering one scope still name one
    /// scope, so a failure stays attributed to it.
    fn scopes_in(state: &StoreState, row: &Row, instance: InstanceId) -> Vec<CursorScope> {
        let Some(sink) = state.sink(instance) else {
            return Vec::new();
        };
        let control = sink.scopes();
        let mut scopes: Vec<CursorScope> = Vec::new();
        for scope in row
            .leases
            .values()
            .filter(|lease| lease.instance == instance && !lease.condemned)
            .flat_map(|lease| lease.scopes.iter())
            .filter(|scope| !control.withdrawn.contains(*scope))
        {
            if !scopes.contains(scope) {
                scopes.push(scope.clone());
            }
        }
        scopes
    }

    fn any_row(&self, instance: InstanceId, terminated: bool) -> bool {
        let state = self.state();
        state.rows.values().any(|row| {
            row.terminated == terminated
                && row
                    .leases
                    .values()
                    .any(|lease| lease.instance == instance && state.lease_live(lease))
        })
    }

    #[cfg(test)]
    pub(crate) fn rows_for_tests(&self) -> BTreeMap<String, Row> {
        self.state().rows.clone()
    }

    #[cfg(test)]
    pub(crate) fn edit_for_tests(&self, edit: impl FnOnce(&mut BTreeMap<String, Row>)) {
        edit(&mut self.state().rows);
    }
}

/// One opened account's view: the shared store plus its own sink.
#[derive(Clone)]
pub(crate) struct WebhookRegistry {
    store: Arc<WebhookStore>,
    sink: Arc<InstanceSink>,
}

impl Default for WebhookRegistry {
    fn default() -> Self {
        Self::attached(Arc::default())
    }
}

impl WebhookRegistry {
    /// A new instance of `store`. Every account a factory opens is one.
    pub(crate) fn attached(store: Arc<WebhookStore>) -> Self {
        let sink = store.new_instance();
        Self { store, sink }
    }

    pub(crate) fn store(&self) -> &Arc<WebhookStore> {
        &self.store
    }

    pub(crate) fn instance(&self) -> InstanceId {
        self.sink.id
    }

    pub(crate) fn sink(&self) -> &InstanceSink {
        &self.sink
    }

    pub(super) fn topology(&self) -> watch::Receiver<u64> {
        self.sink.topology.subscribe()
    }

    pub(super) fn changed(&self) {
        self.sink.poke();
    }

    pub(super) fn pop_event(&self) -> Option<InstanceEvent> {
        self.sink
            .events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
    }

    /// Whether this instance holds a healthy row it must renew.
    pub(super) fn has_live(&self) -> bool {
        self.store.any_row(self.instance(), false)
    }

    /// Whether this instance holds a row that failed terminally.
    pub(super) fn has_terminated(&self) -> bool {
        self.store.any_row(self.instance(), true)
    }

    /// Claim the right to start this instance's debt sweeper: true once.
    pub(super) fn claim_debt_sweeper(&self) -> bool {
        !self.sink.debt_sweeper.swap(true, Ordering::SeqCst)
    }

    /// Give the claim back when the sweeper could not be started, so a
    /// later push action tries again.
    pub(super) fn unclaim_debt_sweeper(&self) {
        self.sink.debt_sweeper.store(false, Ordering::SeqCst);
    }

    pub(super) fn remember_runtime(&self) {
        let _ = self
            .sink
            .runtime
            .get_or_init(tokio::runtime::Handle::current);
    }

    pub(super) fn runtime(&self) -> Option<tokio::runtime::Handle> {
        self.sink
            .runtime
            .get()
            .cloned()
            .or_else(|| tokio::runtime::Handle::try_current().ok())
    }

    pub(super) fn set_scope_withdrawn(&self, scope: &CursorScope, withdrawn: bool) -> Option<u64> {
        // Store state before the sink's scopes, the order every reader of
        // lease liveness uses: a mask change is then ordered wholly before or
        // after a release's decide-and-condemn (`WebhookStore::begin_release`).
        let _state = self.store.state();
        let mut control = self.sink.scopes();
        let changed = if withdrawn {
            control.withdrawn.insert(scope.clone())
        } else {
            control.withdrawn.remove(scope)
        };
        if !changed {
            return None;
        }
        control.revision = control.revision.wrapping_add(1);
        self.sink.scope_revision.send_replace(control.revision);
        self.changed();
        Some(control.revision)
    }

    pub(super) fn refresh_withdrawn_revision(&self) -> Option<u64> {
        let mut control = self.sink.scopes();
        if control.withdrawn.is_empty() {
            return None;
        }
        control.revision = control.revision.wrapping_add(1);
        self.sink.scope_revision.send_replace(control.revision);
        Some(control.revision)
    }

    pub(super) fn scope_revision(&self) -> watch::Receiver<u64> {
        self.sink.scope_revision.subscribe()
    }

    pub(super) fn weak_sink(&self) -> Weak<InstanceSink> {
        Arc::downgrade(&self.sink)
    }

    pub(super) fn with_sink(store: Arc<WebhookStore>, sink: Arc<InstanceSink>) -> Self {
        Self { store, sink }
    }

    pub(super) fn is_current_revision(&self, revision: u64) -> bool {
        self.sink.scopes().revision == revision
    }

    pub(super) fn is_withdrawn(&self, scope: &CursorScope) -> bool {
        self.sink.scopes().withdrawn.contains(scope)
    }

    pub(super) fn scope_intents(&self) -> Vec<(SubscriptionHandle, String)> {
        self.sink
            .scopes()
            .intents
            .iter()
            .flat_map(|(handle, resources)| resources.keys().map(|r| (handle.clone(), r.clone())))
            .collect()
    }

    pub(super) fn wanted_scopes(
        &self,
        handle: &SubscriptionHandle,
        resource: &str,
    ) -> Option<Vec<CursorScope>> {
        let control = self.sink.scopes();
        Some(
            control
                .intents
                .get(handle)?
                .get(resource)?
                .iter()
                .filter(|scope| !control.withdrawn.contains(*scope))
                .cloned()
                .collect(),
        )
    }

    #[cfg(test)]
    pub(crate) fn events_for_tests(&self) -> usize {
        self.sink
            .events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Set only the retirement flag, leaving intents and revision as they
    /// are, so a test can isolate the install fence's retirement predicate.
    #[cfg(test)]
    pub(crate) fn mark_retired_for_tests(&self) {
        self.sink.scopes().retired = true;
    }

    /// The instance's current scope revision.
    #[cfg(test)]
    pub(crate) fn revision_for_tests(&self) -> u64 {
        self.sink.scopes().revision
    }

    /// Give a test row a live lease of this instance.
    #[cfg(test)]
    pub(crate) fn lease_for_tests(
        &self,
        handle: &SubscriptionHandle,
        resource: &str,
        server_id: &str,
        expires_at: &str,
        scopes: Vec<CursorScope>,
    ) {
        let instance = self.instance();
        self.sink
            .scopes()
            .intents
            .entry(handle.clone())
            .or_default()
            .insert(resource.to_owned(), scopes.clone());
        self.store.edit_for_tests(|rows| {
            let row = rows.entry(resource.to_string()).or_insert_with(|| Row {
                server_id: server_id.to_string(),
                generation: 0,
                expires_at: expires_at.to_string(),
                warned_unparseable_expiry: false,
                terminated: false,
                leases: HashMap::new(),
            });
            row.leases.insert(
                handle.clone(),
                Lease {
                    instance,
                    scopes,
                    condemned: false,
                },
            );
        });
        self.changed();
    }
}

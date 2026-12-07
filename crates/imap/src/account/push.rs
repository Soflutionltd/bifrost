use super::error::rejected_scope_error;
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use bifrost_types::{
    AccountError, AccountFuture, AccountOperation, AccountStream, BatchOutcomeBuilder, CursorScope,
    HintPayload, InvalidationHint, PushSource, SubmissionIndex, SubscriptionHandle,
};
use tokio_util::sync::CancellationToken;

use crate::account::error::ImapErrorContext;
use crate::connection::IdleEvent;
use crate::connection::typed_event::TypedEvent;

use super::{ImapAccount, account_error_with, folder_scope};

struct PushScopes {
    by_handle: HashMap<String, HashSet<CursorScope>>,
    version: u64,
    exclusions: HashMap<String, AssignmentStamp>,
    /// Folders bifrost-sync quarantined (`push_withdraw_scope`), by account
    /// id. They leave lane assignment and the `NOTIFY SET` list but stay in
    /// `by_handle`, so admission keeps their slot reserved: a restore then
    /// returns the folder to push without evicting a folder admitted since.
    withdrawn: HashSet<String>,
    /// Bumped by every withdraw and restore. A SELECT or NOTIFY refusal is
    /// acted on only if no transition happened since its attempt read the
    /// assignment, so a failure from before a restore can neither re-exclude
    /// the folder nor re-quarantine its freshly installed cursor. Kept apart
    /// from `version` so a transition does not discard sibling exclusions.
    transitions: u64,
}

/// What a lane's attempt observed of the subscription set when it chose its
/// folder or built its `NOTIFY SET` list.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AssignmentStamp {
    version: u64,
    transitions: u64,
}

impl PushScopes {
    fn stamp(&self) -> AssignmentStamp {
        AssignmentStamp {
            version: self.version,
            transitions: self.transitions,
        }
    }

    /// Every subscribed folder a lane may watch: the admission ledger minus
    /// what bifrost-sync withdrew or this subscription version refused.
    fn watched_folders(&self) -> Vec<crate::types::MailboxName> {
        let mut folders = subscribed_idle_folders(&self.by_handle);
        folders.retain(|folder| {
            let id = folder.account_id();
            !self.withdrawn.contains(&id)
                && !self
                    .exclusions
                    .get(&id)
                    .is_some_and(|stamp| stamp.version == self.version)
        });
        folders
    }
}

pub(crate) struct PushState {
    scopes: Mutex<PushScopes>,
    supports_notify: bool,
    push_capacity: usize,
    push_slots: std::sync::Arc<tokio::sync::Semaphore>,
    assignment: tokio::sync::watch::Sender<u64>,
    leases: Vec<bifrost_types::LaneLease>,
}
impl PushState {
    pub(crate) fn new(supports_notify: bool, push_capacity: usize) -> Self {
        let lanes = if push_capacity == 0 {
            0
        } else if supports_notify {
            1
        } else {
            push_capacity
        };
        Self {
            scopes: Mutex::new(PushScopes {
                by_handle: HashMap::new(),
                version: 0,
                exclusions: HashMap::new(),
                withdrawn: HashSet::new(),
                transitions: 0,
            }),
            supports_notify,
            push_capacity,
            push_slots: std::sync::Arc::new(tokio::sync::Semaphore::new(push_capacity)),
            assignment: tokio::sync::watch::Sender::new(0),
            leases: (0..lanes)
                .map(|_| bifrost_types::LaneLease::new())
                .collect(),
        }
    }
    #[cfg(test)]
    pub(crate) fn available_push_slots(&self) -> usize {
        self.push_slots.available_permits()
    }
    fn bump_generation(&self) {
        self.assignment.send_modify(|n| *n = n.wrapping_add(1));
    }
}

pub(crate) fn push_lanes(account: &ImapAccount) -> Vec<bifrost_types::PushLaneSpec> {
    account
        .push
        .leases
        .iter()
        .enumerate()
        .map(|(n, _)| bifrost_types::PushLaneSpec {
            lane: bifrost_types::PushLane(u16::try_from(n).expect("push lane index")),
            kind: bifrost_types::PushLaneKind::Connection,
            backoff: bifrost_types::BackoffPolicy::new(
                std::time::Duration::from_secs(5),
                std::time::Duration::from_secs(300),
                false,
            ),
        })
        .collect()
}

pub(crate) fn push_subscribe(
    account: ImapAccount,
    scopes: Vec<CursorScope>,
) -> AccountFuture<Result<bifrost_types::PushSubscription, AccountError>> {
    Box::pin(async move {
        // An empty request covers nothing and is the caller's mistake, the
        // one `Err` the trait reserves for it (Graph and JMAP answer alike).
        if scopes.is_empty() {
            return Err(super::error::malformed(
                "push_subscribe called with no scopes",
                AccountOperation::PushSubscribe,
            ));
        }
        // Batch item ids are submission positions, per the cross-crate
        // contract in `reference/error-model.md`.
        let expected: Vec<_> = (0..scopes.len()).map(SubmissionIndex).collect();
        let mut outcomes = BatchOutcomeBuilder::new();
        let (subscription, inserted) = {
            let mut subscriptions = account
                .push
                .scopes
                .lock()
                .expect("push scopes lock poisoned");
            // Admission runs against the folders this account already
            // pushes, under the same lock the insert takes, so two
            // concurrent subscribes cannot both admit the last free slot.
            let mut covered: HashSet<String> = subscribed_idle_folders(&subscriptions.by_handle)
                .into_iter()
                .map(|folder| folder.account_id())
                .collect();
            let mut accepted = HashSet::new();
            for (item, scope) in expected.iter().copied().zip(scopes.iter().cloned()) {
                let CursorScope::Folder(folder) = &scope else {
                    outcomes.push_failed(item, unsupported_push_scope_error());
                    continue;
                };
                // A composed DAV collection scope is a syntactically valid
                // mailbox NAME but names no mailbox. Admitting it would
                // report the collection as pushed (a misreport bifrost-sync
                // trusts) and burn a budget slot on a folder no IDLE worker
                // can ever SELECT. The DAV sub-accounts have no push lane,
                // so the honest per-item answer is the same refusal a typed
                // DAV scope has always received; the collection keeps
                // polling.
                if account.dav_scopes.owner(folder).is_some() {
                    outcomes.push_failed(item, unsupported_push_scope_error());
                    continue;
                }
                // Admission must accept exactly what the worker assignment
                // can watch: `subscribed_idle_folders` parses each stored
                // scope through `MailboxName::new`, which rejects NUL/CR/LF.
                // Admitting such a name would report it succeeded and burn a
                // budget slot on a folder no worker can ever SELECT.
                if crate::types::MailboxName::from_account_id(&folder.0).is_err() {
                    outcomes.push_failed(item, invalid_folder_name_error());
                    continue;
                }
                // Zero push capacity (`pool_cap = 1`) refuses everything.
                // Otherwise NOTIFY folds every folder onto one session, and
                // a folder already covered costs no new session either; only
                // a new distinct folder consumes a slot. A refusal is per
                // scope and never fails a sibling.
                let admitted = account.push.push_capacity > 0
                    && (account.push.supports_notify
                        || covered.contains(&folder.0)
                        || covered.len() < account.push.push_capacity);
                // Accepted residual, not an open defect: on a NOTIFY server
                // this `Succeeded` is settled here, before the first dial,
                // and the whole scope list rides on a `NOTIFY SET` that the
                // server can still reject at runtime. When it does, coverage
                // collapses to the one SELECTed mailbox while these outcomes
                // already said "pushed", and nothing can take them back -
                // `BatchOutcome` is returned by value from this call and the
                // `Account` push surface has no per-scope demotion event.
                // Retracting it would need a new event on that shared
                // `bifrost-types` surface (a decision no consumer has asked
                // for), so the collapse is instead degraded rather than
                // silenced: see `signal_notify_coverage_loss` below, which
                // emits an account-wide coarse invalidation on every round
                // whose registration did not take. Re-raise only with a
                // consumer that needs the demotion typed.
                if admitted {
                    covered.insert(folder.0.clone());
                    accepted.insert(scope.clone());
                    outcomes.push_succeeded(item, scope);
                } else {
                    outcomes.push_failed(item, idle_budget_error());
                }
            }
            // Everything fallible - closing the ledger, drawing the handle,
            // building the answer - happens BEFORE the insert, so an `Err`
            // always means nothing was committed: an insert ahead of a
            // failure would leave a watch the caller holds no handle for. It
            // all stays inside this lock interval, so admission and insert
            // still see the same subscription set.
            let outcomes = outcomes.finalize(&expected).map_err(|error| {
                account_error_with(
                    crate::Error::Internal {
                        kind: crate::error::InternalFailure::Invariant(error.to_string()),
                        mid_exchange: None,
                    },
                    ImapErrorContext::operation(AccountOperation::PushSubscribe),
                )
            })?;
            // No handle when nothing was accepted: a handle bifrost-sync
            // records would claim coverage this account is not providing, and
            // there is nothing for the matching unsubscribe to tear down. Nor
            // is one drawn, so an entropy failure cannot turn a deterministic
            // all-refused answer into an `Err`.
            let handle = if accepted.is_empty() {
                None
            } else {
                Some(new_push_handle()?)
            };
            let subscription = bifrost_types::PushSubscription::new(handle.clone(), outcomes)
                .map_err(|failure| {
                    account_error_with(
                        crate::Error::Internal {
                            kind: crate::error::InternalFailure::Invariant(format!(
                                "IMAP push subscription invariant failed: {failure}"
                            )),
                            mid_exchange: None,
                        },
                        ImapErrorContext::operation(AccountOperation::PushSubscribe),
                    )
                })?;
            if let Some(handle) = &handle {
                subscriptions.by_handle.insert(handle.0.clone(), accepted);
                subscriptions.version = subscriptions.version.wrapping_add(1);
            }
            (subscription, handle.is_some())
        };
        // Only an accepted scope changes the subscription set. A bump for an
        // all-refused subscribe would wake every live worker to re-choose an
        // unchanged assignment, cancelling its IDLE round for nothing.
        if inserted {
            account.push.bump_generation();
        }
        Ok(subscription)
    })
}

/// A push handle no other account instance can have minted:
/// `imap-idle-<32 hex digits>`, 128 random bits.
///
/// The handle is a key into this instance's in-memory subscription map, and
/// `bifrost-sync` retries an orphaned handle's `push_unsubscribe` against
/// whichever instance of the account is current, which after a reopen is a
/// newer one. A per-instance counter restarted at 1 on every instance, so the
/// replacement had often minted the very same string, and the stale retry
/// removed the replacement's live watch while the engine still held it as
/// registered: the user's folder silently stopped pushing. Random handles
/// make that retry what it is meant to be, a no-op on an instance that never
/// issued it. A failing entropy source is a persistent host fault, the same
/// `Internal` runtime failure the SCRAM nonce reports, never a retry.
fn new_push_handle() -> Result<SubscriptionHandle, AccountError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| {
        account_error_with(
            crate::Error::Internal {
                kind: crate::error::InternalFailure::Runtime(format!(
                    "push handle entropy source failed: {error}"
                )),
                mid_exchange: None,
            },
            ImapErrorContext::operation(AccountOperation::PushSubscribe),
        )
    })?;
    let token: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    Ok(SubscriptionHandle(format!("imap-idle-{token}")))
}

/// IMAP push is folder-granular: IDLE and `NOTIFY SET` both name mailboxes,
/// so an account-wide or other non-folder scope has nothing to register.
fn unsupported_push_scope_error() -> AccountError {
    rejected_scope_error("IMAP push covers folder scopes only")
}

/// The account has filled its push capacity with distinct folders, and the
/// server has no NOTIFY to fold another one onto an existing session. The
/// scope is refused rather than silently dropped, so bifrost-sync keeps it in
/// the polling lane instead of believing it is pushed.
fn idle_budget_error() -> AccountError {
    rejected_scope_error(
        "IMAP push session budget exhausted within pool_cap; folder remains poll-only",
    )
}

/// The scope names a folder that is not a sendable IMAP mailbox name
/// (`MailboxName::new` rejects NUL, CR, and LF). No IDLE worker could ever
/// SELECT it, so admitting it would misreport it as pushed while burning a
/// budget slot on nothing.
fn invalid_folder_name_error() -> AccountError {
    rejected_scope_error("IMAP push scope names an invalid mailbox name")
}

pub(crate) fn push_unsubscribe(
    account: ImapAccount,
    handle: SubscriptionHandle,
) -> AccountFuture<Result<(), AccountError>> {
    Box::pin(async move {
        let removed = {
            let mut scopes = account
                .push
                .scopes
                .lock()
                .expect("push scopes lock poisoned");
            let removed = scopes.by_handle.remove(&handle.0).is_some();
            if removed {
                scopes.version = scopes.version.wrapping_add(1);
            }
            removed
        };
        if removed {
            // Wake every live session to re-choose its assignment. Sessions
            // are engine-driven and lane-leased, so an unsubscribe followed
            // by a subscribe only re-chooses; it can never start a second
            // session on a lane or leave none.
            account.push.bump_generation();
        }
        Ok(())
    })
}

/// The capacity phase of a worker's session: a push slot, then a fresh pool
/// session. The slot is handed to the pool as an extra, so it lives in the
/// new driver's exit slot and comes back only when that transport is gone -
/// a retired session's LOGOUT tail keeps holding it. `waited()` covers a
/// wait in either step.
async fn reserve_push_session(
    account: &ImapAccount,
) -> Result<super::pool::FreshReservation, crate::Error> {
    let slots = std::sync::Arc::clone(&account.push.push_slots);
    let (slot, waited) = match std::sync::Arc::clone(&slots).try_acquire_owned() {
        Ok(slot) => (slot, false),
        Err(tokio::sync::TryAcquireError::Closed) => return Err(crate::Error::closed()),
        Err(tokio::sync::TryAcquireError::NoPermits) => (
            slots
                .acquire_owned()
                .await
                .map_err(|_| crate::Error::closed())?,
            true,
        ),
    };
    Ok(account
        .pool
        .reserve_push(slot)
        .await?
        .with_prior_wait(waited))
}

fn classify(error: crate::Error, folder: &crate::types::MailboxName) -> AccountError {
    account_error_with(
        error,
        ImapErrorContext::operation(AccountOperation::PushStream).with_folder_scope(folder),
    )
}

/// Exclude `folder` from lane assignment after a quarantining refusal.
/// Returns whether the refusal is still current: `false` means a withdraw,
/// restore or subscription change happened since the attempt read `stamp`,
/// so the caller must not forward the refusal as a recovery directive either.
fn exclude(
    account: &ImapAccount,
    folder: &crate::types::MailboxName,
    stamp: AssignmentStamp,
) -> bool {
    let mut scopes = account
        .push
        .scopes
        .lock()
        .expect("push scopes lock poisoned");
    let current = scopes.stamp() == stamp;
    if current {
        scopes.exclusions.insert(folder.account_id(), stamp);
    }
    drop(scopes);
    account.push.bump_generation();
    current
}

/// Whether a refusal `exclude` accepted under `stamp` still describes the
/// folder when it is about to be reported. A NOTIFY refusal naming several
/// folders is validated once and yielded one at a time, and the engine may act
/// on one before pulling the next: a quarantine and re-establishment landing in
/// between restored the folder (clearing its exclusion), and a withdrawal
/// already quarantined it. Either way the refusal is not reported, so it can
/// neither quarantine the fresh cursor nor quarantine the scope twice; a
/// revocation that still holds is reported by the folder's own next poll.
fn still_excluded(
    account: &ImapAccount,
    folder: &crate::types::MailboxName,
    stamp: AssignmentStamp,
) -> bool {
    let scopes = account
        .push
        .scopes
        .lock()
        .expect("push scopes lock poisoned");
    let id = folder.account_id();
    scopes.version == stamp.version
        && scopes.exclusions.get(&id) == Some(&stamp)
        && !scopes.withdrawn.contains(&id)
}

/// See [`bifrost_types::Account::push_withdraw_scope`]. Only folder scopes
/// are ever admitted, so any other scope has nothing to withdraw.
pub(crate) fn push_withdraw_scope(account: &ImapAccount, scope: &CursorScope) {
    let CursorScope::Folder(folder) = scope else {
        return;
    };
    let mut scopes = account
        .push
        .scopes
        .lock()
        .expect("push scopes lock poisoned");
    if !scopes.withdrawn.insert(folder.0.clone()) {
        return;
    }
    scopes.transitions = scopes.transitions.wrapping_add(1);
    drop(scopes);
    account.push.bump_generation();
}

/// See [`bifrost_types::Account::push_restore_scope`]. The folder's own
/// exclusion goes too: a restore means bifrost-sync installed a live cursor
/// for it again. Outlook users expect push to return after a restart, including
/// when the old refusal was queued and never got to quarantine the folder.
pub(crate) fn push_restore_scope(account: &ImapAccount, scope: &CursorScope) {
    let CursorScope::Folder(folder) = scope else {
        return;
    };
    let mut scopes = account
        .push
        .scopes
        .lock()
        .expect("push scopes lock poisoned");
    let withdrawn = scopes.withdrawn.remove(&folder.0);
    let excluded = scopes.exclusions.remove(&folder.0).is_some();
    // Fence a refusal whose assignment predates the restored cursor, even
    // if that refusal has not yet made it into the exclusions map.
    scopes.transitions = scopes.transitions.wrapping_add(1);
    drop(scopes);
    if withdrawn || excluded {
        account.push.bump_generation();
    }
}

fn select_excludes(error: &AccountError, folder: &crate::types::MailboxName) -> bool {
    error.recovery().is_terminal()
        || matches!(error.recovery(), bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::DisableScope(scope)) if *scope == folder_scope(folder))
}

/// Classify a failed NOTIFY SET through the shared folder-error rule (the
/// registry owner comes from the caller) and decide whether it degrades to a
/// warning that keeps selected-mailbox IDLE coverage.
fn notify_failure(
    error: crate::Error,
    target: Option<(
        &crate::types::MailboxName,
        Option<&bifrost_types::PrincipalId>,
    )>,
) -> (AccountError, bool) {
    let refused = matches!(
        error,
        crate::Error::ServerStatus(crate::error::ServerStatus::No { .. })
            | crate::Error::ServerStatus(crate::error::ServerStatus::Bad { .. })
    );
    let ctx = ImapErrorContext::operation(AccountOperation::PushStream);
    let error = match target {
        Some((folder, owner)) => super::error::folder_error(error, folder, owner, ctx),
        None => super::account_error_with(error, ctx),
    };
    notify_classified_failure(error, refused)
}

fn notify_classified_failure(error: AccountError, refused: bool) -> (AccountError, bool) {
    let degrade = refused
        && error.recovery().is_terminal()
        && matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Request(_)
                | bifrost_types::AccountErrorKind::Unsupported(_)
                | bifrost_types::AccountErrorKind::Server(
                    bifrost_types::ServerErrorKind::Error { .. }
                )
        );
    (error, degrade)
}

pub(crate) fn push_stream(
    account: ImapAccount,
    lane: bifrost_types::PushLane,
    stop: bifrost_types::SessionStop,
    gate: bifrost_types::PushGate,
) -> AccountStream<bifrost_types::PushSessionEvent> {
    use bifrost_types::{PushScopeObservation, PushSessionEnd as End, PushSessionEvent as E};
    let Some(lease) = account.push.leases.get(usize::from(lane.0)).cloned() else {
        let error = bifrost_types::push_lane_contract_error(
            bifrost_types::Protocol::Imap,
            lane,
            "not a lane of this account",
        );
        return Box::pin(futures::stream::iter([E::Failed(error)]));
    };
    // The lease frees the lane before the terminal item, so a consumer that
    // keeps this stream while opening the replacement is not refused. Every
    // terminal path below has already logged out or dropped its connection.
    bifrost_types::leased_push_session(lease, bifrost_types::Protocol::Imap, lane, move || {
        Box::pin(async_stream::stream! {
            let slot = usize::from(lane.0);
            let mut assignment = account.push.assignment.subscribe();
            'assignment: loop {
                assignment.borrow_and_update();
                let Some((mut folder, _)) = choose_assignment(&account, slot) else {
                    tokio::select! { () = stop.stopped() => break, () = account.shutdown.cancelled() => break, _ = assignment.changed() => {} }
                    continue;
                };
                // A pending dial may be reassigned. Snapshot before reservation so
                // even that target uses the incarnation from admission, and a
                // folder absent here cannot gain observations from this session.
                let entries: std::collections::HashMap<_, _> = account.folders.entries().into_iter()
                    .map(|entry| (entry.name.clone(), entry)).collect();
                let retained = |name: &crate::types::MailboxName| super::FolderWalk {
                    name: name.clone(), entry: entries.get(name).cloned(), modseq_cache: true,
                };
                let mut walk = retained(&folder);
                let reservation = reserve_push_session(&account);
                tokio::pin!(reservation);
                let reserved = loop {
                    tokio::select! {
                        biased;
                        () = stop.stopped() => break 'assignment,
                        () = account.shutdown.cancelled() => break 'assignment,
                        _ = assignment.changed() => {
                            match choose_assignment(&account, slot) { Some((current, _)) => { folder = current; walk = retained(&folder); }, None => continue 'assignment }
                        }
                        result = &mut reservation => break result,
                    }
                };
                let waited = reserved.as_ref().is_ok_and(super::pool::FreshReservation::waited);
                let dialed = match reserved {
                    Ok(reserved) => tokio::select! { () = stop.stopped() => break, () = account.shutdown.cancelled() => break, result = reserved.dial() => result },
                    Err(e) => Err(e),
                };
                let conn = match dialed { Ok(conn) => conn, Err(e) => { yield E::Failed(classify(e, &folder)); return; } };
                assignment.borrow_and_update();
                let Some((current, stamp)) = choose_assignment(&account, slot) else { drop(conn); continue; };
                if current != folder { walk = retained(&current); }
                let folder = current;
                let observation = walk.entry.as_ref().map(|entry| (entry, entry.begin_selection()));
                // Retain what the engine knew before SELECT. A folder restored
                // after we yield its refusal should keep its new cursor.
                let scope_observation = gate.observe_scope(&folder_scope(&folder));
                let selected = tokio::select! {
                    () = stop.stopped() => break,
                    () = account.shutdown.cancelled() => break,
                    result = conn.select(&folder, account.command_timeout()) => result,
                };
                let selected = match selected {
                    Ok(selected) => selected,
                    Err(e) => {
                        drop(conn);
                        let e = walk.error(e, ImapErrorContext::operation(AccountOperation::PushStream));
                        // A stale refusal only re-chooses: the next attempt
                        // reports the folder's current state instead.
                        if select_excludes(&e, &folder) {
                            if exclude(&account, &folder, stamp) {
                                yield PushScopeObservation::unit_failed(scope_observation, e);
                            }
                            yield E::Ended(End::Reconfigure);
                        } else {
                            yield E::Failed(e);
                        }
                        return;
                    }
                };
                if let Some((entry, sequence)) = observation {
                    entry.observe_selection(sequence, &selected);
                    entry.mark_seen();
                }
                let uidvalidity = selected.uid_validity;
                let mut first = true;
                let mut covered = Vec::new();
                let mut registered_others = false;
                loop {
                    // Stamped per round: one SELECTed connection re-IDLEs across
                    // topology changes, and a refusal of THIS list is judged
                    // against what the list was built from.
                    let (mut watched, notify_stamp) = { let scopes = account.push.scopes.lock().expect("push scopes lock poisoned"); (scopes.watched_folders(), scopes.stamp()) };
                    let mut observations = HashMap::new();
                    if account.push.supports_notify && conn.server_profile().supports_notify()
                        && watched.iter().any(|name| *name != folder)
                    {
                        let targets = std::iter::once(&folder)
                            .chain(watched.iter().filter(|name| **name != folder));
                        for name in targets {
                            if let Some(identity) = gate.observe_scope(&folder_scope(name)) {
                                observations.insert(name.clone(), identity);
                            }
                        }
                    }
                    let notify = tokio::select! { () = stop.stopped() => break 'assignment, () = account.shutdown.cancelled() => break 'assignment, result = register_notify(&conn, &folder, &watched, registered_others, account.push.supports_notify, account.command_timeout()) => result };
                    let (registered, denied) = match notify {
                        Ok(Some(registration)) => registration,
                        Ok(None) => {
                            // Outlook users need a refresh and a new registration
                            // when the server dropped changes during setup.
                            yield invalidated(HintPayload::Unknown);
                            drop(conn);
                            yield E::Ended(End::Lost);
                            return;
                        }
                        Err((error, named)) => {
                            // Evidence belongs to this NOTIFY list and the folder
                            // incarnations retained at admission. A bare refusal
                            // must never quarantine the unrelated SELECTed folder.
                            let mut failures = Vec::new();
                            if named.is_empty() {
                                failures.push((None, notify_failure(error, None)));
                            } else {
                                for target in &named {
                                    let owner = entries.get(target).and_then(|entry| entry.shared_owner.as_ref());
                                    failures.push((Some(target), notify_failure(error.clone(), Some((target, owner)))));
                                }
                            }
                            let mut excluded = Vec::new();
                            let mut reconfigure = false;
                            for (target, (error, degrade)) in failures {
                                if let Some(target) = target
                                    && matches!(error.recovery(), bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::DisableScope(scope)) if *scope == folder_scope(target))
                                {
                                    reconfigure = true;
                                    if exclude(&account, target, notify_stamp) {
                                        excluded.push((target.clone(), error));
                                    }
                                } else if error.recovery().is_retryable() || error.recovery().requires_reconciliation() {
                                    yield E::UnitFailed(error);
                                } else if degrade {
                                    yield E::Warning(bifrost_types::Warning::support_only(bifrost_types::WarningKind::NotifyRefused, format!("NOTIFY SET refused: {}", error.message_key())).with_error(error));
                                } else {
                                    drop(conn);
                                    yield E::Failed(error);
                                    return;
                                }
                            }
                            if reconfigure {
                                drop(conn);
                                // Rechecked per yield: the engine may act on one
                                // refusal before the next is pulled, so a
                                // quarantine and restore can land between two.
                                for (target, error) in excluded {
                                    if still_excluded(&account, &target, notify_stamp) {
                                        yield PushScopeObservation::unit_failed(observations.remove(&target), error);
                                    }
                                }
                                yield E::Ended(End::Reconfigure);
                                return;
                            }
                            (false, Vec::new())
                        }
                    };
                    if let Some(event) = signal_notify_coverage_loss(&account.push, registered) { yield event; }
                    // Tagged OK leaves the healthy portion active. Outlook users
                    // still need a scoped signal for each mailbox omitted from it.
                    for target in &denied {
                        let scope = folder_scope(target);
                        yield E::Warning(bifrost_types::Warning::support_only(
                            bifrost_types::WarningKind::NotifyRefused,
                            "NOTIFY SET reported a mailbox without access",
                        ).with_scope(bifrost_types::ErrorScope::Cursor(scope.clone())));
                        yield invalidated(HintPayload::SpecificCursorScope(scope));
                    }
                    registered_others = registered && watched.iter().any(|target| target != &folder);
                    watched.retain(|target| !denied.contains(target));
                    if !first && registered {
                        // Outlook users expect changes made before a new folder's
                        // NOTIFY acknowledgement to appear too. Invalidate only
                        // after registration closes that gap, never before it.
                        for added in watched.iter().filter(|f| *f != &folder && !covered.contains(*f)) {
                            yield invalidated(HintPayload::SpecificCursorScope(folder_scope(added)));
                        }
                    }
                    if first {
                        if waited {
                            for event in signal_coverage_established(&folder, &watched, registered) { yield event; }
                        }
                        yield E::Established;
                        first = false;
                    }
                    covered = if registered { watched } else { Vec::new() };
                    loop {
                        let (result, changed, stopped) = {
                        let round_cancel = CancellationToken::new();
                        let round = conn.idle(account.config.idle_timeout, account.command_timeout(), round_cancel.clone());
                        tokio::pin!(round);
                        tokio::select! {
                            result = &mut round => (result, false, false),
                            () = stop.stopped() => { round_cancel.cancel(); (round.await, false, true) },
                            () = account.shutdown.cancelled() => { round_cancel.cancel(); (round.await, false, true) },
                            _ = assignment.changed() => { round_cancel.cancel(); (round.await, true, false) },
                        }
                        };
                        if stopped {
                            let _ = tokio::time::timeout(account.command_timeout(), conn.logout()).await;
                            drop(conn);
                            yield E::Ended(End::Stopped); return;
                        }
                        let event = match result { Ok(event) => event, Err(e) => { drop(conn); yield E::Failed(walk.error(e, ImapErrorContext::operation(AccountOperation::PushStream))); return; } };
                        if absorb_idle_event(&account, &walk, uidvalidity, &event).is_err() { yield invalidated(HintPayload::Unknown); }
                        // RFC 5465: overflow clears NOTIFY. Invalidate all coverage
                        // and redial so the next session re-establishes registration.
                        // Outlook users expect updates outside the selected mailbox
                        // to resume rather than silently degrading to selected-only.
                        if matches!(&event, IdleEvent::Event(TypedEvent::NotificationOverflow { .. })) {
                            yield invalidated(HintPayload::Unknown);
                            drop(conn); yield E::Ended(End::Lost); return;
                        }
                        if let Some(end) = idle_event_ending(&event, &folder) { drop(conn); yield end; return; }
                        if changed {
                            assignment.borrow_and_update();
                            let chosen = choose_assignment(&account, slot);
                            if !matches!(resubscribe_action(&folder, chosen.as_ref().map(|(f, _)| f)), ResubscribeAction::Reidle) {
                                drop(conn); yield signal_idle_interrupt_loss(); yield E::Ended(End::Reconfigure); return;
                            }
                            if let Some(event) = map_idle_event(event, &folder) { yield event; }
                            break;
                        }
                        yield E::Healthy;
                        if let Some(event) = map_idle_event(event, &folder) { yield event; }
                    }
                }
            }
            yield E::Ended(End::Stopped);
        })
    })
}

/// What an IDLE round cancelled by a subscription change does next.
#[derive(Debug, PartialEq, Eq)]
enum ResubscribeAction {
    /// The new scope set assigns this slot the same mailbox: keep the
    /// connection and issue another IDLE on it.
    Reidle,
    /// A different mailbox, or none at all: release the connection and let
    /// the outer loop re-dial for the new assignment.
    Redial,
}

/// A subscribe/unsubscribe cancels the in-flight IDLE round so the folder
/// choice can be re-evaluated - but re-evaluating it very often yields the
/// same mailbox (subscribing a SECOND folder does not move slot 0). Dialing
/// a brand-new session for the assignment this connection already serves
/// costs a full connect+auth+SELECT on every subscription change, which is
/// exactly what providers enforcing per-user connection rate limits punish,
/// and it forces a coarse `Unknown` invalidation for a window a same-folder
/// re-IDLE on the same connection never loses.
///
/// The pure decision is pinned here; its wiring through a live session is
/// pinned by the scripted re-IDLE and NOTIFY-collapse transcripts.
fn resubscribe_action(
    current: &crate::types::MailboxName,
    chosen: Option<&crate::types::MailboxName>,
) -> ResubscribeAction {
    match chosen {
        Some(chosen) if chosen == current => ResubscribeAction::Reidle,
        _ => ResubscribeAction::Redial,
    }
}

fn choose_assignment(
    account: &ImapAccount,
    slot: usize,
) -> Option<(crate::types::MailboxName, AssignmentStamp)> {
    let mut scopes = account
        .push
        .scopes
        .lock()
        .expect("push scopes lock poisoned");
    let version = scopes.version;
    scopes
        .exclusions
        .retain(|_, stamp| stamp.version == version);
    if scopes.by_handle.is_empty() {
        return None;
    }
    let mut folders = subscribed_idle_folders(&scopes.by_handle);
    // The INBOX fallback keys on the UNFILTERED list: a set whose every folder
    // was withdrawn parks rather than watching INBOX, which may itself be the
    // withdrawn folder or one nobody subscribed.
    if folders.is_empty()
        && let Some(inbox) = first_inbox_folder(account.folders.entries())
    {
        folders.push(inbox);
    }
    let stamp = scopes.stamp();
    folders
        .into_iter()
        .filter(|f| {
            let id = f.account_id();
            !scopes.exclusions.contains_key(&id) && !scopes.withdrawn.contains(&id)
        })
        .nth(slot)
        .map(|f| (f, stamp))
}

fn first_inbox_folder(
    entries: Vec<std::sync::Arc<super::folder_registry::FolderEntry>>,
) -> Option<crate::types::MailboxName> {
    super::folder_registry::role_folder_from_entries(
        entries,
        bifrost_types::container::FolderRole::Inbox,
    )
}

/// Every subscribed folder scope, sorted and deduplicated.
///
/// This is both the admission ledger and the worker assignment. A
/// HashMap/HashSet backs subscriptions, so the sort is what keeps iteration
/// order from deciding which mailbox a slot watches. Worker `n` takes the
/// nth entry; on a NOTIFY server only slot 0 runs and the rest of the list
/// rides on `NOTIFY SET` from that one session. Admission caps the list at
/// carved-out push capacity on a non-NOTIFY server, so every accepted folder
/// always has a slot - the assignment of folder to slot index shifts when
/// the set changes, the coverage of the set does not.
fn subscribed_idle_folders(
    scopes: &HashMap<String, HashSet<CursorScope>>,
) -> Vec<crate::types::MailboxName> {
    let mut folders = scopes
        .values()
        .flat_map(|scopes| scopes.iter())
        .filter_map(|scope| match scope {
            CursorScope::Folder(folder) => {
                crate::types::MailboxName::from_account_id(&folder.0).ok()
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    folders.sort_by_key(crate::types::MailboxName::account_id);
    folders.dedup_by(|left, right| left == right);
    folders
}

/// The `NOTIFY SET` registration for one IDLE round: message events on the
/// selected mailbox, the same events on the other watched mailboxes.
///
/// RFC 5465 Section 5.1: `FlagChange` is only legal alongside `MessageNew`
/// and `MessageExpunge`. Fetch attributes are legal only on the `selected`
/// filter (Section 5.2) and we ask for none - the account layer refetches
/// through the changes stream, so a payload here would be wasted bandwidth
/// on every flag flip.
fn notify_params(others: Vec<crate::types::MailboxArgument>) -> crate::types::NotifySetParams {
    let events = || crate::types::notify::MessageEvents {
        new_fetch: Vec::new(),
        flag_change: true,
        annotation_change: false,
    };
    crate::types::NotifySetParams::new(
        vec![
            crate::types::NotifyEventGroup::messages(
                crate::types::MailboxFilter::Selected,
                events(),
            ),
            crate::types::NotifyEventGroup::messages(
                crate::types::MailboxFilter::Mailboxes(others),
                events(),
            ),
        ],
        false,
    )
}

/// Extend this IDLE session's coverage from the one SELECTed mailbox to
/// every subscribed folder, via `NOTIFY SET` (RFC 5465 Section 3).
///
/// IDLE alone reports only the selected mailbox, so an account subscribing
/// ten folder scopes would get push for one of them and silence for the
/// other nine. NOTIFY fixes that on one connection: message events on the
/// selected mailbox keep arriving as EXISTS/EXPUNGE/FETCH, and the same
/// events on the other watched mailboxes arrive as STATUS responses
/// (RFC 5465 Section 4), which `map_idle_event` already turns into a
/// per-folder invalidation.
///
/// `status` is left off deliberately: the initial STATUS snapshot would
/// invalidate every watched scope immediately after subscribe, right when
/// discovery and inventory have just run. A push session that waited for
/// capacity publishes per-folder invalidations itself
/// (`signal_coverage_established`), which this decision does not forbid
/// because it fires only after a wait.
///
/// `account_notify` is the topology the account chose at open
/// (`PushState::supports_notify`). Without it, admission gives every accepted
/// folder its own worker, so this session has nothing to register and no gap
/// to warn about; it returns `false` silently, which
/// `signal_notify_coverage_loss` reads as no gap in that topology. Only an
/// account that planned on NOTIFY and got a session without it warns.
///
/// Returns whether registration took effect and the explicitly denied targets.
/// A server without
/// NOTIFY leaves the loop watching only the selected mailbox. A rejected
/// registration returns the error so the caller can forward non-Retry
/// recovery; a retryable failure retains selected-only coverage and feeds
/// that answer to `signal_notify_coverage_loss`, which turns a collapse on
/// a NOTIFY-advertising account into a coarse invalidation rather than
/// silence, because the subscribe outcome already reported those folders
/// pushed and cannot be retracted.
async fn register_notify(
    conn: &crate::connection::ImapConnection,
    selected: &crate::types::MailboxName,
    watched: &[crate::types::MailboxName],
    registered_others: bool,
    account_notify: bool,
    timeout: std::time::Duration,
) -> Result<
    Option<(bool, Vec<crate::types::MailboxName>)>,
    (crate::Error, Vec<crate::types::MailboxName>),
> {
    let others: Vec<crate::types::MailboxArgument> = watched
        .iter()
        .filter(|folder| *folder != selected)
        .map(crate::types::MailboxArgument::from)
        .collect();
    if others.is_empty() {
        // A same-connection round whose list shrank to the selected mailbox
        // (the last other folder was unsubscribed or withdrawn) must clear
        // the registration the previous round made, or the server keeps
        // pushing for a folder nobody watches any more.
        if registered_others {
            conn.notify_none(timeout)
                .await
                .map_err(|error| (error, Vec::new()))?;
        }
        return Ok(Some((true, Vec::new())));
    }
    if !account_notify {
        return Ok(Some((false, Vec::new())));
    }
    if !conn.server_profile().supports_notify() {
        tracing::warn!(
            watched = others.len(),
            selected = selected.as_str(),
            "server does not advertise NOTIFY (RFC 5465); IDLE push covers only the \
             selected mailbox and the other subscribed folders will not be pushed"
        );
        return Ok(Some((false, Vec::new())));
    }
    let targets = std::iter::once(selected.clone())
        .chain(watched.iter().filter(|folder| *folder != selected).cloned());
    match conn
        .notify_set(notify_params(others), targets, timeout)
        .await
    {
        Ok(registration) => Ok(registration.map(|denied| (true, denied))),
        Err((error, named)) => {
            tracing::warn!(
                error = %error,
                selected = selected.as_str(),
                "NOTIFY SET rejected; IDLE push covers only the selected mailbox"
            );
            Err((error, named))
        }
    }
}

fn absorb_idle_event(
    account: &ImapAccount,
    selected: &super::FolderWalk,
    uidvalidity: Option<crate::types::UidValidity>,
    event: &IdleEvent,
) -> Result<(), crate::Error> {
    let IdleEvent::Event(event) = event else {
        return Ok(());
    };
    match event {
        TypedEvent::FetchUpdate(fetch) => {
            if let (Some(uidvalidity), Some(uid), Some(modseq)) =
                (uidvalidity, fetch.uid, fetch.mod_seq)
            {
                selected.record_modseq(uidvalidity, uid, modseq)?;
            }
        }
        TypedEvent::Vanished { uids, .. } => {
            if let Some(uidvalidity) = uidvalidity {
                selected.clear_modseq_ranges(uidvalidity, uids);
            }
        }
        TypedEvent::MailboxEvent(info) => account.folders.apply_mailbox_event(info.clone()),
        _ => {}
    }
    Ok(())
}

/// BYE normally arrives as an IDLE error; retain the same classification if
/// an already queued BYE is read. A tagged completion ends coverage as Lost.
fn idle_event_ending(
    event: &IdleEvent,
    folder: &crate::types::MailboxName,
) -> Option<bifrost_types::PushSessionEvent> {
    match event {
        IdleEvent::Event(TypedEvent::Bye { code, text }) => {
            Some(bifrost_types::PushSessionEvent::Failed(classify(
                crate::Error::Bye {
                    code: code.clone(),
                    text: text.clone(),
                    attempt: None,
                },
                folder,
            )))
        }
        IdleEvent::ServerTerminated => Some(bifrost_types::PushSessionEvent::Ended(
            bifrost_types::PushSessionEnd::Lost,
        )),
        _ => None,
    }
}

/// The account owns sync meaning. Even RECENT invalidates the selected
/// mailbox: an enterprise user expects another client's delivery to appear.
/// Local queue loss is never represented as a server ALERT.
pub(crate) fn map_idle_event(
    event: IdleEvent,
    selected: &crate::types::MailboxName,
) -> Option<bifrost_types::PushSessionEvent> {
    let IdleEvent::Event(event) = event else {
        return None;
    };
    let payload = match event {
        TypedEvent::Exists(_)
        | TypedEvent::Expunge(_)
        | TypedEvent::Vanished { .. }
        | TypedEvent::FetchUpdate(_)
        | TypedEvent::Recent(_) => HintPayload::SpecificCursorScope(folder_scope(selected)),
        TypedEvent::MailboxStatus { mailbox, .. } => {
            HintPayload::SpecificCursorScope(folder_scope(&mailbox))
        }
        TypedEvent::MailboxEvent(info) => {
            HintPayload::SpecificCursorScope(folder_scope(&info.name))
        }
        TypedEvent::Extension(response) => match *response {
            crate::types::UntaggedResponse::Metadata { mailbox, .. }
                if !mailbox.as_str().is_empty() =>
            {
                HintPayload::SpecificCursorScope(folder_scope(&mailbox))
            }
            _ => HintPayload::Unknown,
        },
        TypedEvent::CapabilityChange(_) => return None,
        TypedEvent::NotificationOverflow { .. }
        | TypedEvent::QueueOverflow { .. }
        | TypedEvent::Alert(_)
        | TypedEvent::Bye { .. } => HintPayload::Unknown,
    };
    Some(invalidated(payload))
}

/// A round cancelled by a subscription change that moved this slot's
/// assignment: the window between the cancel and the next session's
/// coverage is unknown, so the whole account is invalidated.
fn signal_idle_interrupt_loss() -> bifrost_types::PushSessionEvent {
    invalidated(HintPayload::Unknown)
}

/// A NOTIFY-advertising account whose registration did not take this round
/// covers only the selected mailbox while its subscribe outcome reported
/// every folder pushed, so the collapse is degraded into a coarse
/// invalidation rather than silence.
fn signal_notify_coverage_loss(
    push: &PushState,
    registered: bool,
) -> Option<bifrost_types::PushSessionEvent> {
    (push.supports_notify && !registered).then(|| invalidated(HintPayload::Unknown))
}

/// A session that waited for capacity starts covering late: invalidate the
/// selected folder and, when NOTIFY registered, every other watched folder.
fn signal_coverage_established(
    selected: &crate::types::MailboxName,
    watched: &[crate::types::MailboxName],
    registered: bool,
) -> Vec<bifrost_types::PushSessionEvent> {
    std::iter::once(selected)
        .chain(watched.iter().filter(|f| registered && *f != selected))
        .map(|f| invalidated(HintPayload::SpecificCursorScope(folder_scope(f))))
        .collect()
}

fn invalidated(payload: HintPayload) -> bifrost_types::PushSessionEvent {
    bifrost_types::PushSessionEvent::Invalidated(InvalidationHint {
        source: PushSource::ImapNotify,
        payload,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inbox_fallback_choice_is_stable_across_registry_order() {
        let upper = crate::types::MailboxName::new("INBOX").expect("valid mailbox");
        let lower = crate::types::MailboxName::new("inbox").expect("valid mailbox");
        let entry = |name| {
            std::sync::Arc::new(super::super::folder_registry::FolderEntry::from_mailbox(
                crate::types::MailboxInfo {
                    name,
                    ..Default::default()
                },
            ))
        };

        for names in [
            [lower.clone(), upper.clone()],
            [upper.clone(), lower.clone()],
        ] {
            let selected = first_inbox_folder(names.into_iter().map(entry).collect())
                .expect("an INBOX folder");
            assert_eq!(selected, upper);
        }
    }

    /// The unchanged-assignment case must NOT redial. Every subscribe and
    /// unsubscribe cancels the in-flight round, and the common shape is a
    /// scope set that grows or shrinks somewhere other than this slot, so
    /// treating every interrupt as a redial burns a connect+auth+SELECT per
    /// subscription change on providers that rate-limit connections - and
    /// throws away a window that a same-folder re-IDLE keeps.
    #[test]
    fn a_resubscribe_keeps_the_connection_when_the_folder_is_unchanged() {
        let inbox = crate::types::MailboxName::new("INBOX").expect("valid mailbox");
        let same = crate::types::MailboxName::new("INBOX").expect("valid mailbox");
        let other = crate::types::MailboxName::new("Archive").expect("valid mailbox");

        assert_eq!(
            resubscribe_action(&inbox, Some(&same)),
            ResubscribeAction::Reidle,
            "the same mailbox must be re-IDLEd on the connection already holding it",
        );
        assert_eq!(
            resubscribe_action(&inbox, Some(&other)),
            ResubscribeAction::Redial,
            "a different assignment needs a session selected on that mailbox",
        );
        assert_eq!(
            resubscribe_action(&inbox, None),
            ResubscribeAction::Redial,
            "no assignment at all releases the connection",
        );
    }

    #[test]
    fn subscribed_folder_choice_is_deterministic() {
        let mut scopes = HashMap::new();
        scopes.insert(
            "later".to_owned(),
            HashSet::from([CursorScope::Folder(bifrost_types::FolderId(
                "Zebra".to_owned(),
            ))]),
        );
        scopes.insert(
            "first".to_owned(),
            HashSet::from([CursorScope::Folder(bifrost_types::FolderId(
                "Archive".to_owned(),
            ))]),
        );

        assert_eq!(
            subscribed_idle_folders(&scopes)
                .into_iter()
                .next()
                .expect("a subscribed folder")
                .as_str(),
            "Archive"
        );
    }

    // The SELECTed mailbox is one of these; the rest ride on NOTIFY. Two
    // handles subscribing the same folder must not register it twice.
    #[test]
    fn every_subscribed_folder_is_watched_once_in_a_stable_order() {
        let mut scopes = HashMap::new();
        scopes.insert(
            "later".to_owned(),
            HashSet::from([
                CursorScope::Folder(bifrost_types::FolderId("Zebra".to_owned())),
                CursorScope::Folder(bifrost_types::FolderId("Archive".to_owned())),
            ]),
        );
        scopes.insert(
            "first".to_owned(),
            HashSet::from([
                CursorScope::Folder(bifrost_types::FolderId("Archive".to_owned())),
                CursorScope::Account,
            ]),
        );

        let watched: Vec<String> = subscribed_idle_folders(&scopes)
            .iter()
            .map(crate::types::MailboxName::account_id)
            .collect();
        assert_eq!(
            watched,
            vec![String::from("Archive"), String::from("Zebra")]
        );
    }

    // RFC 5465 Section 5.1 makes FlagChange illegal without MessageNew and
    // MessageExpunge, and Section 5.2 makes fetch attributes illegal off
    // the `selected` filter. A registration that breaks either is rejected
    // with [BADEVENT] and the account silently loses push for every folder
    // but one.
    #[test]
    fn notify_registration_is_legal_for_both_filters() {
        let params = notify_params(vec![
            crate::types::MailboxArgument::from("Archive"),
            crate::types::MailboxArgument::from("Zebra"),
        ]);
        assert!(
            !params.status,
            "the initial STATUS snapshot would invalidate every scope right after subscribe",
        );
        assert_eq!(params.event_groups.len(), 2);
        assert_eq!(
            params.event_groups[0].filter(),
            &crate::types::MailboxFilter::Selected
        );
        assert_eq!(
            params.event_groups[1].filter(),
            &crate::types::MailboxFilter::Mailboxes(vec![
                crate::types::MailboxArgument::from("Archive"),
                crate::types::MailboxArgument::from("Zebra"),
            ])
        );
        for group in &params.event_groups {
            group
                .validate()
                .expect("the account registration must be legal");
            assert!(
                group.events().iter().all(|event| !matches!(
                    event,
                    crate::types::NotifyEvent::MessageNew { fetch_attrs } if !fetch_attrs.is_empty()
                )),
                "fetch attributes are only legal on the selected filter, and we want none",
            );
        }
    }
}

#[cfg(test)]
mod session_classification_tests {
    use super::*;
    #[test]
    fn idle_failures_split_into_folder_local_and_session_failures() {
        let folder = crate::types::MailboxName::new("gone").unwrap();
        let nonexistent = classify(
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                code: Some(crate::types::ResponseCode::NonExistent),
                text: "gone".into(),
            }),
            &folder,
        );
        assert!(select_excludes(&nonexistent, &folder));
        let transport = classify(
            crate::Error::Transport {
                kind: crate::error::TransportFailure::Io(crate::error::IoFailure(
                    std::sync::Arc::new(std::io::Error::from(std::io::ErrorKind::ConnectionReset)),
                )),
                attempt: None,
            },
            &folder,
        );
        assert!(!select_excludes(&transport, &folder));
    }
    #[test]
    fn a_refused_notify_registration_warns_and_keeps_selected_coverage() {
        let folder = crate::types::MailboxName::new("INBOX").unwrap();
        let (_, degrade) = notify_failure(
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                code: None,
                text: "unsupported filter".into(),
            }),
            None,
        );
        assert!(degrade);
        let (unnamed, degrade) = notify_failure(
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                code: Some(crate::types::ResponseCode::NoPerm),
                text: "denied".into(),
            }),
            None,
        );
        assert!(!degrade);
        assert!(unnamed.scope().is_none());
        assert!(!matches!(
            unnamed.recovery(),
            bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::DisableScope(_))
        ));
        // On a shared folder the denial is a scoped revocation, the class the
        // stream answers by excluding just that folder; it never degrades.
        let (revoked, degrade) = notify_failure(
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                code: Some(crate::types::ResponseCode::NoPerm),
                text: "denied".into(),
            }),
            Some((&folder, Some(&bifrost_types::PrincipalId("alice".into())))),
        );
        assert!(!degrade);
        assert!(matches!(
            revoked.recovery(),
            bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::DisableScope(scope))
                if *scope == folder_scope(&folder)
        ));
    }
    /// The defensive `Bye` arm, which the live driver never reaches (it
    /// delivers a BYE as `idle()`'s error; `a_bye_never_excludes_the_selected_folder`
    /// pins that path). Were a `Bye` event ever emitted, it must end the
    /// session `Failed` with the error path's classification, even when that
    /// classification is terminal and would exclude the folder on SELECT.
    #[test]
    fn a_bye_event_ends_the_session_failed_and_never_excludes() {
        use bifrost_types::{PushSessionEnd as End, PushSessionEvent as E};
        let folder = crate::types::MailboxName::new("INBOX").unwrap();
        let denied = idle_event_ending(
            &IdleEvent::Event(TypedEvent::Bye {
                code: Some(crate::types::ResponseCode::NoPerm),
                text: "denied".into(),
            }),
            &folder,
        );
        let Some(E::Failed(e)) = denied else {
            panic!("a BYE event ends the session Failed, got {denied:?}");
        };
        assert!(e.recovery().is_terminal());
        assert!(
            select_excludes(&e, &folder),
            "the classification alone would exclude; the arm must not"
        );
        let plain = idle_event_ending(
            &IdleEvent::Event(TypedEvent::Bye {
                code: None,
                text: "logging out".into(),
            }),
            &folder,
        );
        assert!(
            matches!(&plain, Some(E::Failed(e)) if matches!(e.kind(), bifrost_types::AccountErrorKind::Server(bifrost_types::ServerErrorKind::Unavailable))),
            "a plain BYE classifies as on the error path, got {plain:?}"
        );
        assert!(matches!(
            idle_event_ending(&IdleEvent::ServerTerminated, &folder),
            Some(E::Ended(End::Lost))
        ));
        for event in [
            IdleEvent::Event(TypedEvent::Exists(2)),
            IdleEvent::Timeout,
            IdleEvent::Cancelled,
        ] {
            assert!(idle_event_ending(&event, &folder).is_none(), "{event:?}");
        }
        assert!(matches!(
            map_idle_event(
                IdleEvent::Event(TypedEvent::Bye {
                    code: None,
                    text: "bye".into()
                }),
                &folder
            ),
            Some(E::Invalidated(InvalidationHint {
                payload: HintPayload::Unknown,
                ..
            }))
        ));
    }

    #[test]
    fn server_events_have_one_account_invalidation_policy() {
        let selected = crate::types::MailboxName::new("INBOX").unwrap();
        let archive = crate::types::MailboxName::new("Archive").unwrap();
        let cases = [
            (
                TypedEvent::Recent(1),
                HintPayload::SpecificCursorScope(folder_scope(&selected)),
            ),
            (
                TypedEvent::from(crate::types::UntaggedResponse::Metadata {
                    mailbox: archive.clone(),
                    entries: vec![],
                }),
                HintPayload::SpecificCursorScope(folder_scope(&archive)),
            ),
            (
                TypedEvent::from(crate::types::UntaggedResponse::Metadata {
                    mailbox: crate::types::MailboxName::default(),
                    entries: vec![],
                }),
                HintPayload::Unknown,
            ),
            (
                TypedEvent::QueueOverflow {
                    dropped_count: 3,
                    since: std::time::Instant::now(),
                },
                HintPayload::Unknown,
            ),
            (
                TypedEvent::NotificationOverflow {
                    code: None,
                    text: String::new(),
                },
                HintPayload::Unknown,
            ),
        ];
        for (event, expected) in cases {
            let Some(bifrost_types::PushSessionEvent::Invalidated(hint)) =
                map_idle_event(IdleEvent::Event(event), &selected)
            else {
                panic!("expected invalidation");
            };
            match (hint.payload, expected) {
                (HintPayload::Unknown, HintPayload::Unknown) => {}
                (
                    HintPayload::SpecificCursorScope(actual),
                    HintPayload::SpecificCursorScope(expected),
                ) => {
                    assert_eq!(actual, expected);
                }
                other => panic!("unexpected invalidation: {other:?}"),
            }
        }
    }
}

#[cfg(test)]
mod assignment_tests {
    use super::*;
    use bifrost_types::Account;
    async fn account() -> (ImapAccount, tokio::io::DuplexStream) {
        let (account, peer, _) = super::super::scripted_tests::session_account(2, 0, false).await;
        account
            .push_subscribe(&[CursorScope::Folder(bifrost_types::FolderId("INBOX".into()))])
            .await
            .unwrap();
        (account, peer)
    }
    #[tokio::test]
    async fn no_idle_has_no_lanes_or_direct_admission() {
        let (conn, _peer) = crate::connection::test_support::driver_pair(
            &crate::connection::test_support::preauth_greeting("IMAP4rev1 NOTIFY"),
        )
        .await;
        let mut parts = super::super::test_support::scripted_account_parts(conn, 4);
        parts.supports_notify = true;
        let account = ImapAccount::new(parts);
        assert!(account.push_lanes().is_empty());
        let result = account
            .push_subscribe(&[CursorScope::Folder(bifrost_types::FolderId("INBOX".into()))])
            .await
            .unwrap();
        assert_eq!(result.outcomes().succeeded().len(), 0);
        assert_eq!(result.outcomes().failed().len(), 1);
    }

    #[tokio::test]
    async fn an_exclusion_from_a_stale_subscription_version_is_discarded() {
        let (account, _peer) = account().await;
        let (folder, version) = choose_assignment(&account, 0).unwrap();
        account
            .push_subscribe(&[folder_scope(&folder)])
            .await
            .unwrap();
        exclude(&account, &folder, version);
        assert!(
            !account
                .push
                .scopes
                .lock()
                .unwrap()
                .exclusions
                .contains_key(&folder.account_id())
        );
        assert!(choose_assignment(&account, 0).is_some());
    }
    #[tokio::test]
    async fn a_withdrawn_folder_keeps_its_slot_and_rejoins_on_restore() {
        let (account, _peer) = account().await;
        let inbox = CursorScope::Folder(bifrost_types::FolderId("INBOX".into()));
        let other = CursorScope::Folder(bifrost_types::FolderId("Other".into()));
        account.push_withdraw_scope(&inbox);
        assert!(choose_assignment(&account, 0).is_none());
        assert!(
            account
                .push
                .scopes
                .lock()
                .unwrap()
                .watched_folders()
                .is_empty()
        );
        // The withdrawn folder's slot stays reserved for its rejoin.
        let result = account.push_subscribe(&[other]).await.unwrap();
        assert!(result.handle().is_none());
        assert_eq!(result.outcomes().failed().len(), 1);
        account.push_restore_scope(&inbox);
        let (folder, _) = choose_assignment(&account, 0).unwrap();
        assert_eq!(folder_scope(&folder), inbox);
    }
    #[tokio::test]
    async fn a_refusal_spanning_a_withdraw_and_restore_neither_excludes_nor_reports() {
        let (account, _peer) = account().await;
        let (folder, stale) = choose_assignment(&account, 0).unwrap();
        let scope = folder_scope(&folder);
        account.push_withdraw_scope(&scope);
        account.push_restore_scope(&scope);
        assert!(!exclude(&account, &folder, stale));
        let (folder, current) = choose_assignment(&account, 0).unwrap();
        assert!(exclude(&account, &folder, current));
        assert!(choose_assignment(&account, 0).is_none());
        // A restore means the engine holds a live cursor again, so the
        // refusal that quarantined the folder no longer excludes it.
        account.push_withdraw_scope(&scope);
        account.push_restore_scope(&scope);
        assert!(choose_assignment(&account, 0).is_some());
    }
    #[tokio::test]
    async fn restored_scope_restart_readmits_an_excluded_folder_without_a_withdrawal() {
        let (account, _peer) = account().await;
        let (folder, before_restart) = choose_assignment(&account, 0).unwrap();
        let scope = folder_scope(&folder);
        assert!(exclude(&account, &folder, before_restart));
        assert!(choose_assignment(&account, 0).is_none());

        account.push_restore_scope(&scope);
        let (_, after_restart) = choose_assignment(&account, 0).expect("restored to push");
        assert_eq!(before_restart.version, after_restart.version);
        assert!(!exclude(&account, &folder, before_restart));

        assert!(exclude(&account, &folder, after_restart));
        assert!(!still_excluded(&account, &folder, before_restart));
        assert!(still_excluded(&account, &folder, after_restart));
    }

    /// A batched NOTIFY refusal is reported only while its exclusion still
    /// stands: a quarantine (withdraw) or a quarantine and restore landing
    /// after the batch was validated drops its later refusals.
    #[tokio::test]
    async fn a_batched_refusal_is_not_reported_once_its_folder_was_withdrawn_or_restored() {
        let (account, _peer) = account().await;
        let (folder, stamp) = choose_assignment(&account, 0).unwrap();
        let scope = folder_scope(&folder);
        assert!(exclude(&account, &folder, stamp));
        assert!(still_excluded(&account, &folder, stamp));
        account.push_withdraw_scope(&scope);
        assert!(!still_excluded(&account, &folder, stamp), "withdrawn");
        account.push_restore_scope(&scope);
        assert!(!still_excluded(&account, &folder, stamp), "restored");
    }
    #[tokio::test]
    async fn a_subscribe_that_accepts_nothing_leaves_the_generation_alone() {
        let (account, _peer) = account().await;
        let before = *account.push.assignment.borrow();
        let result = account
            .push_subscribe(&[CursorScope::Account])
            .await
            .unwrap();
        assert!(result.handle().is_none());
        assert_eq!(*account.push.assignment.borrow(), before);
        account
            .push_subscribe(&[CursorScope::Folder(bifrost_types::FolderId("INBOX".into()))])
            .await
            .unwrap();
        assert_ne!(*account.push.assignment.borrow(), before);
    }

    /// The trait reserves `Err` for an empty scope list: it covers nothing.
    #[tokio::test]
    async fn an_empty_scope_list_is_refused_and_changes_nothing() {
        let (account, _peer) = account().await;
        let before = *account.push.assignment.borrow();
        let set = |account: &ImapAccount| {
            let subscriptions = account.push.scopes.lock().expect("push scopes lock");
            (subscriptions.version, subscriptions.by_handle.len())
        };
        let set_before = set(&account);
        let error = account
            .push_subscribe(&[])
            .await
            .expect_err("an empty list is the caller's mistake");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ));
        assert_eq!(*account.push.assignment.borrow(), before);
        assert_eq!(set(&account), set_before);
    }
    /// An orphaned handle from an earlier instance, retried against the
    /// replacement (what the engine's orphan teardown does after a reopen),
    /// must not remove the replacement's own watch. Both instances' FIRST
    /// handles used to be `imap-idle-1`, so the stale delete hit the live
    /// subscription.
    #[tokio::test]
    async fn an_earlier_instances_handle_cannot_unsubscribe_the_replacements_watch() {
        let inbox = CursorScope::Folder(bifrost_types::FolderId("INBOX".into()));
        let (earlier, _earlier_peer) = account().await;
        let (replacement, _replacement_peer) = account().await;
        let orphan = earlier
            .push_subscribe(std::slice::from_ref(&inbox))
            .await
            .unwrap()
            .handle()
            .cloned()
            .expect("the earlier instance watches INBOX");
        let live = replacement
            .push_subscribe(std::slice::from_ref(&inbox))
            .await
            .unwrap()
            .handle()
            .cloned()
            .expect("the replacement watches INBOX");
        assert_ne!(orphan, live);
        replacement.push_unsubscribe(orphan).await.unwrap();
        let scopes = replacement.push.scopes.lock().unwrap();
        assert!(
            scopes.by_handle.contains_key(&live.0),
            "the replacement's watch survives a stale retry"
        );
    }
    #[tokio::test]
    async fn an_all_excluded_lane_parks_until_the_subscription_set_changes() {
        use futures::StreamExt;
        let (account, _peer) = account().await;
        let (folder, version) = choose_assignment(&account, 0).unwrap();
        exclude(&account, &folder, version);
        assert!(choose_assignment(&account, 0).is_none());
        let (stopper, stop) = bifrost_types::SessionStop::pair();
        let mut session = push_stream(
            account.clone(),
            bifrost_types::PushLane(0),
            stop,
            bifrost_types::PushGate::open(),
        );
        let mut next = Box::pin(session.next());
        assert!(futures::poll!(&mut next).is_pending());
        stopper.stop();
        assert!(matches!(
            next.await,
            Some(bifrost_types::PushSessionEvent::Ended(
                bifrost_types::PushSessionEnd::Stopped
            ))
        ));
        account
            .push_subscribe(&[folder_scope(&folder)])
            .await
            .unwrap();
        assert!(choose_assignment(&account, 0).is_some());
    }
    #[test]
    fn an_account_wide_directive_on_select_fails_the_session_without_excluding() {
        let folder = crate::types::MailboxName::new("INBOX").unwrap();
        let error = classify(
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                code: Some(crate::types::ResponseCode::NoModSeq),
                text: "changed".into(),
            }),
            &folder,
        );
        assert!(error.recovery().requires_engine_action());
        assert!(!select_excludes(&error, &folder));
    }
    #[test]
    fn a_scope_repair_on_select_does_not_exclude_the_folder() {
        let folder = crate::types::MailboxName::new("INBOX").unwrap();
        let error = classify(
            crate::Error::ServerStatus(crate::error::ServerStatus::No {
                code: Some(crate::types::ResponseCode::Closed),
                text: "changed".into(),
            }),
            &folder,
        );
        assert!(error.recovery().requires_engine_action());
        assert!(!select_excludes(&error, &folder));
    }
    #[tokio::test]
    async fn lane_count_follows_notify_and_capacity() {
        for capacity in [0, 1, 3] {
            for notify in [false, true] {
                let push = PushState::new(notify, capacity);
                assert_eq!(
                    push.leases.len(),
                    if notify {
                        usize::from(capacity > 0)
                    } else {
                        capacity
                    }
                );
            }
        }
    }
}

#[cfg(test)]
mod coverage_tests {
    use super::*;
    use bifrost_types::PushSessionEvent as E;
    #[test]
    fn a_resubscribe_interrupted_idle_round_still_invalidates() {
        assert!(matches!(
            signal_idle_interrupt_loss(),
            E::Invalidated(InvalidationHint {
                payload: HintPayload::Unknown,
                ..
            })
        ));
    }
    #[test]
    fn a_rejected_notify_registration_degrades_instead_of_going_silent() {
        let push = PushState::new(true, 1);
        assert!(signal_notify_coverage_loss(&push, true).is_none());
        assert!(matches!(
            signal_notify_coverage_loss(&push, false),
            Some(E::Invalidated(InvalidationHint {
                payload: HintPayload::Unknown,
                ..
            }))
        ));
    }
    #[test]
    fn a_non_notify_account_does_not_invalidate_on_a_missing_registration() {
        assert!(signal_notify_coverage_loss(&PushState::new(false, 2), false).is_none());
    }
    #[test]
    fn coverage_establishment_names_each_covered_folder() {
        let selected = crate::types::MailboxName::new("INBOX").unwrap();
        let other = crate::types::MailboxName::new("Archive").unwrap();
        let watched = vec![selected.clone(), other.clone()];
        for registered in [false, true] {
            let events = signal_coverage_established(&selected, &watched, registered);
            assert_eq!(events.len(), if registered { 2 } else { 1 });
            for (event, folder) in events.into_iter().zip([&selected, &other]) {
                assert!(
                    matches!(event, E::Invalidated(InvalidationHint { payload: HintPayload::SpecificCursorScope(scope), .. }) if scope == folder_scope(folder))
                );
            }
        }
    }
}

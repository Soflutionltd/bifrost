//! Subscription handles owned by one account attachment.

use bifrost_types::{CursorScope, SubscriptionHandle};
use std::{collections::HashMap, sync::Mutex};

use crate::cursor::ScopeIncarnation;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone)]
pub(crate) struct RegisteredSubscription {
    pub handle: SubscriptionHandle,
    pub scopes: Vec<CursorScope>,
    pub state: SubscriptionState,
}

/// Server handle lifetime and consumer desire are one state machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubscriptionState {
    Live,
    /// Live and wanted; a reopen's old-handle teardown never started its
    /// delete, because the pass's shared close budget ran out first and the
    /// pass aborted. Owed a first attempt on the account that minted it, which
    /// the next pass gives it ahead of every other row.
    LiveTeardownDeferred,
    /// Live and wanted; a delete was refused, timed out or panicked.
    LiveTeardownFailed,
    TornDownAwaitingRecreate,
    Orphan,
    LiveTeardownHeld(tokio::time::Instant),
    OrphanHeld(tokio::time::Instant),
}

impl RegisteredSubscription {
    pub(crate) fn desired(&self) -> bool {
        !matches!(
            self.state,
            SubscriptionState::Orphan | SubscriptionState::OrphanHeld(_)
        )
    }

    pub(crate) fn torn_down(&self) -> bool {
        self.state == SubscriptionState::TornDownAwaitingRecreate
    }

    pub(crate) fn teardown_deferred(&self) -> bool {
        self.state == SubscriptionState::LiveTeardownDeferred
    }

    pub(crate) fn teardown_unconfirmed(&self) -> bool {
        matches!(
            self.state,
            SubscriptionState::LiveTeardownFailed
                | SubscriptionState::Orphan
                | SubscriptionState::LiveTeardownHeld(_)
                | SubscriptionState::OrphanHeld(_)
        )
    }

    pub(crate) fn teardown_hold(&self) -> Option<tokio::time::Instant> {
        match self.state {
            SubscriptionState::LiveTeardownHeld(until) | SubscriptionState::OrphanHeld(until) => {
                Some(until)
            }
            _ => None,
        }
    }

    #[must_use]
    pub(crate) fn into_orphan(self) -> Self {
        Self {
            state: self
                .teardown_hold()
                .map_or(SubscriptionState::Orphan, SubscriptionState::OrphanHeld),
            ..self
        }
    }
}

/// Push handles whose teardown this attachment cannot yet account for from
/// its registry rows alone.
///
/// Both counts live in one value behind one channel, so every transition
/// between them is a single update and every read is one consistent snapshot:
/// a refusal moving from `pending` to `stranded` is never seen in both or in
/// neither.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct PushDebt {
    /// Replacement handles a reattach holds OUTSIDE the registry and has not
    /// settled yet: counted when the reattach receives the handle, released
    /// when the registry accepts it, when its delete is confirmed, or when it
    /// is retained as an orphan; moved to `stranded` when the sealed registry
    /// refuses it or its owner is dropped unsettled.
    pub(crate) pending: usize,
    /// Handles whose provider-side teardown is unconfirmed and that could not
    /// be retained because detach had already sealed the registry. Nothing
    /// will retry them.
    pub(crate) stranded: usize,
    /// Push subscription asks the engine started and that have not answered
    /// yet. Not handles: an ask may answer with none. Counted when the ask is
    /// spawned, converted into one `pending` unit in the same update when it
    /// answers with a handle, released when it answers without one.
    pub(crate) asks: usize,
    /// Asks whose outcome will never be known: the provider call panicked, or
    /// its task was torn down after entering the provider. Each may have
    /// created a subscription nobody can name. Never released; a departure
    /// reports any as unconfirmed, without counting them as known handles.
    pub(crate) lost: usize,
}

/// Subscription handles for one attachment, and the push coverage the consumer
/// asked for. A later attachment always gets a fresh registry, even when it
/// uses the same account id.
///
/// The two are kept apart because they diverge. A row's `scopes` are what the
/// provider ACCEPTED under that handle; `intent` is every scope a successful
/// `subscribe_push` asked for, in first-request order, whether the provider
/// accepted it, refused it, or the scope is missing from the current account
/// instance's discovery. An enterprise user who asked for push on a folder
/// expects it to come back after a reconnect that briefly lost the folder, or
/// once the provider stops refusing it, and expects it gone only when they
/// unsubscribe. Reattach reads `intent` to decide what to ask the replacement;
/// only [`take`](Self::take) (unsubscribe, detach, removal) clears it.
///
/// `owed` is the third piece: scopes that held push before a reopen which
/// committed without restoring them (its final budgeted attempt met a push
/// fault on the recreate ask and fell back to polling rather than pausing the
/// account). They are still the coverage the user had, so the next reopen
/// asks for them in its recreate ask, ahead of scopes that never held push,
/// instead of demoting them to the best-effort ask. Written only by
/// [`replace`](Self::replace) at a committed cutover, shrunk by
/// [`record`](Self::record) when a subscribe restores a scope, and cleared by
/// `take` with the intent it belongs to.
#[derive(Debug)]
pub struct SubscriptionRegistry {
    inner: Mutex<Inner>,
    shutdown: CancellationToken,
    debt: tokio::sync::watch::Sender<PushDebt>,
    /// The one engine push ask this account id may have unresolved, shared
    /// with every other attachment of the same id; see
    /// `crate::engine::reattach::ask`.
    admission: std::sync::Arc<PushAskAdmission>,
}

/// Engine push-ask admission for one account id, shared by every attachment
/// of that id for the engine's lifetime.
///
/// An ask is never cancelled and outlives the detach of the attachment that
/// started it, so a slot owned by the attachment would let a consumer that
/// detaches and re-attaches against a provider that never answers leave one
/// pending task (holding its account) per cycle. Keyed by the id instead, an
/// unanswered ask holds off every later attachment's ask too, and the cost
/// of a provider that never answers is one task per account.
///
/// It also remembers the latest deadline a push subscribe refusal named for
/// the account as a whole, so a consumer asking again during that hold is
/// told so instead of reaching the provider. It is kept here rather than read
/// back from the throttle bucket because a refusal that lands after its
/// attachment retired cannot write account holds into the bucket.
///
/// Budget holds are deliberately NOT kept here: one merged deadline lost which
/// budget refused, so a refusal on budget A held off an ask that spends only
/// budget B. The bucket records budget keys even from a retired attachment,
/// and the caller's `other_hold` reads them through the keys the account
/// declares for the registration (`ThrottleWork::PushRegistration`), which
/// also brings in a budget a sibling account exhausted. Folder and owner holds
/// are left out (they name one resource, and a request for another must not
/// wait on them), and so are operation-local hints and local gate refusals,
/// which pace only the call that saw them. The ask task writes the bucket and
/// this deadline before it releases the slot, and `other_hold` is read under
/// the same lock as the reservation, so a retry can never be admitted between
/// a late refusal and its hold.
#[derive(Debug, Default)]
pub(crate) struct PushAskAdmission {
    state: Mutex<AdmissionState>,
}

#[derive(Debug, Default)]
struct AdmissionState {
    busy: bool,
    refused_until: Option<tokio::time::Instant>,
}

/// Why [`PushAskAdmission::admit`] did not reserve the slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotAdmitted {
    /// An earlier ask on this account id has not settled.
    Busy,
    /// A recorded hold has this much left to run.
    Held(std::time::Duration),
}

impl PushAskAdmission {
    fn state(&self) -> std::sync::MutexGuard<'_, AdmissionState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Reserve the slot regardless of any recorded hold. `false` when an
    /// earlier ask still holds it. Tests only, to occupy or probe the slot.
    #[cfg(test)]
    pub(crate) fn try_reserve(&self) -> bool {
        let mut state = self.state();
        !std::mem::replace(&mut state.busy, true)
    }

    /// Reserve the slot unless it is held, or a hold is pending: the later
    /// of the last push refusal's deadline and `other_hold` (a hold read
    /// from elsewhere, such as the account-wide throttle deadline). The
    /// other hold is read only once the slot is known free, and under this
    /// lock, so a hold an earlier ask's late delete recorded before it
    /// released the slot is always seen.
    pub(crate) fn admit(
        &self,
        other_hold: impl FnOnce() -> Option<std::time::Duration>,
    ) -> Result<(), NotAdmitted> {
        let mut state = self.state();
        if state.busy {
            return Err(NotAdmitted::Busy);
        }
        let now = tokio::time::Instant::now();
        let refused = state
            .refused_until
            .map(|until| until.saturating_duration_since(now))
            .filter(|wait| !wait.is_zero());
        if refused.is_none() {
            state.refused_until = None;
        }
        if let Some(wait) = refused.max(other_hold()).filter(|wait| !wait.is_zero()) {
            return Err(NotAdmitted::Held(wait));
        }
        state.busy = true;
        Ok(())
    }

    /// Note a refusal's hold deadline; the later deadline wins.
    pub(crate) fn note_refusal(&self, until: tokio::time::Instant) {
        let mut state = self.state();
        state.refused_until = state.refused_until.max(Some(until));
    }

    /// Give the slot back.
    pub(crate) fn release(&self) {
        self.state().busy = false;
    }
}

/// Rows and intent under one lock, so a take clears both in one critical
/// section and a seal check covers a write to either.
#[derive(Debug, Default)]
struct Inner {
    rows: Vec<RegisteredSubscription>,
    intent: Vec<CursorScope>,
    owed: Vec<CursorScope>,
    refused: HashMap<CursorScope, ScopeIncarnation>,
    readmit_generation: Option<crate::types::AccountGeneration>,
}

impl Default for SubscriptionRegistry {
    fn default() -> Self {
        Self::new(CancellationToken::default())
    }
}

impl SubscriptionRegistry {
    /// A registry with an ask admission of its own, shared with nothing.
    #[must_use]
    pub fn new(shutdown: CancellationToken) -> Self {
        Self::with_admission(shutdown, std::sync::Arc::default())
    }

    /// A registry whose asks share `admission` with every other attachment
    /// of the same account id.
    pub(crate) fn with_admission(
        shutdown: CancellationToken,
        admission: std::sync::Arc<PushAskAdmission>,
    ) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            shutdown,
            debt: tokio::sync::watch::Sender::new(PushDebt::default()),
            admission,
        }
    }

    /// The account id's ask admission.
    pub(crate) fn admission(&self) -> &PushAskAdmission {
        &self.admission
    }

    /// Take the account id's single ask slot, ignoring holds. `false` when
    /// an earlier ask still holds it. Tests only: every engine ask is
    /// admitted through [`PushAskAdmission::admit`], which reads holds.
    #[cfg(test)]
    pub(crate) fn try_reserve_ask(&self) -> bool {
        self.admission.try_reserve()
    }

    /// Give the ask slot back. Called exactly once per successful
    /// reservation, by the ask's permit.
    pub(crate) fn release_ask(&self) {
        self.admission.release();
    }

    /// Count one ask the engine is about to start.
    pub(crate) fn owe_ask(&self) {
        self.debt.send_modify(|debt| debt.asks += 1);
    }

    /// Settle one ask: it answered with `handle` (its unit becomes one
    /// pending handle, in the same update) or without one, or it never
    /// reached the provider.
    pub(crate) fn settle_ask(&self, handle: bool) {
        self.debt.send_modify(|debt| {
            debt.asks = debt.asks.saturating_sub(1);
            if handle {
                debt.pending += 1;
            }
        });
    }

    /// One ask whose outcome will never be known.
    pub(crate) fn lose_ask(&self) {
        self.debt.send_modify(|debt| {
            debt.asks = debt.asks.saturating_sub(1);
            debt.lost += 1;
        });
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Record a successful subscribe: `requested` joins the consumer's intent
    /// (new scopes appended, in order), and `handle`, when the provider issued
    /// one, is registered with the `accepted` scopes. A subscribe that
    /// accepted nothing has no handle and still records its intent, so a
    /// reopen asks again.
    ///
    /// Refuses, writing nothing, once detach has sealed the registry, so its
    /// caller can tear down the server handle. Slot ownership prevents
    /// cross-attachment reuse; this check additionally prevents accepting an
    /// obligation, or intent, after detach's final drain.
    #[must_use]
    pub fn record(
        &self,
        requested: &[CursorScope],
        handle: Option<SubscriptionHandle>,
        accepted: Vec<CursorScope>,
    ) -> bool {
        let mut inner = self.lock();
        if self.shutdown.is_cancelled() {
            return false;
        }
        for scope in requested {
            inner.refused.remove(scope);
            if !inner.intent.contains(scope) {
                inner.intent.push(scope.clone());
            }
        }
        if let Some(handle) = handle {
            // A live row is coverage again: the debt for it is settled.
            inner.owed.retain(|scope| !accepted.contains(scope));
            inner.rows.push(RegisteredSubscription {
                handle,
                scopes: accepted,
                state: SubscriptionState::Live,
            });
        }
        true
    }

    /// Record an engine re-admission ask that answered: register `handle`,
    /// when the provider issued one, with its `accepted` scopes, and settle
    /// the owed scopes accepted or definitively refused. Transient failures
    /// retain their prior coverage priority. Writes no intent: the engine
    /// re-asks only what the consumer
    /// already wants. Refuses, writing nothing, once detach sealed the
    /// registry.
    #[must_use]
    pub(crate) fn record_readmitted(
        &self,
        handle: Option<SubscriptionHandle>,
        accepted: Vec<CursorScope>,
        settled: &[CursorScope],
    ) -> bool {
        let mut inner = self.lock();
        if self.shutdown.is_cancelled() {
            return false;
        }
        inner
            .owed
            .retain(|scope| !settled.contains(scope) && !accepted.contains(scope));
        if let Some(handle) = handle {
            inner.rows.push(RegisteredSubscription {
                handle,
                scopes: accepted,
                state: SubscriptionState::Live,
            });
        }
        true
    }

    pub(crate) fn arm_readmission(&self, generation: crate::types::AccountGeneration) -> bool {
        let mut inner = self.lock();
        if self.shutdown.is_cancelled() || inner.readmit_generation == Some(generation) {
            return false;
        }
        inner.readmit_generation = Some(generation);
        true
    }

    /// Standing refusals leave the folder polling for this cursor incarnation.
    /// A rediscovered folder gets a fresh chance at live updates.
    pub(crate) fn note_push_refusals(
        &self,
        refused: impl IntoIterator<Item = (CursorScope, ScopeIncarnation)>,
    ) {
        let mut inner = self.lock();
        if !self.shutdown.is_cancelled() {
            inner.refused.extend(refused);
        }
    }

    pub(crate) fn push_refused(&self, scope: &CursorScope, incarnation: ScopeIncarnation) -> bool {
        self.lock().refused.get(scope) == Some(&incarnation)
    }

    /// Intent scopes with no live provider coverage: no `desired` row that
    /// still holds a handle names them. A row torn down by an aborted reopen
    /// (`TornDownAwaitingRecreate`) is desire, not coverage.
    #[must_use]
    pub(crate) fn uncovered_intent(&self) -> Vec<CursorScope> {
        let inner = self.lock();
        inner
            .intent
            .iter()
            .filter(|scope| {
                !inner
                    .rows
                    .iter()
                    .any(|row| row.desired() && !row.torn_down() && row.scopes.contains(scope))
            })
            .cloned()
            .collect()
    }

    /// The consumer's push intent, in first-request order.
    #[must_use]
    pub(crate) fn intent(&self) -> Vec<CursorScope> {
        self.lock().intent.clone()
    }

    /// Coverage a committed reopen could not restore, in the order it held
    /// push. See the type documentation.
    #[must_use]
    pub(crate) fn owed(&self) -> Vec<CursorScope> {
        self.lock().owed.clone()
    }

    /// Drain the rows that still hold a provider handle and clear the
    /// consumer's intent with them, in one critical section: every caller is
    /// an unsubscribe or a departure, after which nothing should be asked
    /// again. A refused delete hands its row back through
    /// [`restore_orphans`](Self::restore_orphans), which never restores intent.
    #[must_use]
    pub(crate) fn take(&self) -> Vec<RegisteredSubscription> {
        let mut inner = self.lock();
        inner.intent.clear();
        inner.owed.clear();
        inner.refused.clear();
        std::mem::take(&mut inner.rows)
            .into_iter()
            .filter(|record| !record.torn_down())
            .collect()
    }

    /// Retain refused handles as orphans, settling `owed` units of
    /// [`PushDebt::pending`] that these records carried. Retained, the units
    /// are released; refused by the seal, they move to `stranded` together
    /// with any uncounted records, in the same single update, so a departure
    /// reading the debt never counts a handle twice or not at all.
    pub(crate) fn restore_orphans(
        &self,
        restored: Vec<RegisteredSubscription>,
        owed: usize,
    ) -> bool {
        if restored.is_empty() {
            self.settle(owed);
            return true;
        }
        let mut inner = self.lock();
        if self.shutdown.is_cancelled() {
            let count = restored.len();
            self.debt.send_modify(|debt| {
                debt.pending = debt.pending.saturating_sub(owed);
                debt.stranded += count;
            });
            return false;
        }
        inner.rows.extend(restored);
        drop(inner);
        self.settle(owed);
        true
    }

    /// Count `count` replacement handles held outside the registry. In
    /// production every such handle comes from an ask, whose own unit
    /// converts instead (`settle_ask`); tests hand a guard handles directly.
    #[cfg(test)]
    pub(crate) fn owe(&self, count: usize) {
        if count > 0 {
            self.debt.send_modify(|debt| debt.pending += count);
        }
    }

    /// Release `count` pending handles whose ownership was settled: the
    /// registry accepted them, or their delete was confirmed.
    pub(crate) fn settle(&self, count: usize) {
        if count > 0 {
            self.debt
                .send_modify(|debt| debt.pending = debt.pending.saturating_sub(count));
        }
    }

    /// Move `count` pending handles to `stranded`: their owner was dropped
    /// before it could settle them, so nothing will.
    pub(crate) fn strand(&self, count: usize) {
        if count > 0 {
            self.debt.send_modify(|debt| {
                debt.pending = debt.pending.saturating_sub(count);
                debt.stranded += count;
            });
        }
    }

    /// The debt as it stands, one consistent snapshot.
    #[must_use]
    pub(crate) fn debt(&self) -> PushDebt {
        *self.debt.borrow()
    }

    /// Wait until no pending handle and no ask in flight is left, or
    /// `deadline` passes, then return a fresh snapshot. Whatever is still
    /// pending or asked at the deadline is the caller's to count as
    /// unconfirmed.
    pub(crate) async fn debt_settled_by(&self, deadline: tokio::time::Instant) -> PushDebt {
        let mut debt = self.debt.subscribe();
        let _ = tokio::time::timeout_at(
            deadline,
            debt.wait_for(|debt| debt.pending == 0 && debt.asks == 0),
        )
        .await;
        self.debt()
    }

    /// Whether detach has sealed this registry.
    pub(crate) fn is_sealed(&self) -> bool {
        self.shutdown.is_cancelled()
    }

    /// Resolves once detach has sealed this registry.
    pub(crate) async fn sealed(&self) {
        self.shutdown.cancelled().await;
    }

    pub(crate) fn mark_unconfirmed(&self, handle: &SubscriptionHandle) {
        for record in &mut self.lock().rows {
            if &record.handle == handle
                && matches!(
                    record.state,
                    SubscriptionState::Live | SubscriptionState::LiveTeardownDeferred
                )
            {
                record.state = SubscriptionState::LiveTeardownFailed;
            }
        }
    }

    /// Preserve desire if a reopen aborts for another reason. A timer
    /// snapshot of an orphan can only refresh an orphan's hold.
    pub(crate) fn hold_teardown(
        &self,
        snapshot: &RegisteredSubscription,
        until: tokio::time::Instant,
    ) {
        for record in &mut self.lock().rows {
            if record.handle == snapshot.handle
                && !record.torn_down()
                && (snapshot.desired() || !record.desired())
            {
                let until = record
                    .teardown_hold()
                    .map_or(until, |previous| previous.max(until));
                record.state = if record.desired() {
                    SubscriptionState::LiveTeardownHeld(until)
                } else {
                    SubscriptionState::OrphanHeld(until)
                };
            }
        }
    }

    /// A live row whose delete a reopen's bounded teardown never started.
    pub(crate) fn mark_deferred(&self, handle: &SubscriptionHandle) {
        for record in &mut self.lock().rows {
            if &record.handle == handle && record.state == SubscriptionState::Live {
                record.state = SubscriptionState::LiveTeardownDeferred;
            }
        }
    }

    pub(crate) fn mark_torn_down(&self, handle: &SubscriptionHandle) {
        self.lock().rows.retain_mut(|record| {
            if &record.handle != handle {
                return true;
            }
            if record.desired() {
                record.state = SubscriptionState::TornDownAwaitingRecreate;
                true
            } else {
                false
            }
        });
    }

    #[must_use]
    pub(crate) fn orphans(&self) -> Vec<RegisteredSubscription> {
        let now = tokio::time::Instant::now();
        self.lock()
            .rows
            .iter()
            .filter(|record| {
                !record.desired() && record.teardown_hold().is_none_or(|until| until <= now)
            })
            .cloned()
            .collect()
    }

    pub(crate) fn remove_orphan(&self, handle: &SubscriptionHandle) {
        self.lock()
            .rows
            .retain(|record| record.desired() || &record.handle != handle);
    }

    #[must_use]
    pub(crate) fn snapshot(&self) -> Vec<RegisteredSubscription> {
        self.lock().rows.clone()
    }

    /// Install a committed reopen's rows and settle the coverage debt in the
    /// same critical section. `asked` is the scopes the reopen's recreate ask
    /// named, `newly_owed` the ones it could not restore or had to defer
    /// until cursor establishment. Debt the reopen did not ask about
    /// (the scope was not discovered, or the replacement has no push)
    /// or still could not restore keeps its place; an asked scope is settled by
    /// any answer, accepted or refused, and returns to ordinary intent; scopes
    /// owed for the first time follow in ask order; and a scope an installed
    /// desired row accepted is never owed.
    pub(crate) fn replace(
        &self,
        mut replacement: Vec<RegisteredSubscription>,
        asked: &[CursorScope],
        newly_owed: &[CursorScope],
    ) -> Result<(), Vec<RegisteredSubscription>> {
        let mut inner = self.lock();
        if (!replacement.is_empty() || !newly_owed.is_empty()) && self.shutdown.is_cancelled() {
            return Err(replacement);
        }
        // A reattach swaps handles, never what the consumer asked for.
        let mut owed: Vec<CursorScope> = inner
            .owed
            .iter()
            .filter(|scope| !asked.contains(scope) || newly_owed.contains(scope))
            .cloned()
            .collect();
        for scope in newly_owed {
            if !owed.contains(scope) {
                owed.push(scope.clone());
            }
        }
        owed.retain(|scope| {
            !replacement
                .iter()
                .any(|row| row.desired() && row.scopes.contains(scope))
        });
        // The timer can learn a longer hold after the reopen took its
        // snapshot. Merge it into the same carried handle at installation.
        for row in &inner.rows {
            if let Some(until) = row.teardown_hold()
                && let Some(orphan) = replacement
                    .iter_mut()
                    .find(|candidate| !candidate.desired() && candidate.handle == row.handle)
            {
                let until = orphan
                    .teardown_hold()
                    .map_or(until, |previous| previous.max(until));
                orphan.state = SubscriptionState::OrphanHeld(until);
            }
        }
        inner.owed = owed;
        inner.refused.clear();
        inner.rows = replacement;
        Ok(())
    }

    /// Registered handle rows; intent is not counted.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().rows.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn orphan(handle: &str) -> RegisteredSubscription {
        RegisteredSubscription {
            handle: SubscriptionHandle(handle.to_owned()),
            scopes: Vec::new(),
            state: SubscriptionState::Live,
        }
        .into_orphan()
    }

    #[test]
    fn a_late_teardown_failure_does_not_resurrect_a_dead_handle() {
        let registry = SubscriptionRegistry::new(CancellationToken::new());
        let handle = SubscriptionHandle("handle".into());
        assert!(registry.record(&[], Some(handle.clone()), vec![]));
        registry.mark_torn_down(&handle);
        registry.mark_unconfirmed(&handle);
        let records = registry.snapshot();
        assert!(records[0].desired());
        assert!(records[0].torn_down());
        assert!(!records[0].teardown_unconfirmed());
        assert!(registry.take().is_empty());
    }

    /// A live slot's orphans are merged into what is registered.
    #[test]
    fn a_live_slot_keeps_its_restored_orphans() {
        let registry = SubscriptionRegistry::new(CancellationToken::new());
        assert!(registry.record(&[], Some(SubscriptionHandle("wanted".to_owned())), vec![]));
        assert!(registry.restore_orphans(vec![orphan("refused")], 0));
        assert_eq!(registry.len(), 2);
    }

    /// A pending handle refused by the seal moves to `stranded` with its
    /// pending unit released; one retained by a live slot is only released.
    #[test]
    fn a_refused_pending_handle_moves_to_stranded() {
        let shutdown = CancellationToken::new();
        let registry = SubscriptionRegistry::new(shutdown.clone());
        registry.owe(2);
        assert!(registry.restore_orphans(vec![orphan("kept")], 1));
        assert_eq!(
            registry.debt(),
            PushDebt {
                pending: 1,
                ..PushDebt::default()
            }
        );
        shutdown.cancel();
        assert!(!registry.restore_orphans(vec![orphan("late")], 1));
        assert_eq!(
            registry.debt(),
            PushDebt {
                stranded: 1,
                ..PushDebt::default()
            }
        );
    }

    /// Once the slot's token is cancelled, an orphan is refused: detach cancels
    /// before it takes, so a write ordered after the take must see the
    /// cancellation and leave no unreachable cleanup obligation in this slot.
    /// A later attachment has its own registry independently of this check.
    #[test]
    fn a_cancelled_slot_refuses_orphans_and_leaves_no_entry() {
        let shutdown = CancellationToken::new();
        let registry = SubscriptionRegistry::new(shutdown.clone());
        shutdown.cancel();
        // Detach's order: cancel, then take.
        assert!(registry.take().is_empty());
        assert!(!registry.restore_orphans(vec![orphan("late")], 0));
        assert_eq!(registry.len(), 0);
        assert!(
            registry.take().is_empty(),
            "the retired registry contains no unreachable cleanup obligation"
        );
    }

    /// A registration made after detach's take is refused, and leaves no entry.
    #[test]
    fn a_cancelled_slot_refuses_a_new_record_and_leaves_no_entry() {
        let shutdown = CancellationToken::new();
        let registry = SubscriptionRegistry::new(shutdown.clone());
        shutdown.cancel();
        assert!(registry.take().is_empty());
        assert!(!registry.record(
            &[scope("late")],
            Some(SubscriptionHandle("late".to_owned())),
            vec![]
        ));
        assert_eq!(registry.len(), 0);
        assert!(
            registry.intent().is_empty(),
            "a sealed registry takes no intent"
        );
    }

    fn scope(name: &str) -> CursorScope {
        CursorScope::Folder(bifrost_types::FolderId(name.to_owned()))
    }

    /// Intent is what the consumer asked for, not what was accepted: a
    /// subscribe that accepted nothing still records it, overlapping requests
    /// keep first-request order, a reattach's row swap leaves it alone, and
    /// only a take clears it.
    #[test]
    fn intent_outlives_refusal_and_row_swaps_until_a_take() {
        let registry = SubscriptionRegistry::new(CancellationToken::new());
        assert!(registry.record(&[scope("a"), scope("b")], None, vec![]));
        assert_eq!(registry.len(), 0, "no handle, no row");
        assert!(registry.record(
            &[scope("c"), scope("a")],
            Some(SubscriptionHandle("h".to_owned())),
            vec![scope("c")]
        ));
        assert_eq!(registry.intent(), vec![scope("a"), scope("b"), scope("c")]);
        assert!(registry.replace(vec![orphan("swapped")], &[], &[]).is_ok());
        assert_eq!(registry.intent(), vec![scope("a"), scope("b"), scope("c")]);
        let _ = registry.take();
        assert!(registry.intent().is_empty());
    }

    fn live(handle: &str, scopes: &[&str]) -> RegisteredSubscription {
        RegisteredSubscription {
            handle: SubscriptionHandle(handle.to_owned()),
            scopes: scopes.iter().map(|name| scope(name)).collect(),
            state: SubscriptionState::Live,
        }
    }

    /// Coverage debt keeps its order across a reopen that could not ask for
    /// part of it or failed again, first-time debt follows it, an answered ask settles it, a row
    /// always wins over it, and a take clears it.
    #[test]
    fn owed_coverage_settles_only_when_asked_or_restored() {
        let registry = SubscriptionRegistry::new(CancellationToken::new());
        assert!(registry.record(&[scope("a"), scope("b"), scope("c")], None, vec![]));
        assert!(
            registry
                .replace(
                    Vec::new(),
                    &[scope("a"), scope("b")],
                    &[scope("a"), scope("b")]
                )
                .is_ok()
        );
        assert_eq!(registry.owed(), vec![scope("a"), scope("b")]);
        // `b` was not discovered and `a` failed again: both keep their
        // places, and only first-time debt is appended.
        assert!(
            registry
                .replace(
                    Vec::new(),
                    &[scope("a"), scope("c")],
                    &[scope("a"), scope("c")]
                )
                .is_ok()
        );
        assert_eq!(registry.owed(), vec![scope("a"), scope("b"), scope("c")]);
        // An answered ask settles `b` even though only `a` was accepted, and
        // the row that accepted `a` wins over its debt.
        assert!(
            registry
                .replace(vec![live("h", &["a"])], &[scope("a"), scope("b")], &[])
                .is_ok()
        );
        assert_eq!(registry.owed(), vec![scope("c")]);
        // A subscribe that restores `c` settles it between reopens.
        assert!(registry.record(
            &[scope("c")],
            Some(SubscriptionHandle("h2".to_owned())),
            vec![scope("c")]
        ));
        assert!(registry.owed().is_empty());
        assert!(registry.replace(Vec::new(), &[], &[scope("a")]).is_ok());
        let _ = registry.take();
        assert!(registry.owed().is_empty());
    }

    /// A debt-only commit after detach's take is refused like a row install.
    #[test]
    fn a_cancelled_slot_refuses_new_debt() {
        let shutdown = CancellationToken::new();
        let registry = SubscriptionRegistry::new(shutdown.clone());
        shutdown.cancel();
        assert!(registry.take().is_empty());
        assert!(registry.replace(Vec::new(), &[], &[scope("a")]).is_err());
        assert!(registry.owed().is_empty());
    }

    /// A reattach commit landing after detach's take is refused, hands its
    /// records back, and leaves nothing behind; an empty set is never refused.
    #[test]
    fn a_cancelled_slot_refuses_a_replacement_and_returns_the_records() {
        let shutdown = CancellationToken::new();
        let registry = SubscriptionRegistry::new(shutdown.clone());
        shutdown.cancel();
        assert!(registry.take().is_empty());
        let refused = registry
            .replace(vec![orphan("late")], &[], &[])
            .expect_err("a cancelled slot refuses the install");
        assert_eq!(refused.len(), 1);
        assert_eq!(registry.len(), 0);
        assert!(registry.replace(Vec::new(), &[], &[]).is_ok());
    }

    /// A live slot's replacement swaps the whole entry.
    #[test]
    fn a_live_slot_installs_a_replacement() {
        let shutdown = CancellationToken::new();
        let registry = SubscriptionRegistry::new(shutdown.clone());
        assert!(registry.record(&[], Some(SubscriptionHandle("old".to_owned())), vec![]));
        assert!(registry.replace(vec![orphan("new")], &[], &[]).is_ok());
        let held = registry.snapshot();
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].handle, SubscriptionHandle("new".to_owned()));
    }
}

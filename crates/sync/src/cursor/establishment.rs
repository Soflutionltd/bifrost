//! The establishment window: what a fusion walk's change cursor may make
//! durable when delivery was disturbed while the walk's prefix was in flight.
//!
//! An inventory-fusion walk (`multiplexer::fusion`) publishes most of its pages
//! with no checkpoint, so they are never registered and their loss is recorded
//! nowhere. Its terminal `Done` carries the change cursor, which the walk
//! installs in memory at once; live changes then publish successors that fold
//! the `Done` claim. If a receiver that held part of that prefix departs, a later
//! acknowledgement of `Done` or of any
//! successor would make a cursor durable past pages the acknowledger never
//! persisted - and a clean lost page owes no debt, so nothing would re-walk it.
//!
//! The window closes that. It opens before the walk's first send (after any
//! fence the walk's own lineage begin moved) and stays open until a change row
//! of the scope numbered at or above the walk's terminal `Done` is durably
//! written while the window is undisturbed: the consumer persists in order, so
//! that write certifies the whole prefix. A numbered receiver's departure while the window is
//! open voids every change publication of the scope numbered from the window's
//! opening up to the disturbance, retires their registrations (debt carried,
//! nothing left to fold into a later token) and refuses every later change
//! registration of the scope until a fresh walk opens a new window or a reset
//! clears it. A void acknowledgement writes no row and proves nothing.
//!
//! A receiver JOINING is not a disturbance: the receiver already holding the
//! prefix is still live. Acknowledging a cursor certifies the whole prefix in
//! the account's shared durable state.

use std::collections::{HashMap, HashSet};

use bifrost_types::CursorScope;

use super::coverage::PublicationNumber;

/// One scope's establishment state.
#[derive(Debug, Default)]
struct ScopeState {
    window: Option<Window>,
    /// Half-open `[from, to)` ranges of void publication numbers, one per
    /// disturbed attempt. Kept until a reset or lineage begin of the scope
    /// clears them, so a late acknowledgement of a void publication answers
    /// `Withheld` rather than the `AlreadyPersisted` a later row's watermark
    /// would give it.
    void: Vec<(PublicationNumber, PublicationNumber)>,
    /// Void publications answered durable anyway: the disturbance closed
    /// while the store write was pending,
    /// or after the acknowledgement was submitted whole. A retry of that exact
    /// acknowledgement is answered durable, as its first answer was.
    committed: HashSet<PublicationNumber>,
}

#[derive(Debug, Clone, Copy)]
struct Window {
    opened_at: PublicationNumber,
    /// Set when the walk arms its terminal publication; the next change
    /// registration of the scope becomes it.
    terminal_armed: bool,
    terminal: Option<PublicationNumber>,
    disturbed: bool,
    /// Set by a walk whose terminal `Done` proved the whole scope exhausted
    /// (see [`Establishments::authorize_completion`]): the backfill lane
    /// generation the walk read, under which confirming this window earns the
    /// scope its backfill completion marker.
    completion: Option<crate::LaneGeneration>,
}

/// Every scope's establishment state. Lives under the coverage ledger's guard,
/// beside the acknowledgement fences it behaves like.
#[derive(Debug, Default)]
pub(super) struct Establishments {
    scopes: HashMap<CursorScope, ScopeState>,
}

impl Establishments {
    /// Open (or extend) the window for a walk about to send its first page.
    /// `next` is the number the ledger will mint next.
    ///
    /// Opening over an undisturbed, unconfirmed window keeps its `opened_at`:
    /// the previous attempt's registrations may still be outstanding, and a
    /// later disturbance must retire and void them as well. Its terminal is
    /// reset, so a delayed acknowledgement of the previous attempt's `Done`
    /// cannot confirm this one. Opening over a disturbed window starts fresh;
    /// that attempt's range is already void.
    pub(super) fn open(&mut self, scope: &CursorScope, next: PublicationNumber) {
        let state = self.scopes.entry(scope.clone()).or_default();
        let opened_at = match state.window {
            Some(window) if !window.disturbed => window.opened_at,
            _ => next,
        };
        state.window = Some(Window {
            opened_at,
            terminal_armed: false,
            terminal: None,
            disturbed: false,
            completion: None,
        });
    }

    /// The walk's terminal `Done` is a complete, exhaustive inventory of the
    /// whole scope, read under backfill lane `generation`. Confirming the
    /// window then authorizes the scope's backfill completion marker: fusion's
    /// walk announced every id the backfill orchestrator would, so a fused
    /// scope is not inventoried a second time on the next attach.
    pub(super) fn authorize_completion(
        &mut self,
        scope: &CursorScope,
        generation: crate::LaneGeneration,
    ) {
        if let Some(window) = self
            .scopes
            .get_mut(scope)
            .and_then(|state| state.window.as_mut())
            && !window.disturbed
        {
            window.completion = Some(generation);
        }
    }

    /// The walk's next change registration of `scope` is its terminal one.
    pub(super) fn arm_terminal(&mut self, scope: &CursorScope) {
        if let Some(window) = self
            .scopes
            .get_mut(scope)
            .and_then(|state| state.window.as_mut())
        {
            window.terminal_armed = true;
        }
    }

    /// Whether a change registration of `scope` must be refused.
    pub(super) fn disturbed(&self, scope: &CursorScope) -> bool {
        self.scopes
            .get(scope)
            .and_then(|state| state.window)
            .is_some_and(|window| window.disturbed)
    }

    /// A change registration of `scope` was minted as `number`.
    pub(super) fn registered(&mut self, scope: &CursorScope, number: PublicationNumber) {
        if let Some(window) = self
            .scopes
            .get_mut(scope)
            .and_then(|state| state.window.as_mut())
            && window.terminal_armed
        {
            window.terminal_armed = false;
            window.terminal = Some(number);
        }
    }

    /// Disturb every open, undisturbed window. `next` is the number the
    /// ledger will mint next, the exclusive end of each void range. Returns,
    /// per scope, the number from which its change registrations must be
    /// retired.
    pub(super) fn disturb(
        &mut self,
        next: PublicationNumber,
    ) -> Vec<(CursorScope, PublicationNumber)> {
        let mut disturbed = Vec::new();
        for (scope, state) in &mut self.scopes {
            if let Some(window) = state.window.as_mut()
                && !window.disturbed
            {
                window.disturbed = true;
                window.terminal_armed = false;
                state.void.push((window.opened_at, next));
                disturbed.push((scope.clone(), window.opened_at));
            }
        }
        disturbed
    }

    /// Whether this position belongs to the current, still unconfirmed walk.
    pub(super) fn covers(&self, scope: &CursorScope, number: PublicationNumber) -> bool {
        self.scopes
            .get(scope)
            .and_then(|state| state.window)
            .is_some_and(|window| window.opened_at <= number)
    }

    /// Whether a change publication of `scope` numbered `number` is void.
    pub(super) fn void(&self, scope: &CursorScope, number: PublicationNumber) -> bool {
        self.scopes.get(scope).is_some_and(|state| {
            !state.committed.contains(&number)
                && state
                    .void
                    .iter()
                    .any(|(from, to)| *from <= number && number < *to)
        })
    }

    /// A change row of `scope` from publication `number` was durably written.
    ///
    /// A void publication's write lands when the disturbance closed while the
    /// write was pending, or after the acknowledgement was submitted whole and
    /// before the writer reached it (`AckRequest::admitted_whole`); the same
    /// call records an admitted acknowledgement answered `AlreadyPersisted`,
    /// whose own cursor a later row superseded. Either is remembered so a
    /// retry of the same acknowledgement is answered as the first one was.
    /// Otherwise the write
    /// confirms the window when it is at or past the terminal publication and
    /// the window is undisturbed: the consumer persisted the whole prefix.
    ///
    /// Reports whether this write confirmed the window. If the walk also
    /// authorized completion, returns the backfill lane generation under
    /// which the completion marker may be written.
    pub(super) fn committed(
        &mut self,
        scope: &CursorScope,
        number: PublicationNumber,
    ) -> (bool, Option<crate::LaneGeneration>) {
        if self.void(scope, number) {
            if let Some(state) = self.scopes.get_mut(scope) {
                state.committed.insert(number);
            }
            return (false, None);
        }
        let Some(state) = self.scopes.get_mut(scope) else {
            return (false, None);
        };
        let mut confirmed = false;
        let mut completion = None;
        if let Some(window) = state.window
            && !window.disturbed
            && window.terminal.is_some_and(|terminal| number >= terminal)
        {
            confirmed = true;
            completion = window.completion;
            state.window = None;
        }
        if state.window.is_none() && state.void.is_empty() {
            self.scopes.remove(scope);
        }
        (confirmed, completion)
    }

    /// A reset or lineage begin of `scope` moved its fence: every publication
    /// this state judged is fenced anyway, and the scope re-establishes.
    pub(super) fn clear(&mut self, scope: &CursorScope) {
        self.scopes.remove(scope);
    }

    /// An account reset.
    pub(super) fn clear_all(&mut self) {
        self.scopes.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(value: u64) -> PublicationNumber {
        PublicationNumber(value)
    }

    #[test]
    fn an_undisturbed_window_confirms_only_at_its_terminal() {
        let scope = CursorScope::Account;
        let mut state = Establishments::default();
        state.open(&scope, n(10));
        state.registered(&scope, n(11));
        state.arm_terminal(&scope);
        state.registered(&scope, n(12));
        // An intermediate page's row does not confirm the walk.
        state.committed(&scope, n(11));
        assert_eq!(state.disturb(n(13)), vec![(scope.clone(), n(10))]);
        assert!(state.void(&scope, n(12)));
        assert!(state.disturbed(&scope));
    }

    #[test]
    fn the_terminal_row_closes_the_window() {
        let scope = CursorScope::Account;
        let mut state = Establishments::default();
        state.open(&scope, n(10));
        state.arm_terminal(&scope);
        state.registered(&scope, n(12));
        state.committed(&scope, n(12));
        assert!(state.disturb(n(20)).is_empty());
        assert!(!state.void(&scope, n(12)));
        assert!(!state.disturbed(&scope));
    }

    #[test]
    fn reopening_over_an_undisturbed_window_extends_it_back() {
        let scope = CursorScope::Account;
        let mut state = Establishments::default();
        state.open(&scope, n(10));
        state.arm_terminal(&scope);
        state.registered(&scope, n(12));
        state.open(&scope, n(20));
        // The previous attempt's terminal no longer confirms anything.
        state.committed(&scope, n(12));
        assert_eq!(state.disturb(n(25)), vec![(scope.clone(), n(10))]);
        assert!(state.void(&scope, n(12)));
    }

    #[test]
    fn only_an_authorized_window_confirmed_by_its_terminal_earns_completion() {
        let scope = CursorScope::Account;
        let generation = crate::LaneGeneration {
            account_reset: 0,
            lane: 3,
        };
        let mut state = Establishments::default();
        state.open(&scope, n(10));
        state.authorize_completion(&scope, generation);
        state.arm_terminal(&scope);
        state.registered(&scope, n(12));
        assert_eq!(state.committed(&scope, n(11)).1, None);
        assert_eq!(state.committed(&scope, n(12)), (true, Some(generation)));
        // Confirmed once; a later row authorizes nothing.
        assert_eq!(state.committed(&scope, n(13)).1, None);

        // Unauthorized, or reopened after authorization: nothing.
        state.open(&scope, n(20));
        state.authorize_completion(&scope, generation);
        state.open(&scope, n(21));
        state.arm_terminal(&scope);
        state.registered(&scope, n(22));
        assert_eq!(state.committed(&scope, n(22)).1, None);

        // A disturbed window confirms nothing, even its void write that landed.
        state.open(&scope, n(30));
        state.authorize_completion(&scope, generation);
        state.arm_terminal(&scope);
        state.registered(&scope, n(31));
        state.disturb(n(32));
        assert_eq!(state.committed(&scope, n(31)).1, None);
    }

    #[test]
    fn a_void_write_that_landed_stays_answered_as_landed() {
        let scope = CursorScope::Account;
        let mut state = Establishments::default();
        state.open(&scope, n(10));
        state.disturb(n(15));
        assert!(state.void(&scope, n(12)));
        state.committed(&scope, n(12));
        assert!(!state.void(&scope, n(12)));
        assert!(state.void(&scope, n(13)));
        // A fresh walk starts a fresh window; the old range stays void.
        state.open(&scope, n(20));
        assert!(!state.disturbed(&scope));
        assert!(state.void(&scope, n(13)));
        assert!(!state.void(&scope, n(21)));
    }
}

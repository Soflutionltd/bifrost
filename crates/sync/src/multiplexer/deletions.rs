//! Provider deletions raised by the lifecycle reader and not yet handled by
//! the reopen listener, and the discovery revalidations they hold back.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bifrost_types::CursorScope;

/// Per-scope count of provider deletions the lifecycle reader has retired
/// locally whose `ScopeDeleted` the reopen listener has not finished.
///
/// A queued `ScopeCreated` reads the scope's lifecycle epoch when the listener
/// handles it, deliberately, so a folder deleted and created again is not
/// revoked by a read that predates the listener's own bump. An epoch read
/// cannot tell whether a particular deletion was handled, though: with
/// `Deleted`, `Created`, `Deleted` queued, the listener's bump for the first
/// deletion moves the epoch past anything the second one could have marked.
/// So every fresh establishment of a scope declines while this count is
/// nonzero: the folder it would establish is known deleted, and the queued
/// deletion will purge whatever it wrote. A count, not a set, because two
/// deletions of one scope can be queued at once, and handling the first must
/// leave the create between them blocked.
///
/// Only a [`DeletionMark`] moves the count: taken before the scope's local
/// retirement bumps its epoch, released when the listener has handled the
/// deletion it travels with, or when the request is dropped unhandled (a
/// refused or cancelled send, a torn-down queue).
///
/// The mark blocks the admissions that observe it. One that read zero after
/// sampling the epoch is followed by the epoch bump of any mark taken after
/// the read, which its own later epoch rechecks see; work already past its
/// last recheck is revoked by the scope fence the retirement raises after the
/// bump, as before. Between a mark and its bump the deletion is not yet a
/// retirement, so an establishment that passed every check just before the
/// mark can still install in that gap; the listener's handling of the
/// deletion retires it.
///
/// The mark gates establishment decisions and is deliberately not a
/// publication barrier. Publication is ordered against the retirement by the
/// scope fence raise, which `PendingCoverage::with_scope_fence` serializes
/// against every fence-guarded send under the coverage lock. A send admitted
/// between the mark and the raise is ordered before the retirement, exactly
/// like one admitted a moment before the mark: the provider deletion had
/// already happened in both cases, and the retirement and the listener's
/// purge follow it as they would any established folder. Making the mark the
/// barrier would buy nothing a consumer can observe.
///
/// It also holds the reattach discovery revalidations the marks hold back
/// ([`Self::owe_revalidation`]): a replacement's discovery that found a scope
/// whose deletion is pending cannot tell a stale listing from a folder
/// recreated since, so it establishes nothing and owes a second look once the
/// deletions have cleared. They live here, not with the parked scope repairs,
/// because the deletion handler revokes every parked repair of the scope, and
/// this obligation exists precisely to outlive that deletion.
#[derive(Debug, Default)]
pub(crate) struct PendingDeletions {
    state: Mutex<State>,
    /// Wake hint for the reopen listener: an owed revalidation may have become
    /// runnable. A notification with no waiter leaves a permit. The map under
    /// `state` is the source of truth.
    runnable: tokio::sync::Notify,
}

#[derive(Debug, Default)]
struct State {
    counts: HashMap<CursorScope, usize>,
    /// Deletions ever marked per scope. Unlike the count it never returns to
    /// zero, so a sample taken before a provider read tells whether any
    /// deletion was raised during it, even one whose request was then dropped
    /// unhandled. One entry per scope ever deleted, like the registry's
    /// lifecycle epochs.
    revisions: HashMap<CursorScope, DeletionRevision>,
    owed: HashMap<CursorScope, Owed>,
}

/// How many deletions of a scope have ever been marked. See
/// [`PendingDeletions::revision`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct DeletionRevision(u64);

/// A recheck owed for one scope. Each reason is kept independently and
/// merged on every owing, never replaced: a revalidation a cutover owed, the
/// removal proof a provider deletion wants, and a return a creation wants
/// can all stand at once, and settling one leaves the others owed.
#[derive(Debug, Clone, Copy)]
struct Owed {
    /// A replacement's discovery listed the scope while its deletion was
    /// pending: bound to that incarnation. `None` when only `cut` or
    /// `returning` is owed, which bind to whatever incarnation is current.
    generation: Option<crate::types::AccountGeneration>,
    /// A provider deletion was raised: the consumer's projection of the
    /// scope wants a destructive marker proving it absent (a targeted
    /// topology cut) if an account rebaseline is outstanding.
    cut: bool,
    /// A creation of a scope a cut barred: it may be established only after
    /// a marker lists it again.
    returning: bool,
    return_backoff: Option<Duration>,
    /// A failed or timed-out rediscovery's retry time; `None` runs as soon as
    /// the scope has no pending deletion.
    not_before: Option<tokio::time::Instant>,
    /// For a retry: the lifecycle epoch the failed attempt sampled and the
    /// deletion revision it was owed again at. The retry must judge its read
    /// against that epoch, or a retirement landing during the retry delay (a
    /// quarantine) would be read as the scope's current lifecycle and undone.
    /// Forgotten at the claim if a deletion was raised since, whose own
    /// handling legitimately moved the epoch.
    since: Option<(crate::cursor::LifecycleEpoch, DeletionRevision)>,
}

/// [`PendingDeletions::snapshot`]: per marked scope, its revision and whether
/// a deletion of it was pending.
#[derive(Debug, Default)]
pub(crate) struct DeletionSnapshot {
    scopes: HashMap<CursorScope, (DeletionRevision, bool)>,
}

impl DeletionSnapshot {
    /// Whether a deletion of `scope` was pending at the snapshot, or has been
    /// raised since according to `now`, whether or not it is still pending.
    pub(crate) fn touched_since(&self, scope: &CursorScope, now: &PendingDeletions) -> bool {
        let (seen, was_pending) = self.scopes.get(scope).copied().unwrap_or_default();
        was_pending || now.pending(scope) || now.revision(scope) != seen
    }
}

/// [`PendingDeletions::hold`].
pub(crate) struct HeldDeletions<'a>(std::sync::MutexGuard<'a, State>);

impl HeldDeletions<'_> {
    /// [`DeletionSnapshot::touched_since`], read under the held state.
    pub(crate) fn touched_since(&self, snapshot: &DeletionSnapshot, scope: &CursorScope) -> bool {
        let (seen, was_pending) = snapshot.scopes.get(scope).copied().unwrap_or_default();
        was_pending
            || self.0.counts.contains_key(scope)
            || self.0.revisions.get(scope).copied().unwrap_or_default() != seen
    }
}

/// A revalidation the listener claimed: the scope, the incarnation whose
/// discovery owed it, and the scope's deletion revision read in the same
/// critical section that found the count at zero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Revalidation {
    pub(crate) scope: CursorScope,
    /// The incarnation whose discovery owed a revalidation, if one did.
    pub(crate) generation: Option<crate::types::AccountGeneration>,
    /// A removal proof is owed (see [`Owed::cut`]).
    pub(crate) cut: bool,
    /// A return is owed (see [`Owed::returning`]).
    pub(crate) returning: bool,
    return_backoff: Option<Duration>,
    pub(crate) revision: DeletionRevision,
    /// The lifecycle epoch a failed earlier attempt sampled, when no deletion
    /// was raised since: the scope's epoch must still be this one.
    pub(crate) epoch: Option<crate::cursor::LifecycleEpoch>,
}

impl PendingDeletions {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether a deletion of `scope` is raised and not yet handled.
    pub(crate) fn pending(&self, scope: &CursorScope) -> bool {
        self.lock().counts.contains_key(scope)
    }

    /// The number of deletions of `scope` ever marked. Compare two reads to
    /// learn whether a deletion was raised between them, whether or not it
    /// has been handled or dropped since.
    pub(crate) fn revision(&self, scope: &CursorScope) -> DeletionRevision {
        self.lock()
            .revisions
            .get(scope)
            .copied()
            .unwrap_or_default()
    }

    /// Every scope's deletion state at once, for a caller that learns which
    /// scopes it needs only after a provider read: each marked scope's
    /// revision, and whether a deletion of it is pending now. A scope absent
    /// here has never been marked.
    pub(crate) fn snapshot(&self) -> DeletionSnapshot {
        let state = self.lock();
        DeletionSnapshot {
            scopes: state
                .revisions
                .iter()
                .map(|(scope, revision)| {
                    (scope.clone(), (*revision, state.counts.contains_key(scope)))
                })
                .collect(),
        }
    }

    /// Record one deletion of `scope`, released when the mark drops.
    ///
    /// It also owes the scope a removal-proof recheck (`Owed::cut`), in
    /// this same critical section, so the obligation outlives a deletion
    /// request dropped unhandled. Whether a cut is actually wanted (an
    /// account rebaseline outstanding, a consumer that may hold the scope)
    /// is judged when the listener runs it.
    pub(crate) fn mark(self: &Arc<Self>, scope: CursorScope) -> DeletionMark {
        let mut state = self.lock();
        *state.counts.entry(scope.clone()).or_insert(0) += 1;
        state.revisions.entry(scope.clone()).or_default().0 += 1;
        Self::merge(
            &mut state,
            scope.clone(),
            Owed {
                generation: None,
                cut: true,
                returning: false,
                return_backoff: None,
                not_before: None,
                since: None,
            },
        );
        drop(state);
        DeletionMark {
            deletions: Arc::clone(self),
            scope,
        }
    }

    /// Owe a rediscovery of `scope` to the incarnation `generation`, runnable
    /// once no deletion of the scope is pending. A newer owing replaces an
    /// older one: only the installed incarnation's discovery counts.
    pub(crate) fn owe_revalidation(
        &self,
        scope: CursorScope,
        generation: crate::types::AccountGeneration,
    ) {
        self.owe(
            scope,
            Owed {
                generation: Some(generation),
                cut: false,
                returning: false,
                return_backoff: None,
                not_before: None,
                since: None,
            },
        );
    }

    /// Owe a return of `scope`, which a creation reported while a topology
    /// cut held it barred: a fresh discovery must list it, and its marker go
    /// out, before anything establishes it.
    pub(crate) fn owe_return(&self, scope: CursorScope) {
        self.owe(
            scope,
            Owed {
                generation: None,
                cut: false,
                returning: true,
                return_backoff: None,
                not_before: None,
                since: None,
            },
        );
    }

    /// Owe `revalidation` again because a deletion was raised during it:
    /// runnable once no deletion of its scope is pending, judged afresh.
    pub(crate) fn reowe(&self, revalidation: Revalidation) {
        let mut owed = Self::reasons(&revalidation, None, None);
        owed.return_backoff = None;
        self.owe(revalidation.scope, owed);
    }

    /// Owe `revalidation` again after its provider read failed, runnable at
    /// `not_before` and judged against the lifecycle `epoch` this attempt
    /// sampled, unless a deletion is raised meanwhile.
    pub(crate) fn retry(
        &self,
        revalidation: Revalidation,
        not_before: tokio::time::Instant,
        epoch: crate::cursor::LifecycleEpoch,
    ) {
        let since = Some((epoch, revalidation.revision));
        let owed = Self::reasons(&revalidation, Some(not_before), since);
        self.owe(revalidation.scope, owed);
    }

    /// Owe `revalidation`'s reasons again at `not_before`, with no epoch
    /// binding: a removal proof awaiting its acknowledgement, or a cut
    /// whose read left the scope `Unknown`.
    pub(crate) fn defer(&self, revalidation: Revalidation, not_before: tokio::time::Instant) {
        let owed = Self::reasons(&revalidation, Some(not_before), None);
        self.owe(revalidation.scope, owed);
    }

    /// Pace repeated discovery reads that cannot place a returning folder.
    pub(crate) fn defer_unclassified_return(
        &self,
        mut revalidation: Revalidation,
        base: Duration,
    ) -> tokio::time::Instant {
        // Users expect recreated folders to appear when discovery can place
        // them. Keep looking, with a bounded wait to spare the provider and
        // other folders repeated reads for a permanently unclassified one.
        let delay = (revalidation.return_backoff.unwrap_or(base) * 2).min(Duration::from_secs(300));
        revalidation.return_backoff = Some(delay);
        let at = tokio::time::Instant::now() + delay;
        self.defer(revalidation, at);
        at
    }

    fn reasons(
        revalidation: &Revalidation,
        not_before: Option<tokio::time::Instant>,
        since: Option<(crate::cursor::LifecycleEpoch, DeletionRevision)>,
    ) -> Owed {
        Owed {
            generation: revalidation.generation,
            cut: revalidation.cut,
            returning: revalidation.returning,
            return_backoff: revalidation
                .return_backoff
                .filter(|_| revalidation.returning),
            not_before,
            since,
        }
    }

    fn owe(&self, scope: CursorScope, owed: Owed) {
        let mut state = self.lock();
        let runnable = !state.counts.contains_key(&scope);
        Self::merge(&mut state, scope, owed);
        drop(state);
        if runnable {
            self.runnable.notify_one();
        }
    }

    /// Merge `owed` into the scope's record. Reasons accumulate; a newer
    /// revalidation's incarnation replaces an older one (only the installed
    /// incarnation's discovery counts); the earlier retry time wins, an
    /// immediate owing beating any delay; the newest epoch binding wins.
    fn merge(state: &mut State, scope: CursorScope, owed: Owed) {
        match state.owed.get_mut(&scope) {
            None => {
                state.owed.insert(scope, owed);
            }
            Some(existing) => {
                existing.generation = owed.generation.or(existing.generation);
                existing.cut |= owed.cut;
                existing.returning |= owed.returning;
                existing.not_before = match (existing.not_before, owed.not_before) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    _ => None,
                };
                if owed.not_before.is_none() {
                    existing.return_backoff = None;
                }
                existing.since = owed.since;
            }
        }
    }

    /// Take every owed revalidation that is runnable now: its scope has no
    /// pending deletion and its retry time, if any, has passed. Each carries
    /// the scope's deletion revision read in this same critical section, so a
    /// deletion marked after the claim is always visible as a moved revision.
    pub(crate) fn take_runnable(&self) -> Vec<Revalidation> {
        let now = tokio::time::Instant::now();
        let mut state = self.lock();
        let ready: Vec<CursorScope> = state
            .owed
            .iter()
            .filter(|(scope, owed)| {
                !state.counts.contains_key(*scope)
                    && owed.not_before.is_none_or(|until| until <= now)
            })
            .map(|(scope, _)| scope.clone())
            .collect();
        ready
            .into_iter()
            .filter_map(|scope| {
                let owed = state.owed.remove(&scope)?;
                let revision = state.revisions.get(&scope).copied().unwrap_or_default();
                let epoch = owed
                    .since
                    .filter(|(_, owed_at)| *owed_at == revision)
                    .map(|(epoch, _)| epoch);
                Some(Revalidation {
                    scope,
                    generation: owed.generation,
                    cut: owed.cut,
                    returning: owed.returning,
                    return_backoff: owed.return_backoff,
                    revision,
                    epoch,
                })
            })
            .collect()
    }

    /// Hold the deletion state across a commit: no deletion can be marked
    /// until the guard drops, so one marked is ordered wholly before the
    /// guard's checks (and seen by them) or wholly after the commit. Take it
    /// last (registry, then delivery, then this) and hold no lock taken
    /// after it but the commit's own registry, coverage and retirement work.
    pub(crate) fn hold(&self) -> HeldDeletions<'_> {
        HeldDeletions(self.lock())
    }

    /// Wait for a hint that an owed revalidation may have become runnable.
    pub(crate) async fn runnable(&self) {
        self.runnable.notified().await;
    }

    /// Hint the listener to look again, for a retry whose time has come.
    pub(crate) fn wake(&self) {
        self.runnable.notify_one();
    }
}

/// One raised deletion's claim on [`PendingDeletions`]. It travels inside the
/// deletion's reopen request, so whichever way the request ends - handled by
/// the listener, refused by a closed queue, dropped with a cancelled send or a
/// torn-down queue - the claim ends with it and no plain `ScopeDeleted` can
/// consume another deletion's claim. The last claim of a scope to end makes
/// any revalidation owed for it runnable, however its request ended.
///
/// A request that ends without reaching the listener loses the deletion's
/// durable purge, and nothing here owes it again. That is not a hole a debt
/// held in this struct could fill: a reattach never cancels a send already
/// under way (the reader notices a new generation only at its next stream
/// pull), so the send is cancelled only when the multiplexer exits at
/// detach or shutdown, and refused only once the listener's queue has closed.
/// In both cases the listener and the writer behind it are stopping, and a
/// deletion still queued, not yet dispatched, is lost in the same way.
#[derive(Debug)]
pub(crate) struct DeletionMark {
    deletions: Arc<PendingDeletions>,
    scope: CursorScope,
}

impl Drop for DeletionMark {
    fn drop(&mut self) {
        let mut state = self.deletions.lock();
        let mut cleared = false;
        if let Some(count) = state.counts.get_mut(&self.scope) {
            *count -= 1;
            if *count == 0 {
                state.counts.remove(&self.scope);
                cleared = true;
            }
        }
        let wake = cleared && state.owed.contains_key(&self.scope);
        drop(state);
        if wake {
            self.deletions.runnable.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scope_stays_pending_until_its_last_mark_drops() {
        let deletions = Arc::new(PendingDeletions::default());
        let scope = CursorScope::Account;
        let first = deletions.mark(scope.clone());
        let second = deletions.mark(scope.clone());
        drop(first);
        assert!(
            deletions.pending(&scope),
            "a second deletion is still queued"
        );
        drop(second);
        assert!(!deletions.pending(&scope));
        assert!(
            deletions.lock().counts.is_empty(),
            "no count outlives its marks"
        );
        assert_eq!(deletions.revision(&scope), DeletionRevision(2));
    }

    /// An owed revalidation is held back until the LAST pending deletion of
    /// its scope clears: the first of two must not release it.
    #[tokio::test]
    async fn a_revalidation_runs_only_once_the_last_mark_clears() {
        let deletions = Arc::new(PendingDeletions::default());
        let scope = CursorScope::Account;
        let generation = crate::types::AccountGeneration::for_test(1);
        let first = deletions.mark(scope.clone());
        let second = deletions.mark(scope.clone());
        deletions.owe_revalidation(scope.clone(), generation);
        assert!(deletions.take_runnable().is_empty());
        drop(first);
        assert!(deletions.take_runnable().is_empty());
        drop(second);
        let taken = deletions.take_runnable();
        assert_eq!(
            taken,
            [Revalidation {
                scope: scope.clone(),
                generation: Some(generation),
                // Each mark owed a removal proof too, merged, not replaced.
                cut: true,
                returning: false,
                return_backoff: None,
                revision: DeletionRevision(2),
                epoch: None,
            }]
        );
        assert!(deletions.take_runnable().is_empty(), "claimed once");
    }

    /// An obligation owed with no deletion pending (the mark dropped before
    /// the cutover published it) is runnable at once, and wakes the listener.
    #[tokio::test]
    async fn an_obligation_owed_after_its_mark_dropped_is_runnable_and_wakes() {
        let deletions = Arc::new(PendingDeletions::default());
        let scope = CursorScope::Account;
        drop(deletions.mark(scope.clone()));
        deletions.owe_revalidation(scope.clone(), crate::types::AccountGeneration::for_test(1));
        tokio::time::timeout(std::time::Duration::from_secs(1), deletions.runnable())
            .await
            .expect("owing a runnable obligation leaves a wake");
        assert_eq!(deletions.take_runnable().len(), 1);
    }
}

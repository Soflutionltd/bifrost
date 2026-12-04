//! Provider deletions raised by the lifecycle reader and not yet handled by
//! the reopen listener.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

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
#[derive(Debug, Default)]
pub(crate) struct PendingDeletions(Mutex<HashMap<CursorScope, usize>>);

impl PendingDeletions {
    /// Whether a deletion of `scope` is raised and not yet handled.
    pub(crate) fn pending(&self, scope: &CursorScope) -> bool {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(scope)
    }

    /// Record one deletion of `scope`, released when the mark drops.
    pub(crate) fn mark(self: &Arc<Self>, scope: CursorScope) -> DeletionMark {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(scope.clone())
            .or_insert(0) += 1;
        DeletionMark {
            deletions: Arc::clone(self),
            scope,
        }
    }
}

/// One raised deletion's claim on [`PendingDeletions`]. It travels inside the
/// deletion's reopen request, so whichever way the request ends - handled by
/// the listener, refused by a closed queue, dropped with a cancelled send or a
/// torn-down queue - the claim ends with it and no plain `ScopeDeleted` can
/// consume another deletion's claim.
#[derive(Debug)]
pub(crate) struct DeletionMark {
    deletions: Arc<PendingDeletions>,
    scope: CursorScope,
}

impl Drop for DeletionMark {
    fn drop(&mut self) {
        let mut pending = self
            .deletions
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(count) = pending.get_mut(&self.scope) {
            *count -= 1;
            if *count == 0 {
                pending.remove(&self.scope);
            }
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
            deletions.0.lock().unwrap().is_empty(),
            "no entry outlives its marks"
        );
    }
}

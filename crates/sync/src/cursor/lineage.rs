//! Scope lineage: the durable authority behind `Change::MembershipGeneration`.
//!
//! A membership whose server renumbers it (an IMAP folder whose UIDVALIDITY
//! changes) is retired by a consumer-applied predicate the engine announces.
//! The announcement is destructive, so the engine must never announce a
//! generation out of order, across a process restart included. A lineage is
//! what makes that hold:
//!
//! - Every generation change of a scope begins a NEW lineage: a fresh random
//!   id together with the generation, written durably BEFORE the first
//!   publication that announces it, in one store operation that also deletes
//!   the scope's change cursor and backfill rows (every row of the store then
//!   belongs to the current lineage).
//! - Every acknowledgement receipt carries the lineage id it was minted under,
//!   and the writer refuses a receipt of another lineage before it touches a
//!   claim or the ledger. A consumer replaying an old G receipt after the
//!   engine moved G -> H -> G therefore cannot reinstate a position whose rows
//!   the H announcement swept.
//! - A same-generation repair keeps its lineage and every row.
//!
//! The id is 128 random bits rather than a counter: an account clear deletes
//! every lineage, and a counter restarting there would let an old receipt's id
//! come back. Non-reuse is probabilistic, which is the strength the contract
//! claims.

use bifrost_types::{
    Change, CursorScope, IdentityGeneration, MembershipGeneration, MembershipScope,
};

/// One begun lineage's identity. Compared for equality only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LineageId(pub [u8; 16]);

impl LineageId {
    /// A new id, never handed out before (probabilistically).
    #[must_use]
    pub fn mint() -> Self {
        Self(uuid::Uuid::new_v4().into_bytes())
    }
}

/// The durable lineage of one scope: which generation the engine last began
/// announcing, and the id every write of that lineage carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopeLineage {
    pub id: LineageId,
    pub generation: IdentityGeneration,
}

/// What the coverage ledger knows about a scope's lineage. The writer is the
/// only author; the ledger mirrors it so a publication is checked in the same
/// critical section as its fence and its send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LineageGate {
    /// A begin is in flight, or its store write failed and may or may not
    /// have committed. Nothing may publish or register until the writer reads
    /// the lineage again. (An account clear drops the entry instead: see
    /// `PendingCoverage::forget_lineages`.)
    Unknown,
    /// Read from the store: the scope has no lineage.
    Absent,
    /// The scope's current lineage.
    Present(ScopeLineage),
}

/// The exclusive establishment owner of one scope.
///
/// Two kinds of holder. The account's recovery paths (scoped restart,
/// establish-if-absent, reattach - all serialized by the reopen lock) take it
/// PREEMPTING. The deferred-attach worker, which runs outside the reopen lock
/// and can sit on a provider stream that never yields, takes it PREEMPTIBLY:
/// its walk runs under a token a preempting acquirer cancels, so a wedged
/// cold-start walk on an account being replaced can never hold the reopen lock
/// hostage. A preempted walk stops at its next provider poll, releases the
/// owner, and queues its scope again; when it next gets the owner it finds the
/// scope established, or walks it afresh.
#[derive(Debug, Default)]
pub(crate) struct EstablishmentOwner {
    lock: std::sync::Arc<tokio::sync::Mutex<()>>,
    state: std::sync::Mutex<OwnerState>,
}

/// The preemption bookkeeping, under one std mutex so a preemptor and a
/// preemptible acquirer cannot interleave between "look at the holder" and
/// "become the holder".
#[derive(Debug, Default)]
struct OwnerState {
    /// The preemptible holder's walk token, while one holds the lock.
    holder: Option<tokio_util::sync::CancellationToken>,
    /// Preempting acquirers waiting for the lock. A preemptible acquirer that
    /// gets the lock while one waits starts with its token already cancelled,
    /// so it yields at once instead of running a walk the preemptor would then
    /// wait out - the lock being fair does not order an acquirer that queued
    /// before the preemptor did.
    preempting: usize,
}

/// Decrements `preempting` when a preempting acquisition ends, cancelled or not.
struct Preempting<'a>(&'a std::sync::Mutex<OwnerState>);

impl Drop for Preempting<'_> {
    fn drop(&mut self) {
        let mut state = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.preempting = state.preempting.saturating_sub(1);
    }
}

impl EstablishmentOwner {
    fn state(&self) -> std::sync::MutexGuard<'_, OwnerState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Take the owner for a walk another establishment may preempt. The walk
    /// must stop when the returned token (a child of `parent`) is cancelled -
    /// which it already is if a preempting acquirer is waiting.
    pub(crate) async fn acquire_preemptible(
        &self,
        parent: &tokio_util::sync::CancellationToken,
    ) -> (
        tokio::sync::OwnedMutexGuard<()>,
        tokio_util::sync::CancellationToken,
    ) {
        let guard = std::sync::Arc::clone(&self.lock).lock_owned().await;
        let token = parent.child_token();
        let mut state = self.state();
        if state.preempting > 0 {
            token.cancel();
        }
        state.holder = Some(token.clone());
        drop(state);
        (guard, token)
    }

    /// Take the owner, preempting a preemptible holder first, and any that
    /// acquires while this waits.
    pub(crate) async fn acquire_preempting(&self) -> tokio::sync::OwnedMutexGuard<()> {
        let pending = {
            let mut state = self.state();
            state.preempting += 1;
            if let Some(holder) = state.holder.take() {
                holder.cancel();
            }
            Preempting(&self.state)
        };
        let guard = std::sync::Arc::clone(&self.lock).lock_owned().await;
        drop(pending);
        guard
    }
}

/// The membership a scope's generation retires, if the scope has one the
/// engine announces for. Only a folder cursor names exactly one membership; a
/// wider cursor (account, type, query) carries no single generation, so an
/// identity stamp on its pages is evidence only and is never announced.
#[must_use]
pub fn announced_membership(scope: &CursorScope) -> Option<MembershipScope> {
    match scope {
        CursorScope::Folder(folder) => Some(MembershipScope::Folder(folder.clone())),
        _ => None,
    }
}

/// The generation a publication of `scope` carries, if the engine announces
/// for that scope at all.
#[must_use]
pub fn announced_generation(
    scope: &CursorScope,
    identity: Option<&IdentityGeneration>,
) -> Option<IdentityGeneration> {
    announced_membership(scope).and(identity.cloned())
}

/// The retirement change carried at the head of every announcing batch.
#[must_use]
pub fn announcement(scope: &CursorScope, generation: &IdentityGeneration) -> Option<Change> {
    announced_membership(scope).map(|membership| {
        Change::MembershipGeneration(MembershipGeneration {
            membership,
            generation: generation.clone(),
        })
    })
}

impl LineageGate {
    /// Admit a publication announcing `announced` (`None`: announcing nothing)
    /// and answer the lineage id its receipt carries.
    ///
    /// `None` gate (no entry) means the scope never took part: only a
    /// publication that announces nothing passes.
    pub(crate) fn admit(
        gate: Option<&Self>,
        announced: Option<&IdentityGeneration>,
    ) -> Result<Option<LineageId>, ()> {
        match (gate, announced) {
            (None | Some(Self::Absent), None) => Ok(None),
            (Some(Self::Present(lineage)), Some(generation))
                if &lineage.generation == generation =>
            {
                Ok(Some(lineage.id))
            }
            _ => Err(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn generation(n: u8) -> IdentityGeneration {
        IdentityGeneration(vec![n])
    }

    #[test]
    fn the_gate_admits_only_the_present_generation_and_untracked_silence() {
        let lineage = ScopeLineage {
            id: LineageId::mint(),
            generation: generation(1),
        };
        let present = LineageGate::Present(lineage.clone());
        assert_eq!(
            LineageGate::admit(Some(&present), Some(&generation(1))),
            Ok(Some(lineage.id))
        );
        assert!(LineageGate::admit(Some(&present), Some(&generation(2))).is_err());
        assert!(LineageGate::admit(Some(&present), None).is_err());
        assert!(LineageGate::admit(Some(&LineageGate::Unknown), None).is_err());
        assert!(LineageGate::admit(Some(&LineageGate::Unknown), Some(&generation(1))).is_err());
        assert_eq!(
            LineageGate::admit(Some(&LineageGate::Absent), None),
            Ok(None)
        );
        assert!(LineageGate::admit(Some(&LineageGate::Absent), Some(&generation(1))).is_err());
        assert_eq!(LineageGate::admit(None, None), Ok(None));
        assert!(LineageGate::admit(None, Some(&generation(1))).is_err());
        assert_ne!(LineageId::mint(), LineageId::mint());
    }

    /// A recovery path never waits on a preemptible holder's walk: taking the
    /// owner cancels that walk's token, then queues for the lock the walk
    /// releases when it stops.
    #[tokio::test]
    async fn a_preempting_acquirer_cancels_the_preemptible_holder() {
        let owner = std::sync::Arc::new(EstablishmentOwner::default());
        let parent = tokio_util::sync::CancellationToken::new();
        let (held, walk) = owner.acquire_preemptible(&parent).await;
        let preempting = {
            let owner = std::sync::Arc::clone(&owner);
            tokio::spawn(async move { owner.acquire_preempting().await })
        };
        walk.cancelled().await;
        assert!(!parent.is_cancelled(), "only the walk is preempted");
        assert!(!preempting.is_finished());
        drop(held);
        let _taken = preempting.await.expect("preempting acquirer");
    }

    /// The race the pending count closes: a preemptible acquirer that gets
    /// the lock while a preemptor is already waiting (here: queued behind a
    /// third holder) starts preempted, rather than running a walk the
    /// preemptor would wait out.
    #[tokio::test]
    async fn a_preemptible_acquirer_behind_a_waiting_preemptor_starts_preempted() {
        let owner = std::sync::Arc::new(EstablishmentOwner::default());
        let first = std::sync::Arc::clone(&owner.lock).lock_owned().await;
        let preemptible = {
            let owner = std::sync::Arc::clone(&owner);
            tokio::spawn(async move {
                owner
                    .acquire_preemptible(&tokio_util::sync::CancellationToken::new())
                    .await
            })
        };
        tokio::task::yield_now().await;
        let preempting = {
            let owner = std::sync::Arc::clone(&owner);
            tokio::spawn(async move { owner.acquire_preempting().await })
        };
        tokio::task::yield_now().await;
        drop(first);
        let (held, walk) = preemptible.await.expect("preemptible acquirer");
        assert!(walk.is_cancelled(), "it starts preempted");
        drop(held);
        let _taken = preempting.await.expect("preempting acquirer");
    }

    #[test]
    fn only_a_folder_scope_announces() {
        let folder = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
        assert!(announcement(&folder, &generation(1)).is_some());
        assert!(announcement(&CursorScope::Account, &generation(1)).is_none());
        assert_eq!(
            announced_generation(&CursorScope::Account, Some(&generation(1))),
            None
        );
        assert_eq!(
            announced_generation(&folder, Some(&generation(1))),
            Some(generation(1))
        );
    }
}

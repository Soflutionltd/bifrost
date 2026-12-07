//! Continuation validation: positive proof, from a live drive, that a
//! scope's installed continuation covered changes through a frontier.
//!
//! A live drive that ends with a provider `CaughtUp` certificate, whose
//! terminal publication reached a numbered receiver with no delivery gap in
//! that drive, records the certificate here against the exact entry it
//! installed (or, for a checkpoint-free terminal, the entry it leased), under
//! the registry write lock, the drive generation and the fence it published
//! under. A cutover replaces the registry state wholesale, a delete drops the
//! scope, and a gap restarts the chain, so a stale record never answers for a
//! current entry: [`CursorRegistry::current_validation`] recomputes the key
//! from the current state and compares.
//!
//! The latest certificate validates a carried continuation for the
//! rebaseline parent's children proof. It no longer authorizes an End: an
//! End splices the provider's rebased cursor and drops the scope's
//! certificates in that cut (`CursorRegistry::splice_rebaseline`), so only a
//! drive of the rebased chain can validate the repaired child.

use bifrost_types::{CursorScope, LiveFrontier};

use super::{
    CursorRegistry, DriveGeneration, LaneGeneration, RegisteredCursor, RowTag, ScopeFence,
    ScopeIncarnation,
};

/// The identity of an installed continuation that survives cursor
/// advancement: the registry membership, the lane, and the row-ancestry
/// chain. A delete and reinsertion, a lane reset or a chain restart (a
/// publication that reached no numbered receiver) changes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ContinuationAnchor {
    pub(crate) incarnation: ScopeIncarnation,
    pub(crate) lane_generation: LaneGeneration,
    pub(crate) chain_epoch: u64,
}

/// The installed-view key of one incarnation: the anchor plus the registry
/// generation and the scope fence. A cutover moves the generation; a reset
/// moves the fence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ContinuationKey {
    pub(crate) generation: DriveGeneration,
    pub(crate) fence: ScopeFence,
    pub(crate) anchor: ContinuationAnchor,
}

/// One recorded certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Validation {
    pub(crate) key: ContinuationKey,
    pub(crate) frontier: LiveFrontier,
    /// The chain tag of the certified terminal's position, for a
    /// checkpoint-bearing terminal.
    pub(crate) position: Option<RowTag>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct Validations {
    latest: Option<Validation>,
}

impl Validations {
    fn note(&mut self, validation: Validation) {
        self.latest = Some(match self.latest {
            Some(held)
                if held.key == validation.key
                    && held.frontier.covered_through() > validation.frontier.covered_through() =>
            {
                held
            }
            _ => validation,
        });
    }
}

fn anchor_of(
    entry: &RegisteredCursor,
    incarnation: Option<ScopeIncarnation>,
) -> Option<ContinuationAnchor> {
    Some(ContinuationAnchor {
        incarnation: incarnation?,
        lane_generation: entry.lane_generation?,
        chain_epoch: entry.chain?.tag.epoch,
    })
}

impl CursorRegistry {
    /// The current key of `scope`'s installed continuation, under `fence`
    /// (the caller's coverage reading). `None` without an installed entry
    /// that carries a lane generation and a chain.
    fn key_locked(
        &self,
        state: &super::RegistryState,
        scope: &CursorScope,
        fence: ScopeFence,
    ) -> Option<(ContinuationKey, RegisteredCursor)> {
        let entry = state.cursors.get(scope)?;
        let anchor = anchor_of(entry, state.incarnations.get(scope).copied())?;
        let generation = self.drive_generation_locked(state, scope);
        Some((
            ContinuationKey {
                generation,
                fence,
                anchor,
            },
            entry.clone(),
        ))
    }

    /// Record a live drive's certificate. Refused unless the drive's
    /// generation is current, `expected` is still the registered entry
    /// whole, and the scope fence is still the one the drive published under.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_validation(
        &self,
        scope: &CursorScope,
        generation: DriveGeneration,
        expected: &RegisteredCursor,
        fence: ScopeFence,
        coverage: &super::PendingCoverage,
        frontier: LiveFrontier,
        position: Option<RowTag>,
    ) -> bool {
        let mut state = self.state.write().expect("poisoned");
        let current = coverage.scope_fence(scope);
        let Some((key, entry)) = self.key_locked(&state, scope, current) else {
            return false;
        };
        // An entry whose cursor lost continuity proves nothing, whatever its
        // provider claimed: the certificate would outlive the baseline it
        // spoke for.
        if key.generation != generation
            || current != fence
            || &entry != expected
            || entry.continuity_lost
        {
            return false;
        }
        state
            .validations
            .entry(scope.clone())
            .or_default()
            .note(Validation {
                key,
                frontier,
                position,
            });
        drop(state);
        self.continuation.notify_waiters();
        true
    }

    /// Every scope's current certificate (any kind) in ONE registry read, so
    /// a decision over several scopes sees them at one cut rather than each
    /// at its own moment.
    pub(crate) fn current_validations(
        &self,
        coverage: &super::PendingCoverage,
    ) -> std::collections::HashMap<CursorScope, Validation> {
        let state = self.state.read().expect("poisoned");
        state
            .validations
            .iter()
            .filter_map(|(scope, held)| {
                let (key, _) = self.key_locked(&state, scope, coverage.scope_fence(scope))?;
                let latest = held.latest?;
                (latest.key == key).then(|| (scope.clone(), latest))
            })
            .collect()
    }

    /// The current key of `scope`'s installed continuation and the entry it
    /// describes.
    pub(crate) fn continuation_key(
        &self,
        scope: &CursorScope,
        coverage: &super::PendingCoverage,
    ) -> Option<(ContinuationKey, RegisteredCursor)> {
        let state = self.state.read().expect("poisoned");
        self.key_locked(&state, scope, coverage.scope_fence(scope))
    }

    /// Run `f` under the registry write lock with `scope`'s current key and
    /// entry: the cut a rebaseline Begin, page or End is published in, so a
    /// cutover, reinstall or reset either precedes it (and `f` sees the new
    /// key) or follows the publication. Lock order registry, then delivery,
    /// then coverage, as every live publication takes them.
    pub(crate) fn with_continuation<R>(
        &self,
        scope: &CursorScope,
        coverage: &super::PendingCoverage,
        f: impl FnOnce(Option<(ContinuationKey, &RegisteredCursor)>) -> R,
    ) -> R {
        let state = self.state.write().expect("poisoned");
        let keyed = self.key_locked(&state, scope, coverage.scope_fence(scope));
        f(keyed.as_ref().map(|(key, entry)| (*key, entry)))
    }

    /// A rebaseline End's splice, in one registry write cut (ruling 13 of
    /// the consumer rebaseline design): `admit` judges the current key and
    /// entry; `publish` sends the End carrying the rebased cursor at the
    /// entry's next chain position and answers whether a receiver took it;
    /// only then is `rebased` installed at that position, and the scope's
    /// recorded certificates are dropped, so a certificate of the pre-splice
    /// continuation never validates the repaired child. Answers the position
    /// and what `publish` answered, or `None` when `admit` refused.
    pub(crate) fn splice_rebaseline<R>(
        &self,
        scope: &CursorScope,
        coverage: &super::PendingCoverage,
        rebased: bifrost_types::ChangeCursor,
        admit: impl FnOnce(ContinuationKey, &RegisteredCursor) -> bool,
        publish: impl FnOnce(super::ChainPosition, Option<LaneGeneration>) -> Option<R>,
    ) -> Option<(super::ChainPosition, Option<R>)> {
        let mut state = self.state.write().expect("poisoned");
        let (key, entry) = self.key_locked(&state, scope, coverage.scope_fence(scope))?;
        if !admit(key, &entry) || rebased.scope != *scope {
            return None;
        }
        let position = entry.chain?.next();
        let published = publish(position, entry.lane_generation);
        if published.is_some() {
            state.validations.remove(scope);
            // The attempt completes only on a rebased cursor its account
            // classifies as continuous (`engine::rebaseline::enumerate`), so
            // the repaired entry starts without the loss.
            self.put_locked(
                &mut state,
                super::RegisteredCursor {
                    cursor: rebased,
                    lane_generation: entry.lane_generation,
                    chain: Some(position),
                    continuity_lost: false,
                },
            );
        }
        Some((position, published))
    }

    /// Wakes when a certificate is recorded. Level-triggered callers reread.
    pub(crate) fn continuation_notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.continuation.notified()
    }
}

#[cfg(test)]
mod tests {
    use bifrost_types::{CursorScope, FolderId, LiveFrontier};

    use crate::cursor::{
        ChainPosition, CursorRegistry, LaneGeneration, PendingCoverage, RegisteredCursor,
    };
    use crate::test_common as common;

    /// The splice keeps the chain epoch, so a certificate recorded against
    /// the pre-splice entry would still key-match the rebased one. The splice
    /// must drop it, or a poll that ran before the sweep validates the
    /// repaired child.
    #[test]
    fn a_splice_drops_the_scopes_pre_splice_certificate() {
        let scope = CursorScope::Folder(FolderId("inbox".into()));
        let registry = CursorRegistry::new();
        let coverage = PendingCoverage::new();
        let entry = crate::cursor::RegisteredCursor {
            cursor: common::cursor_for(&scope, b"live"),
            lane_generation: Some(LaneGeneration::default()),
            chain: Some(ChainPosition::start(None)),
            continuity_lost: false,
        };
        registry.put_registered(entry.clone());
        let (key, _) = registry
            .continuation_key(&scope, &coverage)
            .expect("an installed continuation");
        assert!(registry.record_validation(
            &scope,
            key.generation,
            &entry,
            key.fence,
            &coverage,
            LiveFrontier::new(tokio::time::Instant::now()),
            None,
        ));
        assert!(registry.current_validations(&coverage).contains_key(&scope));
        let spliced = registry.splice_rebaseline(
            &scope,
            &coverage,
            common::cursor_for(&scope, b"rebased"),
            |_, _| true,
            |_, _| Some(()),
        );
        assert!(matches!(spliced, Some((_, Some(())))));
        assert!(
            registry.current_validations(&coverage).is_empty(),
            "no certificate of the pre-splice continuation survives the splice"
        );
    }

    fn installed(registry: &CursorRegistry, scope: &CursorScope, lost: bool) -> RegisteredCursor {
        let entry = RegisteredCursor {
            cursor: common::cursor_for(scope, b"live"),
            lane_generation: Some(LaneGeneration::default()),
            chain: Some(ChainPosition::start(None)),
            continuity_lost: lost,
        };
        registry.put_registered(entry.clone());
        entry
    }

    fn certify(
        registry: &CursorRegistry,
        coverage: &PendingCoverage,
        scope: &CursorScope,
        entry: &RegisteredCursor,
    ) -> bool {
        let (key, _) = registry
            .continuation_key(scope, coverage)
            .expect("an installed continuation");
        registry.record_validation(
            scope,
            key.generation,
            entry,
            key.fence,
            coverage,
            LiveFrontier::new(tokio::time::Instant::now()),
            None,
        )
    }

    /// A provider that ends a poll with `CaughtUp` on a cursor that lost
    /// continuity proves nothing: the certificate is refused.
    #[test]
    fn an_entry_that_lost_continuity_refuses_a_certificate() {
        let scope = CursorScope::Folder(FolderId("public".into()));
        let registry = CursorRegistry::new();
        let coverage = PendingCoverage::new();
        let entry = installed(&registry, &scope, true);
        assert!(!certify(&registry, &coverage, &scope, &entry));
        assert!(registry.current_validations(&coverage).is_empty());
    }

    /// The drive's install of a lost entry drops the scope's standing
    /// certificate in the same cut, even when its publication reached a
    /// receiver (no delivery gap).
    #[test]
    fn a_published_loss_drops_the_scopes_certificate() {
        let scope = CursorScope::Folder(FolderId("public".into()));
        let registry = CursorRegistry::new();
        let coverage = PendingCoverage::new();
        let entry = installed(&registry, &scope, false);
        assert!(certify(&registry, &coverage, &scope, &entry));
        let generation = registry.drive_generation(&scope);
        let lost = RegisteredCursor {
            cursor: common::cursor_for(&scope, b"degraded"),
            continuity_lost: true,
            ..entry
        };
        let published = registry.publish_if_drive_generation_gated(
            Some(lost),
            &scope,
            generation,
            || Some(()),
            |()| false,
        );
        assert_eq!(published, Some(Some(())));
        assert!(
            registry.current_validations(&coverage).is_empty(),
            "the certificate of the continuous baseline does not outlive the loss"
        );
    }

    /// The loss is part of the entry: a cutover's overlay of the live cursor
    /// and a rechain both keep it, where a marker kept beside the entry
    /// would be lost at the cutover.
    #[test]
    fn the_loss_travels_through_a_cutover_overlay_and_a_rechain() {
        let scope = CursorScope::Folder(FolderId("public".into()));
        let registry = CursorRegistry::new();
        let entry = installed(&registry, &scope, true);
        registry.rechain_if(
            &scope,
            &entry.cursor,
            entry.chain,
            ChainPosition::start(None),
        );
        assert!(
            registry
                .snapshot_registered(&scope)
                .is_some_and(|entry| entry.continuity_lost)
        );
        // The staged registry holds the same scope without the loss, as a
        // replacement discovery would install it.
        let staged = CursorRegistry::new();
        installed(&staged, &scope, false);
        registry.replace_topology_preserving_cursors(&staged);
        assert!(
            registry
                .snapshot_registered(&scope)
                .is_some_and(|entry| entry.continuity_lost),
            "the retained live entry carries its loss across the cutover"
        );
    }
}

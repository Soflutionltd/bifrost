//! Recovery context and shared dispatch effects.

use super::*;

#[cfg(test)]
mod attribution_tests;
#[cfg(test)]
mod deletion_tests;
mod dispatch;
#[cfg(test)]
mod downgrade_tail_tests;
pub(super) mod pacing;
mod parked;
mod schema;
mod scoped;
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(super) use schema::handle_schema_incompatible;
#[cfg(test)]
pub(super) use scoped::{disable_scope, re_establish_scope_with_backoff};

pub(crate) use dispatch::handle_account_error;
pub(super) use dispatch::{retain_walked_scope, stale_attribution, stale_generation};
pub(super) use parked::CAPACITY_RECHECK;
pub(super) use parked::ScopeRepair;
pub(crate) use parked::{DeferredSchemaReset, DeferredScopeRepairs};
pub(crate) use parked::{ResetClaim, ResetCount};
pub(crate) use schema::run_claimed_schema_reset;
#[cfg(test)]
pub(crate) use schema::run_parked_schema_reset;
pub(crate) use scoped::establish_if_absent;
pub(super) use scoped::establish_without_reset;
#[cfg(test)]
pub(super) use scoped::{Continuation, Origin};

/// One recovery dispatch borrows the account slot and its writer endpoint.
/// Only the request's incarnation stamp varies between dispatches.
#[derive(Clone)]
pub(crate) struct RecoveryContext<'a> {
    pub slot: &'a AccountSlot,
    pub writer: &'a WriterHandle,
    /// A lifecycle obligation survives reconnects for this scope.
    pub unbound_establishment: Option<CursorScope>,
    pub expected_generation: Option<crate::types::AccountGeneration>,
    /// The scope and lifecycle epoch the failure is about, when the producer
    /// knows them (a deferred inventory walk): the dispatch declines it once
    /// that lifecycle has ended, and a scoped directive naming another scope.
    pub attributed: Option<(CursorScope, crate::cursor::LifecycleEpoch)>,
    /// What the registry must hold for the `attributed` scope for this request
    /// to act on it; see [`ScopePresence`]. `None` checks the epoch alone.
    pub scope_presence: Option<ScopePresence>,
    /// The cursor drive whose verdict may conditionally consume the entry.
    pub failed_drive: Option<crate::cursor::DriveGeneration>,
    /// The coverage fence the `attributed` scope's producer walked under (a
    /// deferred inventory walk, after any lineage begin of its own). The
    /// dispatch declines the request, under the reopen lock, once the scope's
    /// fence has moved: a reset or repair that superseded the walk owns the
    /// scope now, and a walk running beside others must not order a second
    /// one on the strength of an outcome its successor made obsolete. `None`
    /// checks nothing.
    pub attributed_fence: Option<crate::cursor::ScopeFence>,
    /// Reset count active while this directive queued for recovery.
    pub observed_schema_reset: Option<ResetCount>,
    /// Set by [`stale_attribution`] when it declines the request for its
    /// `attributed_fence` alone (the lifecycle, target and presence all still
    /// hold). A deferred walk's recovery owns the flag and, when set, hands
    /// its scope on as a superseded walk: whoever moved the fence may not owe
    /// the cursorless scope. `None` for every other producer.
    pub superseded: Option<&'a std::sync::atomic::AtomicBool>,
}

/// The registry state of an attributed scope a recovery request was raised
/// against, checked under the reopen lock at dispatch and again under the
/// scope's establishment owner before a repair deletes or condemns anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScopePresence {
    /// The cursor incarnation the operation drove or sampled on receipt.
    /// Recovery requires that incarnation to remain registered so a fresh
    /// cursor keeps syncing after its predecessor was restarted.
    Registered(crate::cursor::ScopeIncarnation),
    /// No cursor. Only the strategy-downgrade tail builds this, for a scope it
    /// found cursorless when it retook the lock: a cursor installed after
    /// that (a deferred walk holding the scope's owner, say) is someone
    /// else's fresh work, which the tail must neither reset nor condemn.
    Absent,
    /// Vacancy observed before a scoped verdict was queued. The fence also
    /// rejects an install followed by a restart that left the scope vacant.
    Vacant(crate::cursor::ScopeDriveGeneration),
}

impl ScopePresence {
    /// Whether the registry no longer holds what this expects for `scope`.
    pub(super) fn lost(self, cursors: &crate::cursor::CursorRegistry, scope: &CursorScope) -> bool {
        let (current, fence) = cursors.scope_registration(scope);
        match self {
            Self::Registered(incarnation) => current != Some(incarnation),
            Self::Absent => current.is_some(),
            Self::Vacant(observed) => current.is_some() || fence != observed,
        }
    }
}

impl RecoveryContext<'_> {
    fn establishment_generation(
        &self,
        scope: &CursorScope,
    ) -> Option<crate::types::AccountGeneration> {
        (self.unbound_establishment.as_ref() != Some(scope))
            .then(|| self.current.load().generation())
    }
}

impl std::ops::Deref for RecoveryContext<'_> {
    type Target = AccountSlot;
    fn deref(&self) -> &Self::Target {
        self.slot
    }
}

/// Recovery work a dispatch could not finish and that nothing else will raise
/// again, handed back for the caller to park.
pub(crate) enum RecoveryFollowUp {
    /// Nothing is owed.
    None,
    /// A cursorless scope repair declined under a pause, with the scope's
    /// lifecycle epoch read at decline time.
    ParkScope {
        scope: CursorScope,
        epoch: crate::cursor::LifecycleEpoch,
    },
    /// An account reset declined or exhausted; scopes it owes re-establishment
    /// (scope -> lifecycle epoch), the incarnation installed when it was
    /// declined (under the reopen lock), and whether its clear had already
    /// deleted the registry's cursors (an exhausted clear). See
    /// [`DeferredSchemaReset`].
    ParkSchemaReset {
        scopes: HashMap<CursorScope, crate::cursor::LifecycleEpoch>,
        generation: crate::types::AccountGeneration,
        started: bool,
    },
    /// Several cursorless establishments declined under a pause: what a parked
    /// schema reset, finding a reset already committed since its decline, owes
    /// when a second pause refuses the establishments it runs instead.
    /// Each recheck still owes only establishment after the clear.
    ParkScopes(HashMap<CursorScope, crate::cursor::LifecycleEpoch>),
}

/// Engine-driven pause: publish `AccountControl::Pause(reason)` on the
/// account's control broadcast and trip the boundary so per-scope
/// workers park. Consumers flip `AccountControl::Resume` (engine-side
/// helper on `SyncEngine`) to unpause.
pub(in crate::engine) fn engine_pause(ctx: &RecoveryContext<'_>, reason: PauseReason) {
    ctx.control.engine_pause(reason);
}

/// Emit one structured `warn!` per open-time skip. The durable record
/// is the slot's `open_skips` lane (read via
/// `SyncEngine::open_skipped_scopes`); the log line exists so a
/// degraded shared namespace is visible in telemetry even when the
/// consumer never queries the lane.
pub(in crate::engine) fn log_open_skips(
    account_id: &AccountId,
    skips: &[SkippedScope],
    phase: &'static str,
) {
    for skip in skips {
        tracing::warn!(
            target: "bifrost.sync.attach",
            account = ?account_id,
            scope = ?skip.scope,
            kind = ?skip.error.kind(),
            message_key = skip.error.message_key(),
            phase,
            "open skipped a degraded scope; primary surface attached without it"
        );
    }
}

pub(in crate::engine) fn broadcast_terminated(
    delivery: &ChangeDelivery,
    scope: EventScope,
    error: AccountError,
) {
    delivery.publish_terminated(scope, error);
}

/// Broadcast a `Warning` on the per-account changes channel. The
/// `scope` argument is the directive's target scope when available;
/// the caller passes `None` only for warnings that are genuinely
/// account-wide. Attachment failure must not look like termination of a real
/// account cursor: an enterprise user needs to distinguish a stopped account
/// from one cursor's failure.
pub(in crate::engine) fn broadcast_warning(
    delivery: &ChangeDelivery,
    scope: Option<CursorScope>,
    warning: bifrost_types::Warning,
) {
    delivery.publish_warning(
        scope.map_or(EventScope::Account, EventScope::Cursor),
        warning,
    );
}

//! Staged account replacement and its cancellation guard.

use super::establish::{PurgeEvidence, run_establish};
use super::recovery::{
    broadcast_terminated, engine_pause, pacing::*, retain_walked_scope, stale_attribution,
    stale_generation,
};
use super::*;

pub(super) mod ask;
mod guard;
pub(super) mod readmit;
mod transaction;

#[cfg(test)]
mod cutover_bar_tests;
#[cfg(test)]
mod deletion_tests;

#[cfg(test)]
pub(super) use transaction::{
    ReattachScopeStep, RecreateFault, reattach_account_paced, reattach_scope_step,
    reattach_watching,
};

pub use guard::ReattachAttempt;
use guard::{
    ReattachGuard, commit_reattach_inserts, rollback_reattach_inserts,
    unwind_replacement_subscriptions,
};
pub(super) use transaction::{
    ReplacementOpen, Restarted, accepted_push_scopes, acquire_owner_bounded, open_replacement,
    reattach_account, restart_account, restart_account_watching,
};

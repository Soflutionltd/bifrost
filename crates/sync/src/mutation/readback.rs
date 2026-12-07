//! Per-object read-back of uncertain writes, preserving partial observations.
//! Identity and projection are checked here; accounts judge their own flag
//! vocabulary. Campaigns may reassert declared unversioned flag and destroy
//! targets after valid unsatisfied observations, within shared retry limits.

use std::collections::{HashMap, HashSet};

use bifrost_types::{
    Account, FlagOp, HydratedObjectKind, ItemOutcome, MembershipScope, ObjectId, Projection,
    SyncEvent,
};
use futures::stream::{self, StreamExt};

use super::{MutationTargetReport, TargetOutcome};
use crate::error::Error;

/// Outcome of a read-back guard pass.
#[derive(Debug, Clone, Default)]
pub struct ReadbackOutcome {
    /// One row per distinct requested id, in first-occurrence order.
    pub targets: Vec<MutationTargetReport>,
    /// Targets observed in the requested state and reported as `Skipped`.
    pub skipped: u64,
    /// Valid observations whose current state does not satisfy the target.
    /// This does not prove that an earlier write never landed.
    pub still_failed: u64,
    /// Targets with missing, failed, indeterminate or invalid observations,
    /// including conflicting duplicates and inconsistent hydrated identities.
    pub uncertain: u64,
}

/// Run the read-back guard against a set of ids and a target flag operation.
/// Complete FlagsOnly observations are judged through `Account::flag_target`.
/// Invalid projections, inconsistent identities and conflicting duplicates
/// remain uncertain. This guard only observes; campaigns own reassertion.
pub async fn run_readback_guard(
    account: &dyn Account,
    ids: Vec<ObjectId>,
    op: &FlagOp,
) -> Result<ReadbackOutcome, Error> {
    guard_outcome(account, ids, ReadbackTarget::Flags(op)).await
}

/// Where a read-back pass reports every hydration failure it
/// absorbs. The guards count such a failure as `uncertain` and move on, which
/// is right for the ACCOUNTING - but a hydration that failed on a 429 carries
/// a provider throttle deadline, and absorbing it silently hid that deadline
/// from every other lane and every sibling account. The engine's campaign
/// passes a sink that records it in the shared throttle bucket and stamps a
/// scoped verdict as it arrives. The published guards pass none.
/// The report returns stream-level terminations separately for the caller
/// to handle.
pub(crate) type ReadbackErrorSink<'a> =
    Option<&'a (dyn Fn(&bifrost_types::AccountError) -> crate::Stamp + Sync)>;

/// A stream termination remains the guard's error. Otherwise each requested
/// id gets a row, including ids omitted by the provider.
async fn guard_outcome(
    account: &dyn Account,
    ids: Vec<ObjectId>,
    target: ReadbackTarget<'_>,
) -> Result<ReadbackOutcome, Error> {
    let mut report = run_object_readback(account, ids.clone(), target, None).await;
    if let Some(error) = report.termination {
        return Err(error);
    }
    let mut outcome = ReadbackOutcome::default();
    for id in ids {
        let Some(result) = report.objects.remove(&id) else {
            continue;
        };
        let target_outcome = match result {
            ObjectReadback::Satisfied => {
                outcome.skipped += 1;
                TargetOutcome::Skipped
            }
            ObjectReadback::Unsatisfied => {
                outcome.still_failed += 1;
                TargetOutcome::ObservedUnsatisfied
            }
            ObjectReadback::Unresolved => {
                outcome.uncertain += 1;
                TargetOutcome::Unconfirmed
            }
        };
        outcome.targets.push(MutationTargetReport {
            id,
            outcome: target_outcome,
            error: None,
        });
    }
    Ok(outcome)
}

/// Read-back guard for a bulk-move campaign.
///
/// The flag guard cannot reconcile a move: the post-mutation signal is
/// container membership, not a flag set. This guard re-fetches each
/// unresolved id at `Projection::Metadata` (whose hydrated shape carries
/// the object's `memberships`) and checks whether `destination` is now
/// present:
///
/// - membership contains `destination` -> the move landed (possibly on
///   the pre-retry attempt); downgrade the apparent failure to `Skipped`.
/// - membership does not contain it -> the protocol's `Failed` outcome
///   stands (`still_failed`).
/// - the hydration itself `Failed` / `Uncertain`, or came back at the
///   wrong projection -> `uncertain`; the original `Failed` stands.
pub async fn run_move_readback_guard(
    account: &dyn Account,
    ids: Vec<ObjectId>,
    destination: &MembershipScope,
) -> Result<ReadbackOutcome, Error> {
    guard_outcome(account, ids, ReadbackTarget::Move(destination)).await
}

/// Read-back guard for a bulk-destroy campaign.
///
/// A destroy succeeds when the object is *gone*, so the reconciliation
/// is the inverse of the flag guard. This guard re-fetches each
/// unresolved id at `Projection::Metadata`:
///
/// - the fetch `Succeeded` -> the object is still hydratable, so the
///   destroy did NOT land; the `Failed` outcome stands (`still_failed`).
/// - the fetch `Failed(NotFound(Message))` -> the server no longer returns
///   the message, so the destroy landed; downgrade to `Skipped`. Not when
///   the not-found is qualified (`permits_absence_inference` is false: the
///   reply may mask denied access, or no server answered) or carries an
///   `Unsent` attempt: those are uncertain like any other failure.
/// - any other fetch `Failed` -> the read-back itself failed; classify
///   it as uncertain so the original mutation outcome stands.
/// - the fetch was `Uncertain` -> `uncertain`; the original `Failed`
///   stands.
///
/// An id the protocol simply omits from the hydrated stream (rather than
/// emitting `Failed` for) counts as `uncertain` here and is reported
/// `TargetOutcome::Unconfirmed` by the campaign. A destroy is only
/// reclassified as `Skipped` on an explicit message not-found signal.
pub async fn run_destroy_readback_guard(
    account: &dyn Account,
    ids: Vec<ObjectId>,
) -> Result<ReadbackOutcome, Error> {
    guard_outcome(account, ids, ReadbackTarget::Destroy).await
}

/// Per-object observations retain identity and partial progress even when the
/// hydration stream terminates. Missing ids remain explicitly unresolved.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ObjectReadback {
    Satisfied,
    Unsatisfied,
    Unresolved,
}

pub(crate) enum ReadbackTarget<'a> {
    Flags(&'a FlagOp),
    Move(&'a MembershipScope),
    Destroy,
}

pub(crate) struct ReadbackReport {
    /// One entry per requested id, pre-filled `Unresolved`; the placeholder is
    /// not an observation.
    pub(crate) objects: HashMap<ObjectId, ObjectReadback>,
    /// Hydration failures whose recovery is `Engine(_)`, including
    /// failures for ids that were never requested.
    pub(crate) engine_failures: Vec<(bifrost_types::AccountError, crate::Stamp)>,
    /// A stream-level termination, returned as before.
    pub(crate) termination: Option<Error>,
}

impl ReadbackReport {
    fn record_failure(&mut self, error: &bifrost_types::AccountError, sink: ReadbackErrorSink<'_>) {
        let stamp = sink.map_or(crate::Stamp::Unattributed, |record| record(error));
        if matches!(error.recovery(), bifrost_types::RecoveryClass::Engine(_)) {
            self.engine_failures.push((error.clone(), stamp));
        }
    }
}

pub(crate) async fn run_object_readback(
    account: &dyn Account,
    ids: Vec<ObjectId>,
    target: ReadbackTarget<'_>,
    sink: ReadbackErrorSink<'_>,
) -> ReadbackReport {
    let mut report = ReadbackReport {
        objects: ids
            .iter()
            .cloned()
            .map(|id| (id, ObjectReadback::Unresolved))
            .collect(),
        engine_failures: Vec::new(),
        termination: None,
    };
    let mut observed = HashSet::new();
    let mut disputed = HashSet::new();
    let projection = match target {
        ReadbackTarget::Flags(_) => Projection::FlagsOnly,
        _ => Projection::Metadata,
    };
    let mut stream = account.get_stream(stream::iter(ids).boxed(), projection);
    while let Some(event) = stream.next().await {
        match event {
            SyncEvent::Batch(batch) => {
                for item in batch.items {
                    // Even an unrequested failure can carry account-wide engine
                    // evidence or a shared throttle; report it before identity checks.
                    let error = match &item {
                        ItemOutcome::Failed(f) => Some(&f.error),
                        ItemOutcome::Uncertain(u) => Some(&u.error),
                        ItemOutcome::Succeeded(_) => None,
                    };
                    if let Some(error) = error {
                        report.record_failure(error, sink);
                    }
                    let (id, observation) = match item {
                        ItemOutcome::Succeeded(success) => {
                            let id = success.item;
                            if !report.objects.contains_key(&id) {
                                continue;
                            }
                            let result = if success.output.id != id {
                                ObjectReadback::Unresolved
                            } else {
                                match (&target, &success.output.kind) {
                                    (
                                        ReadbackTarget::Flags(op),
                                        HydratedObjectKind::FlagsOnly { flags, .. },
                                    ) => match account.flag_target(&id, flags, op) {
                                        bifrost_types::FlagTargetState::Satisfied => {
                                            ObjectReadback::Satisfied
                                        }
                                        bifrost_types::FlagTargetState::Unsatisfied => {
                                            ObjectReadback::Unsatisfied
                                        }
                                        _ => ObjectReadback::Unresolved,
                                    },
                                    (
                                        ReadbackTarget::Move(destination),
                                        HydratedObjectKind::Metadata(entry),
                                    ) => {
                                        if entry.memberships.iter().any(|membership| {
                                            membership.same_container(destination)
                                        }) {
                                            ObjectReadback::Satisfied
                                        } else {
                                            ObjectReadback::Unsatisfied
                                        }
                                    }
                                    (ReadbackTarget::Destroy, _) => ObjectReadback::Unsatisfied,
                                    _ => ObjectReadback::Unresolved,
                                }
                            };
                            (id, result)
                        }
                        ItemOutcome::Failed(f) => {
                            let result = if matches!(target, ReadbackTarget::Destroy)
                                && destroy_readback_saw_absence(&f.error)
                            {
                                ObjectReadback::Satisfied
                            } else {
                                ObjectReadback::Unresolved
                            };
                            (f.item, result)
                        }
                        ItemOutcome::Uncertain(u) => (u.item, ObjectReadback::Unresolved),
                    };
                    if let Some(value) = report.objects.get_mut(&id) {
                        if observed.insert(id.clone()) {
                            *value = observation;
                        } else if *value != observation || disputed.contains(&id) {
                            disputed.insert(id);
                            *value = ObjectReadback::Unresolved;
                        }
                    }
                }
            }
            SyncEvent::Done(_) => break,
            SyncEvent::Terminated(error) => {
                // A failed read can reveal the same stale folder or connection
                // as a failed item. Repair it even if no object verdict arrived.
                report.record_failure(&error, sink);
                report.termination = Some(Error::Account(error));
                break;
            }
            _ => {}
        }
    }
    report
}

fn destroy_readback_saw_absence(error: &bifrost_types::AccountError) -> bool {
    // Bulk destroy targets mail messages. A missing containing mailbox or
    // account does not establish that the message itself is absent. A
    // local missing-route refusal likewise establishes no server absence,
    // and neither does a reply documented to mean denied access as well
    // (Exchange's ErrorItemNotFound): an enterprise user whose delete went
    // unanswered must not be told it landed while the message may remain.
    // The Unsent scan stays beside the evidence check: a server-answered
    // prerequisite can still leave the operation itself unsent.
    error.permits_absence_inference(bifrost_types::ResourceKind::Message)
        && !error.chain().iter().any(|cause| {
            matches!(
                cause,
                bifrost_types::Cause::Attempt(attempt)
                    if attempt.transmission_state == bifrost_types::TransmissionState::Unsent
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_types::{AccountErrorBuilder, PrimaryCause, ResourceKind, ServerCause};

    #[test]
    fn destroy_readback_refuses_unsent_message_absence() {
        let missing_route = AccountErrorBuilder::new(PrimaryCause::Request(
            bifrost_types::RequestCause::NotFound {
                what: ResourceKind::Message,
                id: None,
                // Unqualified on purpose: this pins the Unsent scan itself.
                evidence: bifrost_types::AbsenceEvidence::Unqualified,
            },
        ))
        .push_cause(bifrost_types::Cause::Attempt(
            bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Unsent),
        ))
        .try_build()
        .expect("valid local routing failure");
        assert!(!destroy_readback_saw_absence(&missing_route));
    }

    #[test]
    fn destroy_readback_only_accepts_not_found_as_absence() {
        let not_found = AccountErrorBuilder::new(PrimaryCause::Request(
            bifrost_types::RequestCause::NotFound {
                what: ResourceKind::Message,
                id: None,
                evidence: bifrost_types::AbsenceEvidence::Unqualified,
            },
        ))
        .try_build()
        .expect("valid not-found classification");
        assert!(destroy_readback_saw_absence(&not_found));

        // Answered and acknowledged, but documented to mean denied access as
        // well (Exchange's ErrorItemNotFound), or answered by no server.
        for evidence in [
            bifrost_types::AbsenceEvidence::Ambiguous,
            bifrost_types::AbsenceEvidence::Local,
        ] {
            let qualified = AccountErrorBuilder::new(PrimaryCause::Request(
                bifrost_types::RequestCause::NotFound {
                    what: ResourceKind::Message,
                    id: None,
                    evidence,
                },
            ))
            .push_cause(bifrost_types::Cause::Attempt(
                bifrost_types::AttemptCause::new(bifrost_types::TransmissionState::Acknowledged),
            ))
            .try_build()
            .expect("valid not-found classification");
            assert!(!destroy_readback_saw_absence(&qualified), "{evidence:?}");
        }

        let rate_limited =
            AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::RateLimited {
                throttle: Default::default(),
                retry_hint: None,
            }))
            .try_build()
            .expect("valid rate-limit classification");
        assert!(!destroy_readback_saw_absence(&rate_limited));
    }
}

#[cfg(test)]
#[path = "readback_tests.rs"]
mod observation_tests;

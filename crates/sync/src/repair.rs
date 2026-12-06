//! The repair pass: working inventory coverage debt off.
//!
//! Reads the ledger back, asks the account to re-read what it could not
//! represent, publishes what it recovered, and discharges only what the
//! consumer durably acknowledged.
//!
//! # Why this needs no exclusion against the live change stream
//!
//! It looks like it should. A repaired object is read at one moment and applied
//! at another, so a live deletion in between could be overwritten - the classic
//! resurrection. The reason it cannot happen here is a property of the existing
//! inventory contract rather than anything this module does:
//!
//! **No inventory path delivers object state to a consumer.** `InventoryFusion`
//! and `BackfillRunner` both take the account's `InventoryEntry`, keep the id,
//! discard the entry, and publish `ObjectChange::Created`. The consumer
//! hydrates from the id.
//!
//! Repair mirrors that exactly. A repair publication carries ids and nothing
//! else, so there is no payload that could overwrite a newer representation and
//! nothing to insert after a tombstone. A stale repair `Created` is resolved
//! the same way a stale backfill `Created` already is: hydration returns
//! not-found and the consumer stores nothing. That is why there is no
//! conditional application here, no tombstone requirement, no version-relation
//! hook, and no lease held against polling.
//!
//! The account still returns the rebuilt entry across the ACCOUNT boundary,
//! because constructing it is the proof that the representation failure which
//! raised the obligation has healed - an id alone would only prove the object
//! still exists. The engine validates it, keeps the id, and drops the rest.
//!
//! # What discharge means
//!
//! An obligation says the walk failed to tell the consumer an object exists and
//! the cursor then advanced past it, so the changes stream will never mention
//! it again. A durably acknowledged `Created` is that telling, and it is the
//! most a successful walk ever achieves for any object. Demanding proof of
//! successful hydration would hold repair to a bar the non-degraded path does
//! not meet, and would fuse two failure domains: coverage asks whether
//! enumeration announced the object, hydration asks whether a projection can be
//! fetched right now. A later hydration failure is the hydration lane's, with
//! its own `ItemOutcome`.
//!
//! # Known limit: the REGION lane has no live provider
//!
//! The OBJECT lane is implemented end to end and Google implements it. The
//! REGION lane - `InventoryRepairTarget::Region`, `RegionRecovered`, and every
//! `RegionRepairProof` shape (`ExactReplay`, `Partitioned`, conservation across
//! children, lineage splitting) - is built and tested, but no account crate
//! currently produces it: Graph's only region is a `CheckpointBarrier` by
//! construction. So those paths are exercised by in-crate tests only.
//!
//! That is not a defect; the shapes are unreachable rather than wrong. It does
//! mean the region contract is validated against tests rather than against a
//! provider, so THE FIRST REAL IMPLEMENTOR MUST BE REVIEWED AGAINST THE
//! CONTRACT rather than assumed to fit it - the tests encode this crate's
//! reading of the contract, and nothing has yet forced that reading to survive
//! contact with a real enumeration. A viable candidate needs a replay token
//! that survives its own enumeration, which is exactly what Graph lacks.
//! See `reference/sync.md`, "Inventory coverage" / "Repair", for the contract
//! itself.

use std::collections::HashMap;
use std::sync::Arc;

use crate::cursor::{DebtLedger, RepairBinding};
use crate::delivery::{ChangeDelivery, EventScope, MultiplexerEvent};
use crate::error::Error;
use bifrost_types::{
    Account, AccountId, Change, CursorScope, InventoryEntry, InventoryRepairEvent,
    InventoryRepairOutcome, InventoryRepairRequest, InventoryRepairTarget, ObligationKey,
    RegionRepairProof, RepairAttemptId, SyncEvent,
};
use futures::stream::StreamExt;

/// How many completed attempts a lineage gets before it stops being retried
/// automatically.
///
/// Expiry yields `OperatorBlocked`, never abandonment. Attempts accrue per
/// lineage so re-minting an equivalent obligation cannot reset it.
pub const DEFAULT_REPAIR_BUDGET: u32 = 5;

/// One resolved repair, ready for the writer.
///
/// Every variant carries the [`RepairBinding`] of the entry it was planned
/// against, and the writer applies none of them - discharge, split or attempt
/// charge - unless the entry still holds that binding
/// ([`DebtLedger::binds`]).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum RepairResolution {
    /// Recovered and published. Discharge once the consumer acknowledges.
    Recovered {
        key: ObligationKey,
        attempt: RepairAttemptId,
        binding: RepairBinding,
    },
    /// Proved not owed. Nothing was published, so nothing is awaited.
    Irrelevant {
        key: ObligationKey,
        detail: String,
        binding: RepairBinding,
    },
    /// Split into children. Atomic parent-to-children swap.
    Replaced {
        key: ObligationKey,
        proof: Box<RegionRepairProof>,
        binding: RepairBinding,
        /// The proof counts the region's recovered entries as accounted for,
        /// so it holds only once they reached a consumer: applied without the
        /// acknowledged publication, it would discharge a region whose
        /// recovered messages nobody received. Such a resolution waits for
        /// the acknowledgement as an object `Recovered` does.
        needs_delivery: bool,
    },
    /// This attempt did not resolve it. Costs one attempt against the lineage
    /// while the entry is still `Automatic` ([`DebtLedger::charge_result`]).
    Deferred {
        key: ObligationKey,
        binding: RepairBinding,
    },
    /// The account answered with something the engine refused before
    /// publishing anything: an outcome of the wrong kind for the request's
    /// target, or a region proof provably invalid against the planned domain.
    /// Charged as a deferral is, only while the entry is still `Automatic`
    /// ([`DebtLedger::charge_result`]), so a repeating account exhausts its
    /// lineage, and never charged to an entry an operator has taken over.
    Refused {
        key: ObligationKey,
        binding: RepairBinding,
    },
}

/// Drive one repair pass for `account`.
///
/// Returns how many requested sightings the pass's writer turns closed or
/// replaced, counted from the writer's verdicts after each turn is durable:
/// a refused split, a stale binding, a non-covering proof and a deferred or
/// unanswered attempt count nothing. A scope whose recovered ids were
/// published parks its resolutions until the consumer acknowledges that
/// batch; they close then, if the ledger still accepts them, and this count
/// does not include them.
///
/// Errors from the account are per-request wherever the account correlates
/// them. A stream that ends with requests outstanding does NOT mean the account
/// classified them: those become local deferrals, because recording a
/// conclusion nobody reached is exactly the kind of invented certainty the
/// coverage model exists to prevent.
///
/// `delivery` must be the gate whose numbered receivers count against the
/// writer's own coverage ledger. A gate bound to another ledger fails the
/// pass with [`crate::Error::DeliveryLedgerMismatch`] at the first scope with
/// recovered ids, which applies nothing and charges no attempt for that scope;
/// scopes the pass handled before it keep what they applied.
///
/// The pass plans against the writer's own ledger, read through `writer_tx`,
/// never against a copy the caller holds: every result binds to the entry
/// revision it was planned from ([`DebtLedger::binds`]), and a revision exists
/// only in the writer that stamped it, so a ledger read back from the store
/// or from another writer would have every result refused.
pub async fn run_repair_pass(
    account: &dyn Account,
    account_id: &AccountId,
    delivery: Option<&Arc<ChangeDelivery>>,
    writer_tx: &crate::engine::writer::WriterHandle,
    max_requests: usize,
) -> Result<usize, Error> {
    let ledger = writer_tx.get_ledger().await?;
    run_repair_pass_observed(
        account,
        account_id,
        &ledger,
        delivery,
        writer_tx,
        max_requests,
        None,
        None,
    )
    .await
}

/// Engine-managed repairs observe every provider hold before the next pass.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_repair_pass_observed(
    account: &dyn Account,
    account_id: &AccountId,
    ledger: &DebtLedger,
    delivery: Option<&Arc<ChangeDelivery>>,
    writer_tx: &crate::engine::writer::WriterHandle,
    max_requests: usize,
    observe: Option<&(dyn Fn(&bifrost_types::AccountError) + Sync)>,
    admission: Option<(crate::scheduler::BudgetPermit, &crate::SyncControl)>,
) -> Result<usize, Error> {
    let planned = plan_requests(ledger, max_requests);
    if planned.is_empty() {
        return Ok(0);
    }

    let coverage = writer_tx.publication_ledger();
    let fences = planned
        .iter()
        .filter_map(|request| {
            coverage.map(|coverage| (request.scope.clone(), coverage.scope_fence(&request.scope)))
        })
        .collect::<HashMap<_, _>>();
    let mut outstanding: HashMap<RepairAttemptId, PlannedRequest> = planned
        .iter()
        .map(|planned| (planned.request.attempt, planned.clone()))
        .collect();
    let requests: Vec<InventoryRepairRequest> = planned.iter().map(|p| p.request.clone()).collect();

    let mut stream = account.repair_inventory(Box::pin(futures::stream::iter(requests)));
    let mut resolutions: Vec<(CursorScope, RepairResolution)> = Vec::new();
    let mut recovered_ids: Vec<(CursorScope, bifrost_types::ObjectId)> = Vec::new();

    while let Some(event) = stream.next().await {
        let outcome = match event {
            InventoryRepairEvent::Outcome(outcome) => outcome,
            // Explains why the stream stopped. It does not answer for the
            // requests still outstanding - those fall through to the local
            // deferral below.
            InventoryRepairEvent::Terminated(error) => {
                if let Some(observe) = observe {
                    observe(&error);
                }
                tracing::warn!(
                    target: "bifrost.sync.repair",
                    account = ?account_id,
                    error = %error,
                    "repair stream terminated with attempts outstanding"
                );
                break;
            }
            _ => continue,
        };

        let attempt = outcome.attempt();
        // An unknown attempt, or a second outcome for one already answered, is
        // a contract violation and is dropped rather than applied to whatever
        // obligation happens to share the key.
        let Some(planned) = outstanding.remove(&attempt) else {
            tracing::warn!(
                target: "bifrost.sync.repair",
                account = ?account_id,
                attempt = attempt.0,
                "repair outcome for an unknown or already-answered attempt"
            );
            continue;
        };

        if let InventoryRepairOutcome::Deferred { error, .. } = &outcome
            && let Some(observe) = observe
        {
            observe(error);
        }
        // Judged BEFORE any recovered id is collected: an answer the engine can
        // already prove invalid must publish nothing, or its ids reach the
        // consumer under this scope while the writer later refuses the proof
        // that was meant to account for them.
        let root = ledger.lineage_root(&planned.request.key);
        if let Err(reason) = validate_outcome_shape(&planned, &outcome, &root) {
            tracing::warn!(
                target: "bifrost.sync.repair",
                account = ?account_id,
                attempt = attempt.0,
                reason,
                "refusing a repair outcome that cannot answer its request"
            );
            resolutions.push((planned.scope.clone(), planned.refused()));
            continue;
        }
        match outcome {
            InventoryRepairOutcome::ObjectRecovered { entry, .. } => {
                match validate_object_recovery(&planned, &entry) {
                    Ok(id) => {
                        recovered_ids.push((planned.scope.clone(), id));
                        resolutions.push((
                            planned.scope.clone(),
                            RepairResolution::Recovered {
                                key: planned.request.key.clone(),
                                attempt,
                                binding: planned.binding,
                            },
                        ));
                    }
                    Err(reason) => {
                        tracing::warn!(
                            target: "bifrost.sync.repair",
                            account = ?account_id,
                            attempt = attempt.0,
                            reason,
                            "rejecting an object recovery that does not match its request"
                        );
                        resolutions.push((planned.scope.clone(), planned.deferred()));
                    }
                }
            }
            InventoryRepairOutcome::RegionRecovered { entries, proof, .. } => {
                for entry in &entries {
                    recovered_ids.push((planned.scope.clone(), entry.id.clone()));
                }
                // Some entries never discharge a region; the completeness proof
                // is what does. Its shape was checked above against the planned
                // domain, and the writer checks it again against the sighting
                // as bound when it applies; `ExactReplay` is checked by
                // identity alone.
                resolutions.push((
                    planned.scope.clone(),
                    RepairResolution::Replaced {
                        key: planned.request.key.clone(),
                        proof: Box::new(proof),
                        binding: planned.binding,
                        needs_delivery: !entries.is_empty(),
                    },
                ));
            }
            InventoryRepairOutcome::DefinitivelyIrrelevant { evidence, .. } => {
                resolutions.push((
                    planned.scope.clone(),
                    RepairResolution::Irrelevant {
                        key: planned.request.key.clone(),
                        detail: evidence.detail().to_owned(),
                        binding: planned.binding,
                    },
                ));
            }
            InventoryRepairOutcome::Deferred { error, .. } => {
                tracing::debug!(
                    target: "bifrost.sync.repair",
                    account = ?account_id,
                    attempt = attempt.0,
                    error = %error,
                    "repair attempt deferred"
                );
                resolutions.push((planned.scope.clone(), planned.deferred()));
            }
            InventoryRepairOutcome::Replaced { proof, .. } => {
                resolutions.push((
                    planned.scope.clone(),
                    RepairResolution::Replaced {
                        key: planned.request.key.clone(),
                        proof: Box::new(proof),
                        binding: planned.binding,
                        needs_delivery: false,
                    },
                ));
            }
            _ => {
                resolutions.push((planned.scope.clone(), planned.deferred()));
            }
        }
    }

    // All provider work is complete. The remaining fan-out and writer work
    // needs no wire admission, even if a numbered reader stalls.
    drop(stream);
    let control = admission.map(|(_, control)| control);

    // Requests the account never answered. A LOCAL deferral: the engine records
    // that an attempt happened and produced nothing, without claiming the
    // account reached any conclusion about it.
    for planned in outstanding.into_values() {
        resolutions.push((planned.scope.clone(), planned.deferred()));
    }

    // Counted from the writer's verdicts, never from the account's answers: a
    // deferred attempt, a split the ledger refused or a result whose binding
    // went stale leaves the obligation owed, and reporting it as progress
    // would tell an operator that incomplete mail had been repaired.
    let mut resolved = 0;

    // A pass plans across every repairable obligation, which can span scopes,
    // so the recovered ids are grouped by the scope they came from and each
    // group is published as its own event. `MultiplexerEvent::scope` is how a
    // broadcast consumer routes (or filters) an event, so a single batch filed
    // under whichever scope happened to be recovered first delivers scope B's
    // ids as scope A's - or drops them.
    //
    // Grouping the RESOLUTIONS the same way is what keeps discharge honest
    // after the split: an obligation may only discharge on an acknowledgement
    // of the batch that actually carried its id, never on a sibling scope's
    // batch the consumer happened to apply first. Within a scope the pass is
    // still all-or-nothing, exactly as it was.
    let mut order: Vec<CursorScope> = Vec::new();
    let mut grouped: HashMap<CursorScope, Vec<RepairResolution>> = HashMap::new();
    for (scope, resolution) in resolutions {
        let entry = grouped.entry(scope.clone()).or_insert_with(|| {
            order.push(scope.clone());
            Vec::new()
        });
        entry.push(resolution);
    }
    let mut ids_by_scope: HashMap<CursorScope, Vec<bifrost_types::ObjectId>> = HashMap::new();
    for (scope, id) in recovered_ids {
        ids_by_scope.entry(scope).or_default().push(id);
    }

    for scope in order {
        let resolutions = grouped.remove(&scope).unwrap_or_default();
        let ids = ids_by_scope.remove(&scope).unwrap_or_default();
        // The writer mints, broadcasts and parks in one turn (see
        // `publish_recovered`), so the pass never holds a token the consumer
        // can acknowledge before the resolutions it pairs with are parked.
        let publication = match delivery.filter(|_| !ids.is_empty()) {
            Some(delivery) => {
                let fence = fences.get(&scope).copied();
                let (_standalone_boundary, standalone_view) = crate::cancel::Boundary::new();
                let mut boundary =
                    control.map_or(standalone_view, crate::SyncControl::drive_boundary);
                let reservation = delivery
                    .reserve_until(
                        &mut boundary,
                        coverage
                            .zip(fence)
                            .map(|(coverage, fence)| (coverage, &scope, fence)),
                        None,
                        || {},
                    )
                    .await?;
                Some(RepairPublication {
                    reservation,
                    scope,
                    ids,
                    fence,
                    boundary: control.map(crate::SyncControl::drive_boundary),
                })
            }
            None => None,
        };
        resolved += writer_tx.apply_repair(resolutions, publication).await?;
    }
    Ok(resolved)
}

#[derive(Debug, Clone)]
struct PlannedRequest {
    request: InventoryRepairRequest,
    scope: CursorScope,
    binding: RepairBinding,
}

impl PlannedRequest {
    fn deferred(&self) -> RepairResolution {
        RepairResolution::Deferred {
            key: self.request.key.clone(),
            binding: self.binding,
        }
    }

    fn refused(&self) -> RepairResolution {
        RepairResolution::Refused {
            key: self.request.key.clone(),
            binding: self.binding,
        }
    }
}

/// Whether `outcome` is a kind of answer `planned` can take, and, for a region
/// proof, whether its shape holds against the planned domain.
///
/// Every outcome is paired with its target here, in one place: a region is
/// answered only by a region recovery or a split, an object only by an object
/// recovery or by irrelevance (whose evidence speaks for one object). A
/// deferral answers either. An unknown outcome kind is left to the dispatch,
/// which defers it.
///
/// `root` is the lineage the request's key belongs to: a split child reusing
/// the key or its root is refused by the ledger at apply time
/// (`ChildReusesLineageKey`), and is knowable here, before publishing.
fn validate_outcome_shape(
    planned: &PlannedRequest,
    outcome: &InventoryRepairOutcome,
    root: &ObligationKey,
) -> Result<(), &'static str> {
    let region = matches!(planned.request.target, InventoryRepairTarget::Region { .. });
    let proof = match outcome {
        InventoryRepairOutcome::RegionRecovered { proof, .. }
        | InventoryRepairOutcome::Replaced { proof, .. } => {
            if !region {
                return Err("a region outcome answered an object request");
            }
            proof
        }
        InventoryRepairOutcome::ObjectRecovered { .. }
        | InventoryRepairOutcome::DefinitivelyIrrelevant { .. } => {
            return if region {
                Err("an object outcome answered a region request")
            } else {
                Ok(())
            };
        }
        _ => return Ok(()),
    };
    if let RegionRepairProof::Partitioned { residual, .. } = proof
        && residual
            .iter()
            .any(|child| child.key() == &planned.request.key || child.key() == root)
    {
        return Err("a split child reuses its parent's key or lineage");
    }
    crate::cursor::check_region_proof(proof, &planned.request.domain, planned.binding.generation())
        .map_err(|refusal| match refusal {
            crate::cursor::ReplacementRefusal::ProofOutsideScope => {
                "the region proof names another scope"
            }
            crate::cursor::ReplacementRefusal::ProofDoesNotCover => {
                "the covering domain does not cover the planned region"
            }
            crate::cursor::ReplacementRefusal::BarrierResidual => "a split left a barrier",
            crate::cursor::ReplacementRefusal::ResidueUnaccounted => {
                "an empty split whose proofs do not cover the planned region"
            }
            _ => "an unknown region proof",
        })
}

// Repair correlation is independent of proof order. A repair can issue many
// requests against one walk; consuming walk generations here conflates owners.
// Restarting at 0 per process is safe: an id is paired only within the pass
// that minted it (`outstanding`), and the ledger keeps it as audit detail that
// neither the discharge fingerprint nor any reader compares. A durable reader
// keyed on it would need an instance segment, like publication ids.
fn next_repair_attempt() -> RepairAttemptId {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    RepairAttemptId(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
}

fn plan_requests(ledger: &DebtLedger, max_requests: usize) -> Vec<PlannedRequest> {
    ledger
        .repairable()
        .take(max_requests)
        .map(|candidate| PlannedRequest {
            request: InventoryRepairRequest {
                attempt: next_repair_attempt(),
                key: candidate.key.clone(),
                domain: candidate.domain.clone(),
                target: candidate.target.clone(),
            },
            scope: candidate.domain.scope.clone(),
            binding: candidate.binding,
        })
        .collect()
}

/// An object recovery must answer the request it was given.
fn validate_object_recovery(
    planned: &PlannedRequest,
    entry: &InventoryEntry,
) -> Result<bifrost_types::ObjectId, &'static str> {
    let InventoryRepairTarget::Object { id, .. } = &planned.request.target else {
        return Err("object recovery returned for a region request");
    };
    if entry.id != *id {
        return Err("recovered entry names a different object than the obligation");
    }
    Ok(entry.id.clone())
}

/// One scope's recovered ids, handed to the writer to publish.
#[derive(Debug)]
pub(crate) struct RepairPublication {
    pub(crate) reservation: crate::delivery::DeliveryReservation,
    pub(crate) fence: Option<crate::cursor::ScopeFence>,
    pub(crate) boundary: Option<crate::cancel::BoundaryView>,
    pub(crate) scope: CursorScope,
    pub(crate) ids: Vec<bifrost_types::ObjectId>,
}

/// Publish recovered ids as ordinary `Created` signals. Mint, broadcast, and
/// answer the token only if a numbered receiver took it.
///
/// Ids only, exactly as a successful inventory walk publishes them. Nothing
/// here carries object state, which is what keeps repair free of the
/// version-ordering problem it superficially resembles.
///
/// One publication per SCOPE, so discharge is all-or-nothing within the scope:
/// partial consumer application would otherwise force the writer to manufacture
/// residual obligations for whichever ids did not land. Ids from another scope
/// ride their own event and their own publication - an event carries exactly
/// the ids its `scope` field names.
///
/// Called only from inside the writer's own turn, with no await from the mint
/// to the send: the resolutions are parked under the token before that turn
/// ends, so no acknowledgement can reach the writer ahead of them. A pass that
/// minted, published and THEN asked the writer to park left a window where the
/// acknowledgement came first and had to be remembered on its own, in a set
/// nothing could bound without dropping a proof a retry still needed.
///
/// The token is minted on `coverage`, the writer's own ledger, and the send is
/// refused with [`crate::Error::DeliveryLedgerMismatch`] when `delivery`
/// numbers its receivers against another one (a standalone caller can hand
/// the pass any gate). The token is then retired on its own ledger, and the
/// caller must neither park nor charge the pass: nothing was delivered, and
/// spending the obligations' repair budget on a wiring fault would leave them
/// unavailable to automatic repair once the wiring is fixed.
pub(crate) fn publish_recovered(
    admission: crate::delivery::DeliveryAdmission<'_>,
    coverage: &crate::cursor::PendingCoverage,
    scope: &CursorScope,
    recovered: &[bifrost_types::ObjectId],
    fence: Option<crate::cursor::ScopeFence>,
) -> Result<Option<crate::cursor::AckToken>, crate::Error> {
    if recovered.is_empty() {
        return Ok(None);
    }
    let changes: Vec<Change> = crate::inventory_walk::created(recovered).collect();
    // Carries no coverage report: a repair proves things about specific
    // obligations, not about a region of an enumeration, so it must not touch
    // the coverage lattice.
    let publication =
        coverage.publish_without_report(crate::cursor::PendingCoverage::initial_generation());
    let batch = bifrost_types::Batch {
        items: changes,
        page_boundary: bifrost_types::PageBoundary::Final,
        server_latency: std::time::Duration::ZERO,
        bytes_in: 0,
        checkpoint: None,
    };
    let event = MultiplexerEvent {
        scope: EventScope::Cursor(scope.clone()),
        event: Arc::new(SyncEvent::Batch(batch)),
        checkpoint: None,
        publication: Some(publication.clone()),
    };
    let sent = match fence {
        Some(fence) => match admission.publish_inventory_if_fence(
            event,
            coverage,
            scope,
            fence,
            &crate::cursor::coverage::LineageClaim::Current,
            None,
        ) {
            crate::delivery::FencedSend::Sent(true) => crate::delivery::LedgerPublish::Delivered,
            crate::delivery::FencedSend::Sent(false) => crate::delivery::LedgerPublish::Undelivered,
            crate::delivery::FencedSend::LedgerMismatch => {
                crate::delivery::LedgerPublish::LedgerMismatch
            }
            crate::delivery::FencedSend::Refused | crate::delivery::FencedSend::Closed => {
                coverage.retire(publication);
                return Err(Error::Superseded);
            }
        },
        None => admission.publish_acknowledgeable_on(event, coverage),
    };
    match sent {
        crate::delivery::LedgerPublish::Delivered => Ok(Some(publication)),
        crate::delivery::LedgerPublish::Undelivered => {
            // No numbered receiver can acknowledge it, so nothing may be
            // discharged on it.
            coverage.retire(publication);
            Ok(None)
        }
        crate::delivery::LedgerPublish::LedgerMismatch => {
            coverage.retire(publication);
            Err(crate::Error::DeliveryLedgerMismatch)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        PlannedRequest, RepairResolution, validate_object_recovery, validate_outcome_shape,
    };
    use bifrost_types::{
        CoverageDomain, CursorScope, Fingerprint, InventoryEntry, InventoryRepairRequest,
        InventoryRepairTarget, ObjectId, ObjectType, ObligationKey, RepairAttemptId, ServerVersion,
    };

    fn scope() -> CursorScope {
        CursorScope::Type(ObjectType::Email)
    }

    fn planned(target: InventoryRepairTarget) -> PlannedRequest {
        PlannedRequest {
            request: InventoryRepairRequest {
                attempt: RepairAttemptId(1),
                key: ObligationKey(b"k".to_vec()),
                domain: CoverageDomain::full(scope()),
                target,
            },
            scope: scope(),
            binding: crate::cursor::RepairBinding::for_test(1),
        }
    }

    fn entry(id: &str) -> InventoryEntry {
        InventoryEntry {
            id: ObjectId(id.into()),
            memberships: Vec::new(),
            blob_id: None,
            fingerprint: Fingerprint {
                server_version: ServerVersion::Unavailable,
                size: None,
                flags_hash: bifrost_types::canonical_flags_hash(std::iter::empty::<&str>()),
            },
            thread_id: None,
            message_id: None,
            references: Vec::new(),
            in_reply_to: None,
        }
    }

    /// A recovery that names a DIFFERENT object than the one asked about must
    /// not discharge the obligation. Publishing its id would announce an object
    /// nobody owed while the owed one stayed missing, and the ledger would
    /// record the gap as closed.
    #[test]
    fn a_recovery_naming_another_object_is_rejected() {
        let planned = planned(InventoryRepairTarget::Object {
            id: ObjectId("wanted".into()),
            repair: Vec::new(),
        });
        assert!(validate_object_recovery(&planned, &entry("something-else")).is_err());
        assert!(validate_object_recovery(&planned, &entry("wanted")).is_ok());
    }

    /// An object outcome answering a region request is a kind mismatch. The
    /// engine must not treat it as having accounted for the region, which has
    /// completeness requirements a single object cannot meet.
    #[test]
    fn an_object_recovery_for_a_region_request_is_rejected() {
        let planned = planned(InventoryRepairTarget::Region {
            replay: b"tok".to_vec(),
        });
        assert!(validate_object_recovery(&planned, &entry("anything")).is_err());
    }

    /// Every outcome is paired with its target before any id is collected:
    /// a bare split or a region recovery cannot answer an object, irrelevance
    /// (evidence about one object) cannot answer a region, and a region proof
    /// provably invalid against the planned domain is refused rather than
    /// published and then declined by the writer.
    #[test]
    fn an_outcome_is_paired_with_its_target_and_domain_before_publishing() {
        use bifrost_types::{InventoryRepairOutcome, RegionRepairProof};
        let object = planned(InventoryRepairTarget::Object {
            id: ObjectId("wanted".into()),
            repair: Vec::new(),
        });
        let region = planned(InventoryRepairTarget::Region {
            replay: b"tok".to_vec(),
        });
        let replaced = |proof| InventoryRepairOutcome::Replaced {
            attempt: RepairAttemptId(1),
            proof,
        };
        let recovered = |proof| InventoryRepairOutcome::RegionRecovered {
            attempt: RepairAttemptId(1),
            entries: vec![entry("found")],
            proof,
        };
        let irrelevant = InventoryRepairOutcome::DefinitivelyIrrelevant {
            attempt: RepairAttemptId(1),
            evidence: bifrost_types::DefinitiveIrrelevance::OutOfScope {
                detail: "not a member".into(),
            },
        };
        let elsewhere = CoverageDomain::full(CursorScope::Folder(bifrost_types::FolderId(
            "elsewhere".into(),
        )));
        let root = ObligationKey(b"root".to_vec());
        let check = |planned: &PlannedRequest, outcome: &InventoryRepairOutcome| {
            validate_outcome_shape(planned, outcome, &root)
        };
        let child = |key: &[u8]| bifrost_types::InventoryObligation::Region {
            key: ObligationKey(key.to_vec()),
            failure_label: "truncated".into(),
            error: bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
                bifrost_types::RequestCause::Malformed {
                    detail: bifrost_types::DiagnosticText::support_only("unrepresentable"),
                },
            ))
            .try_build()
            .expect("valid account error classification"),
            recovery: bifrost_types::RegionRecovery::DurableReplay {
                token: b"tok".to_vec(),
            },
        };
        let split = |residual| {
            recovered(RegionRepairProof::Partitioned {
                proved: Vec::new(),
                residual,
                authority: "test".into(),
            })
        };

        assert!(
            check(&object, &replaced(RegionRepairProof::ExactReplay)).is_err(),
            "a bare split cannot discharge an object through an exact replay"
        );
        assert!(check(&region, &irrelevant).is_err());
        assert!(check(&object, &irrelevant).is_ok());
        assert!(check(&region, &replaced(RegionRepairProof::ExactReplay)).is_ok());
        assert!(
            check(
                &region,
                &recovered(RegionRepairProof::CoveredBy {
                    domain: elsewhere.clone()
                })
            )
            .is_err(),
            "ids recovered for one scope cannot ride a proof about another"
        );
        assert!(
            check(
                &region,
                &recovered(RegionRepairProof::Partitioned {
                    proved: vec![CoverageDomain::full(scope()), elsewhere],
                    residual: Vec::new(),
                    authority: "test".into(),
                })
            )
            .is_err()
        );
        assert!(
            check(
                &region,
                &recovered(RegionRepairProof::CoveredBy {
                    domain: CoverageDomain::full(scope())
                })
            )
            .is_ok()
        );
        // A child reusing the request's key or its lineage root is refused by
        // the ledger later, so it is refused here before its ids publish.
        assert!(check(&region, &split(vec![child(b"k")])).is_err());
        assert!(check(&region, &split(vec![child(b"root")])).is_err());
        assert!(check(&region, &split(vec![child(b"fresh")])).is_ok());
    }

    #[test]
    fn a_deferred_resolution_names_its_obligation() {
        let resolution = planned(InventoryRepairTarget::Region {
            replay: b"tok".to_vec(),
        })
        .deferred();
        let RepairResolution::Deferred { key, .. } = resolution else {
            panic!("shape");
        };
        assert_eq!(key.0, b"k".to_vec());
    }
}

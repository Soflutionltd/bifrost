//! Writer operations: repair.

use super::*;

/// Repair resolutions waiting for the consumer's acknowledgement of the batch
/// that carried their recovered ids. A proof alone never discharges a
/// recovered object's obligation.
///
/// Only one side waits. The writer parks a pass's resolutions in the same turn
/// that mints and broadcasts its batch (`apply_repair`), so the
/// acknowledgement is always the later of the two; an acknowledgement that
/// finds nothing parked has nothing to pair with, ever, and is not remembered.
#[derive(Default)]
pub(super) struct RepairPairing {
    pub(super) pending: HashMap<crate::cursor::AckToken, Vec<crate::repair::RepairResolution>>,
}

impl Writer {
    pub(super) async fn apply_repair(
        &mut self,
        resolutions: Vec<crate::repair::RepairResolution>,
        publication: Option<crate::repair::RepairPublication>,
        done: oneshot::Sender<Result<usize, Error>>,
    ) {
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let pending_repairs = &mut self.repairs.pending;

        // A repair discharges only once the CONSUMER has acknowledged the batch
        // of recovered ids. Minted, sent and parked with no await between, so
        // the acknowledgement is processed after the park, by a later turn of
        // this serial writer.
        // A gate bound to another ledger refuses this turn whole: nothing is
        // applied and no attempt is charged. A pass that spans several scopes
        // runs one turn per scope, so turns before the refused one keep what
        // they applied.
        if done.is_closed() {
            return;
        }
        let token = match publication.map(|publication| {
            publication
                .reservation
                .admit(|admission| {
                    if let Some(boundary) = publication.boundary {
                        match boundary.peek() {
                            crate::cancel::BoundaryRequest::Pause => return Err(Error::Paused),
                            crate::cancel::BoundaryRequest::Stop => {
                                return Err(Error::ShuttingDown);
                            }
                            _ => {}
                        }
                    }
                    if publication
                        .fence
                        .is_some_and(|fence| self.coverage.scope_fence(&publication.scope) != fence)
                    {
                        return Err(Error::Superseded);
                    }
                    crate::repair::publish_recovered(
                        admission,
                        &self.coverage,
                        &publication.scope,
                        &publication.ids,
                        publication.fence,
                    )
                })
                .unwrap_or(Err(Error::ShuttingDown))
        }) {
            Some(Err(error)) => {
                let _ = done.send(Err(error));
                return;
            }
            Some(Ok(token)) => token,
            None => None,
        };
        if let Some(token) = token {
            park_pending_repair(
                &account_id,
                &self.coverage,
                pending_repairs,
                token,
                resolutions,
            );
            // Nothing closed in this turn: the parked resolutions close at
            // the acknowledgement, if the ledger accepts them then.
            let _ = done.send(Ok(0));
            return;
        }
        // Never published to a numbered receiver: nothing recovered may
        // discharge.
        let result = apply_repair_resolutions(
            &account_id,
            &store,
            &self.coverage,
            ledger,
            resolutions,
            false,
        )
        .await;
        let _ = done.send(result);
    }
    pub(super) async fn acknowledge_publication(
        &mut self,
        publication: crate::cursor::AckToken,
        done: oneshot::Sender<Result<(), Error>>,
    ) {
        let account_id = self.account_id.clone();
        let store = Arc::clone(&self.store);
        let coverage = Arc::clone(&self.coverage);
        let ledger = self.ledger.as_mut().expect("ledger loaded before dispatch");
        let pending_repairs = &mut self.repairs.pending;

        // The REPAIR lane specifically: a checkpoint publication's id
        // resolves to `Unknown` here rather than being consumed, so a
        // consumer cannot discharge a checkpoint through this path and
        // leave the later `ack` short-circuiting as already
        // persisted over a store write that never happened.
        let lookup = coverage.claim_repair(publication.clone());
        // Resolutions parked under this EXACT token are applied whatever the
        // lookup says short of `Unknown`. A store failure puts them back, so a
        // retry of the same acknowledgement re-applies them; before that, the
        // retry found nothing parked, took the ack-first branch and answered
        // `Ok` while the discharge the consumer had just been told failed was
        // left to a later repair pass. And the retry can meet
        // `AlreadyPersisted`: the repair watermark is shared by every repair
        // publication, so another pass settling in between raises it over
        // this token, which says nothing about this pass.
        let parked = match lookup {
            ClaimLookup::Unknown => None,
            _ => pending_repairs.remove(&publication),
        };
        let result = match (parked, lookup) {
            (Some(resolutions), _) => {
                let outcome = apply_repair_resolutions(
                    &account_id,
                    &store,
                    &coverage,
                    ledger,
                    resolutions.clone(),
                    true,
                )
                .await;
                match outcome {
                    Ok(_) => {
                        coverage.settle_repair(publication);
                        Ok(())
                    }
                    Err(error) => {
                        // The staged ledger was dropped, so nothing of the pass
                        // landed; the pair is exactly as it was before.
                        pending_repairs.insert(publication, resolutions);
                        Err(Error::AckStore(Box::new(error)))
                    }
                }
            }
            // Nothing parked: the pass was evicted at the parking cap, or the
            // token is a receipt this writer never parked (another
            // attachment's, or a batch a numbered receiver never took). The
            // park precedes every acknowledgement it could pair with, so
            // nothing is remembered for a later pairing. The obligations stay
            // owed in the ledger, which is the conservative direction; the
            // `Ok` is `RepairAccepted`, an acknowledgement of delivery that
            // promises no write.
            // `Folded` cannot come from the repair stream, which never
            // supersedes; answered like any other resolved lookup.
            (None, ClaimLookup::Apply(_) | ClaimLookup::Replay(_) | ClaimLookup::Folded(_)) => {
                coverage.settle_repair(publication);
                Ok(())
            }
            // Idempotent: this publication was already applied.
            (None, ClaimLookup::AlreadyPersisted) => Ok(()),
            (None, ClaimLookup::Unknown) => {
                Err(Error::AckRejected(AckRejection::UnknownPublication))
            }
        };
        let _ = done.send(result);
    }
}

/// Ceiling on repair passes parked waiting for a consumer acknowledgement.
///
/// A consumer that never acknowledges repair batches would otherwise
/// accumulate one entry per pass for the life of the attachment. Evicting the
/// oldest costs nothing durable: its obligations were never discharged, so they
/// are still owed and a later pass retries them. That includes a pass whose
/// acknowledgement failed with a store error and was re-parked for the retry:
/// evicted before the retry arrives, the retry is answered `RepairAccepted`
/// and the discharge waits for a later pass.
///
/// "Oldest" is the smallest token, which is mint order: every parked token was
/// minted by this writer's own ledger, inside the turn that parked it, so the
/// keys share one issuer and the incoming token is always the newest.
pub(super) const PARKED_REPAIR_CAP: usize = 64;

pub(super) fn park_pending_repair(
    account_id: &AccountId,
    coverage: &crate::cursor::PendingCoverage,
    parked: &mut HashMap<crate::cursor::AckToken, Vec<crate::repair::RepairResolution>>,
    publication: crate::cursor::AckToken,
    resolutions: Vec<crate::repair::RepairResolution>,
) {
    if parked.len() >= PARKED_REPAIR_CAP
        && let Some(oldest) = parked.keys().min().cloned()
    {
        parked.remove(&oldest);
        // Its coverage claim goes with it, or a consumer that reads repair
        // batches and never acknowledges them grows the ledger's pending
        // claims while this map stays capped.
        coverage.retire(oldest);
        tracing::warn!(
            target: "bifrost.sync.repair",
            account = ?account_id,
            cap = PARKED_REPAIR_CAP,
            "repair resolutions awaiting acknowledgement at capacity; the oldest pass stays owed"
        );
    }
    parked.insert(publication, resolutions);
}

/// Fold one repair pass's outcomes into the ledger.
///
/// The ordering that matters: a `Recovered` resolution discharges ONLY when the
/// consumer has acknowledged the publication carrying its id. Discharging
/// before that recreates the original silent loss - the engine would forget the
/// obligation while the consumer never learned the object exists. If the
/// publication was never acknowledged (no subscriber, lag, cancellation) the
/// obligation simply stays open and a later pass tries again; a crash between
/// publish and acknowledgement costs a duplicate recovery, which is the same
/// at-least-once asymmetry ordinary checkpoint delivery already has.
///
/// Answers, once the ledger is durable, how many of the requested sightings
/// the ledger closed or replaced: a repair that closed its bound sighting, or
/// a split the ledger accepted (a `Stalled` one included - the sighting was
/// still answered, the charge is the lineage's). A refused split, a stale
/// binding, a non-covering `CoveredBy` and every path that only records an
/// attempt count nothing.
pub(super) async fn apply_repair_resolutions(
    account_id: &AccountId,
    store: &Arc<super::FencedStore>,
    coverage: &crate::cursor::PendingCoverage,
    ledger: &mut crate::cursor::DebtLedger,
    resolutions: Vec<crate::repair::RepairResolution>,
    published_and_acknowledged: bool,
) -> Result<usize, Error> {
    let now = jiff::Timestamp::now().as_second();
    // Keep the authoritative in-memory ledger aligned with durable state. A
    // failed write must not leave a discharge or attempt available to a later
    // unrelated writer request.
    let mut candidate = ledger.stage();
    let mut resolved = 0;

    for resolution in resolutions {
        // Every result, whatever it says, answers only the exact entry it was
        // planned against. Evidence ingested while the pass was out - a walk,
        // a replayed or imported receipt, a split - stamps a fresh revision,
        // and a result for the replaced evidence must neither close nor charge
        // what the key owes now: the next pass plans against that instead. A
        // closed entry is refused the same way, so a covering proof that landed
        // first leaves nothing to charge, which cannot uncap anything because a
        // closed key is never planned again.
        let (crate::repair::RepairResolution::Recovered { key, binding, .. }
        | crate::repair::RepairResolution::Irrelevant { key, binding, .. }
        | crate::repair::RepairResolution::Replaced { key, binding, .. }
        | crate::repair::RepairResolution::Deferred { key, binding }
        | crate::repair::RepairResolution::Refused { key, binding }) = &resolution;
        if !candidate.binds(key, *binding) {
            tracing::debug!(
                target: "bifrost.sync.repair",
                account = ?account_id,
                "repair result refused: the obligation moved on since it was read"
            );
            continue;
        }
        match resolution {
            crate::repair::RepairResolution::Recovered {
                key,
                attempt,
                binding,
            } => {
                if !published_and_acknowledged {
                    // Recovered but never delivered. Costs an attempt while the
                    // entry is still automatic and stays owed, which is the
                    // conservative direction.
                    candidate.charge_result(&key, binding, crate::repair::DEFAULT_REPAIR_BUDGET);
                    continue;
                }
                resolved += usize::from(candidate.discharge_repaired(
                    &key,
                    binding,
                    crate::cursor::DischargeEvidence::RepairedAndPublished { attempt },
                ));
            }
            crate::repair::RepairResolution::Irrelevant {
                key,
                detail,
                binding,
            } => {
                // Nothing was published and nothing needs to be: absence from
                // an old inventory snapshot is not a deletion to apply against
                // current consumer state.
                resolved += usize::from(candidate.discharge_repaired(
                    &key,
                    binding,
                    crate::cursor::DischargeEvidence::ProvedIrrelevant { detail },
                ));
            }
            crate::repair::RepairResolution::Replaced {
                key,
                proof,
                binding,
                needs_delivery,
            } => {
                if needs_delivery && !published_and_acknowledged {
                    // The proof accounts for recovered entries no consumer
                    // received: the region stays owed, as an undelivered
                    // object recovery does.
                    candidate.charge_result(&key, binding, crate::repair::DEFAULT_REPAIR_BUDGET);
                    continue;
                }
                resolved += usize::from(apply_replacement(
                    &mut candidate,
                    coverage,
                    &key,
                    &proof,
                    binding,
                    now,
                ));
            }
            // A deferral, the account's own or one the pass made for an
            // unanswered or unusable answer, is charged by the same rule as a
            // refusal: once an operator took the entry over, it no longer
            // measures whether automatic retry of the lineage works.
            crate::repair::RepairResolution::Deferred { key, binding }
            | crate::repair::RepairResolution::Refused { key, binding } => {
                candidate.charge_result(&key, binding, crate::repair::DEFAULT_REPAIR_BUDGET);
            }
        }
    }

    persist_ledger_only(account_id, store, &candidate).await?;
    candidate.commit(ledger);
    Ok(resolved)
}

/// Apply a region proof, which either discharges the region or splits it.
/// Answers whether the ledger closed or replaced the bound sighting.
fn apply_replacement(
    ledger: &mut crate::cursor::DebtLedger,
    coverage: &crate::cursor::PendingCoverage,
    key: &bifrost_types::ObligationKey,
    proof: &bifrost_types::RegionRepairProof,
    binding: crate::cursor::RepairBinding,
    now: i64,
) -> bool {
    let generation = binding.generation();
    match proof {
        // The account consumed the exact region its own durable token named and
        // accounted for every result. Identity is what is checked here, not set
        // inclusion - the lattice cannot do algebra over an opaque token.
        bifrost_types::RegionRepairProof::ExactReplay => ledger.discharge_repaired(
            key,
            binding,
            crate::cursor::DischargeEvidence::ProvedIrrelevant {
                detail: "exact replay of the named region accounted for every result".into(),
            },
        ),
        // Expressible in the lattice, so the engine checks it rather than
        // taking the account's word. Against the observation the request
        // named, and it closes only that one: another sighting of the key in
        // a domain this proof does not reach stays owed.
        //
        // A proof that does not cover the bound sighting is a refusal, charged
        // as a refused split is: left uncharged, an account answering every
        // pass with the same non-covering domain keeps the sighting planned
        // for ever without its lineage ever running out.
        bifrost_types::RegionRepairProof::CoveredBy { domain } => {
            let verdict = ledger.bound_observation(key, binding).map(|observation| {
                crate::cursor::check_region_proof(proof, &observation.domain, generation)
            });
            match verdict {
                Some(Ok(())) => ledger.discharge_repaired(
                    key,
                    binding,
                    crate::cursor::DischargeEvidence::CoveringWalk {
                        domain: domain.clone(),
                    },
                ),
                Some(Err(refusal)) => {
                    tracing::warn!(
                        target: "bifrost.sync.repair",
                        refusal = ?refusal,
                        "refusing a covering proof that does not cover its sighting"
                    );
                    ledger.charge_result(key, binding, crate::repair::DEFAULT_REPAIR_BUDGET);
                    false
                }
                None => false,
            }
        }
        bifrost_types::RegionRepairProof::Partitioned {
            proved, residual, ..
        } => {
            // Resolved BEFORE the swap: an accepted replacement closes the
            // answered sighting, which closes `key` when it was its last open
            // one, and a closed key is never charged, so resolving after would
            // silently drop the one charge that caps a key-rotating loop.
            let lineage = ledger.open_lineage(key);
            // The residue is stamped with a generation issued NOW, above every
            // walk already running, so neither this split's own proofs nor a
            // walk that predates the repair's observation can discharge what
            // the split just reported owed. See `replace_obligation`. The floor
            // first: a standalone writer's allocator is not seeded from the
            // ledger it loads, so it can sit below the binding, or below debt
            // already recorded, and a residue minted there would be older
            // than the proofs it must outlive.
            coverage.raise_generation_floor(ledger.latest_generation().max(generation));
            let residue = coverage.next_generation();
            match ledger.replace_obligation(key, proved, residual, binding, residue, now) {
                Ok(crate::cursor::ReplacementProgress::Stalled) => {
                    // Reshaped without improving anything. Charged against the
                    // lineage so an account cannot loop forever by rotating
                    // keys and tokens over the same unresolved extent.
                    if let Some(lineage) = lineage {
                        ledger.charge_lineage(&lineage, crate::repair::DEFAULT_REPAIR_BUDGET);
                    }
                    true
                }
                Ok(crate::cursor::ReplacementProgress::Progressed) => true,
                // An operator decision (or a spent budget) landed while this
                // result was in flight. The refusal preserved it, and charging
                // would bill the lineage for work nobody asked to continue.
                Err(crate::cursor::ReplacementRefusal::PolicyNoLongerRetrying) => {
                    tracing::debug!(
                        target: "bifrost.sync.repair",
                        "region replacement refused: the obligation is no longer retrying"
                    );
                    false
                }
                Err(refusal) => {
                    tracing::warn!(
                        target: "bifrost.sync.repair",
                        refusal = ?refusal,
                        "refusing a region replacement"
                    );
                    // A refusal changes nothing, so `key` is exactly as open as
                    // it was: a malformed or colliding split against an open
                    // automatic obligation charges its lineage (repeating it is
                    // a loop), and one against a closed or unknown key, or an
                    // entry an operator has taken over, charges nothing.
                    ledger.charge_result(key, binding, crate::repair::DEFAULT_REPAIR_BUDGET);
                    false
                }
            }
        }
        // A proof shape this engine cannot check proves nothing. The repair
        // pass refuses it before publishing; a resolution built by another
        // door is refused here the same way, and charged so it cannot loop.
        _ => {
            ledger.charge_result(key, binding, crate::repair::DEFAULT_REPAIR_BUDGET);
            false
        }
    }
}

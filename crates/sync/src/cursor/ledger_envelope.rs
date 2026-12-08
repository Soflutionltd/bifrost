//! Durable serialization for the whole [`DebtLedger`].
//!
//! `CheckpointStore::apply_transition` takes a checkpoint and the account's
//! entire ledger as one atomic write. The checkpoint half has had
//! [`encode_envelope`](super::envelope::encode_envelope) since the store trait
//! existed; the ledger half had nothing, so a persistent backend could store
//! only one of the two things the atomicity contract is about. A consumer
//! forced to keep ledgers in a process-lifetime map forgets accepted debt on
//! restart, and a degraded scope comes back looking clean until something
//! re-enumerates it - which is the exact silent-loss shape the ledger exists to
//! prevent, arriving through the persistence layer instead of through a walk.
//!
//! This module is the missing half. It is maintained TOGETHER with
//! `envelope.rs` and copies its conventions on purpose: same header shape, same
//! little-endian length-prefixed primitives, a version window, and the same rule
//! about where a panic is allowed (encode only, never decode).
//!
//! # Wire format
//!
//! ```text
//!   1 byte    magic = 0xB6      (0xB5 is the cursor envelope)
//!   3 bytes   reserved (zero)
//!   4 bytes   version (little-endian u32)
//!   4 bytes   entry count       -> N ledger entries
//!   4 bytes   barrier count     -> N barrier incidents
//!   4 bytes   proof count       -> N (generation, CoverageDomain) pairs
//! ```
//!
//! Two further sections follow the proofs, in the payload rather than in the
//! header, each a `u32` count and that many rows:
//!
//! - `(CursorScope, DischargeAudit)` pairs, the compacted terminal history
//!   (since version 2);
//! - `(lineage key, attempts u32, exhausted u8)` rows, the per-lineage retry
//!   budgets (since version 3).
//!
//! Version 25 adds a counted rebaseline-demand table before optional reasons.
//!
//! Version 24 adds two counted retirement tables after the bare purge
//! tables, backfill first. Each row is a length-prefixed scope, a u64
//! attachment epoch and a u64 sequence. Earlier versions owe no retirement
//! ops.
//!
//! Version 32 adds the counted directive restart intent table after live
//! exposure. Each row is a length-prefixed scope.
//!
//! Version 15 may append a `u32` reason count and `(record kind u8, key bytes,
//! reason tag u8)` rows. This table is omitted when every reason is unknown.
//! The payload must be consumed exactly; trailing bytes are refused.
//!
//! Version 3 moved the retry budget off the discharged lineage-root entry and
//! into its own table. The repository owner ruled that no consumer had
//! persisted a ledger when it did, so it raised `MIN_MIGRATABLE_LEDGER` to
//! itself rather than synthesizing budgets
//! from the old per-entry counters - which, for a split lineage, disagreed
//! with each other (the root held the count, every child held zero).
//!
//! Version 4 added the `Internal` account error kind (tag 10) to the error
//! digest's vocabulary and changed nothing else, so a version-3 row is read as
//! is; a version-3 row carrying tag 10 is corrupt, because no version-3 writer
//! produced one.
//!
//! Version 5 adds Event resource (tag 11) and scope (tag 9) to the error
//! digest. Versions 3 and 4 remain readable without those tags.
//!
//! Version 6 adds DirectoryGateway scope (tag 10); older versions reject it.
//!
//! Version 7 adds Submission, CloudFile and UploadSession scopes (tags 11-13);
//! older versions reject them.
//!
//! Version 8 adds the `ControlWaitEnded` account error kind (kind tag 11);
//! older versions reject it.
//!
//! Version 9 adds Google provider (tag 6) and Calendar, People and Drive
//! protocols (tags 10-12); older versions reject those tags.
//!
//! Version 10 adds `AccountClosed` (kind tag 12); older versions reject it.
//!
//! Version 12 removes the mirrored attempt count from policy tag 0 and splits
//! entry and barrier policy types. Versions 3 through 11 still decode: open
//! entry counters must match the lineage row, and inert barrier counters are
//! discarded. Waiver identities and signed Unix seconds keep their wire form.
//!
//! Version 13 adds the Owner error scope (tag 15), carrying PrincipalId.
//! Older rows retain their native Mailbox scope spelling; ambiguous historical
//! ids are never guessed into principals.
//!
//! Version 14 adds PayloadTooLarge and PreconditionFailed request subkinds
//! (tags 2 and 3 under kind tag 6); older rows reject these new tags.
//!
//! Version 15 adds an optional trailing table of UnsupportedReason values for
//! entry and barrier error digests. Versions 3-14 restore reasons as unknown.
//!
//! Version 16 adds the `Protocol::ManageSieve` tag (13); older rows reject it.
//!
//! A `BarrierIncident::resume_from` nests a whole cursor envelope through
//! `encode_envelope` / `decode_envelope` rather than re-deriving one: the
//! checkpoint codec owns that layout and its migration chain, and a second
//! decoder for the same bytes is a second thing to keep correct.
//!
//! # Why the error is a digest and not a reconstruction
//!
//! `LedgerEntry::last_error` and `BarrierIncident::evidence` contain
//! `ErrorDigest`: kind, optional unsupported reason, scope, operation, provider,
//! protocol and diagnostics.
//! They are historical operator evidence, not live `AccountError` values.
//! No cause, recovery advice, message key, throttle override or partial-commit
//! record is reconstructed. Repair uses the separately retained target.
//!
//! The digest representation did not change the byte layout of the error
//! record; every version in `[MIN_MIGRATABLE_LEDGER, LEDGER_ENVELOPE_VERSION]`
//! reads through the existing migrations. Diagnostic text keeps its
//! visibility; malformed diagnostic tokens are rejected as corrupt input.

use std::collections::BTreeMap;

use super::envelope::{
    decode_envelope, decode_scope, encode_envelope, encode_scope, write_bytes, write_string,
};
use super::ledger::{
    BarrierIncident, BarrierPolicy, DebtLedger, DischargeAudit, DischargeEvidence, EntryPolicy,
    ErrorDigest, LedgerEntry, LineageBudget, Observation, OperatorId, ProofStatus, UnixSeconds,
};
use super::ledger::{
    RebaselineDemand, RebaselineReason, RebaselineTarget, StagedRebaseline, StagedRebaselinePrior,
};
use crate::error::{Error, LedgerFault};
use bifrost_types::wire::ledger::{
    decode_diagnostics, decode_domain, decode_error_kind, decode_error_scope, decode_operation,
    decode_protocol, decode_provider, decode_repair_target, encode_diagnostics, encode_domain,
    encode_error_kind, encode_error_scope, encode_operation, encode_protocol, encode_provider,
    encode_repair_target,
};
use bifrost_types::{ObligationKey, wire::Reader};

/// Current ledger envelope version. Bumped whenever the layout below changes
/// in a way an older decoder would misread, including a new tag in a
/// vocabulary an older decoder would refuse.
// Version 15 retains optional unsupported reasons on durable refusals.
// Version 16 adds the ManageSieve protocol tag (13).
// Version 17 adds the Recipient error-scope tag (16).
// Version 18 adds the ProxyAuthentication transport error subtag (3).
// Version 19 adds the Filter error-scope tag (17), carrying ServerFilterId.
// Version 20 adds the table of scopes owed a backfill purge, after the lineage
// budgets; older rows read it as empty.
// Version 21 adds the table of scopes owed a change-cursor purge, after the
// backfill one. A version-20 row reads it as a copy of the backfill table: a
// version-20 mark was written by a deletion that owed both rows.
// Version 22 gives every entry a list of observations (domain, generation,
// repair target, error) and a separate generation high-water, so two
// sightings of a key in disjoint domains are both owed. An older row decodes
// as one observation at its stored stamp. Unsupported reasons for entries
// move to record 2, keyed by entry and observation position.
// Version 23 adds the IdentityListingTooLarge unsupported-reason tag (19).
// Version 24 adds the per-lane retirement op tables before optional reasons.
// Version 25 adds rebaseline demands before optional reasons.
// Version 26 adds the staged rebaseline undo table after repaired children.
// Version 27 adds the DeliveryGap rebaseline reason tag (6).
// Version 28 adopts shared vocabulary version 28, which advertises the
// ScheduledSendsList operation tag (83). No layout change. The tag was already
// writable from version 23 and decodes from there.
// Version 29 adds the namespace-bound topology listing history.
// Version 30 adds a counted table of scopes armed for live exposure.
// Version 31 adds the InventorySighting rebaseline reason tag (7).
// Version 32 adds the counted directive restart intent table before optional reasons.
// Version 33 adopts shared vocabulary version 33: UID coverage coordinates are
// written under tag 5 with the IMAP message view. Tag 2, the viewless form of
// every older row, still reads, as coverage of unknown view that only a full
// walk discharges and that never discharges anything.
// Version 34 gives every observation its list of sighting identities (report
// origin and obligation ordinal) and every entry the identities a bound repair
// closed, each a count then 20-byte items, after the observation's error and
// after the entry's first sighting. An older row reads both as empty. Acknowledgement
// tokens nest per-report ledger rows, so a token minted at this version
// carries its sightings with no token version change.
pub const LEDGER_ENVELOPE_VERSION: u32 = 34;
const _: () = assert!(LEDGER_ENVELOPE_VERSION >= SIGHTINGS_VERSION);
const _: () =
    assert!(LEDGER_ENVELOPE_VERSION >= bifrost_types::wire::ledger::VIEWED_UID_RANGE_VERSION);
const RESTART_INTENT_VERSION: u32 = 32;
const INVENTORY_SIGHTING_VERSION: u32 = 31;
const LIVE_EXPOSURE_VERSION: u32 = 30;
const TOPOLOGY_LISTED_VERSION: u32 = 29;
/// First ledger version whose rebaseline demands may carry reason tag 6.
const DELIVERY_GAP_REASON_VERSION: u32 = 27;
const STAGED_REBASELINES_VERSION: u32 = 26;
const REBASELINE_DEMANDS_VERSION: u32 = 25;
const RETIREMENT_OPS_VERSION: u32 = 24;
/// First ledger version whose reason table may carry tag 19.
const IDENTITY_LISTING_REASON_VERSION: u32 = 23;
const _: () = assert!(LEDGER_ENVELOPE_VERSION >= bifrost_types::wire::ledger::VOCABULARY_VERSION);

/// Lowest ledger envelope version still readable by this engine.
///
/// A durable row outside `[MIN_MIGRATABLE_LEDGER, LEDGER_ENVELOPE_VERSION]`
/// decodes to `Error::LedgerUnreadable` (`TooOld` / `TooNew`), as corrupt
/// bytes do. Attach discards such a row together with every checkpoint of the
/// account; any other error from `get_ledger` reads as a store failure and
/// leaves the row in place.
pub const MIN_MIGRATABLE_LEDGER: u32 = 3;

const MAGIC: u8 = 0xB6;
const HEADER_LEN: usize = 20;

/// Serialize a whole `DebtLedger`.
///
/// # Panics
///
/// Panics if an in-memory field or count exceeds the u32 wire limit, or a
/// nested change cursor has an unsupported outer envelope version. Shared
/// vocabulary encoders match exhaustively in bifrost-types.
#[must_use]
pub fn encode_ledger(ledger: &DebtLedger) -> Vec<u8> {
    encode_ledger_with_reasons(ledger, encode_unsupported_reason)
}

/// The pre-v20 layout (no purge table, one domain per entry), for tests that
/// build historical rows by re-labelling it.
#[cfg(test)]
fn encode_ledger_before_purges(ledger: &DebtLedger) -> Vec<u8> {
    encode_ledger_layout(ledger, encode_unsupported_reason, PurgeTables::None, true)
}

/// The v20 layout (backfill purge table only), labelled version 20.
#[cfg(test)]
fn encode_ledger_v20(ledger: &DebtLedger) -> Vec<u8> {
    let mut bytes = encode_ledger_layout(
        ledger,
        encode_unsupported_reason,
        PurgeTables::Backfill,
        true,
    );
    bytes[4..8].copy_from_slice(&20u32.to_le_bytes());
    bytes
}

/// The v21 layout (both purge tables, one domain per entry), labelled
/// version 21. Also the store conformance suite's historical fixture.
pub(crate) fn encode_ledger_v21(ledger: &DebtLedger) -> Vec<u8> {
    let mut bytes =
        encode_ledger_layout(ledger, encode_unsupported_reason, PurgeTables::Both, true);
    bytes[4..8].copy_from_slice(&21u32.to_le_bytes());
    bytes
}

/// Which purge tables a layout carries.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PurgeTables {
    #[cfg(test)]
    None,
    #[cfg(test)]
    Backfill,
    Both,
}

fn encode_ledger_with_reasons(
    ledger: &DebtLedger,
    encode_reason: impl Fn(bifrost_types::UnsupportedReason) -> Option<u8>,
) -> Vec<u8> {
    encode_ledger_layout(ledger, encode_reason, PurgeTables::Both, false)
}

/// `single_domain` writes the pre-v22 entry layout (and its record-0 reason
/// keys) from each entry's first observation, for historical-row tests only.
fn encode_ledger_layout(
    ledger: &DebtLedger,
    encode_reason: impl Fn(bifrost_types::UnsupportedReason) -> Option<u8>,
    purge_tables: PurgeTables,
    single_domain: bool,
) -> Vec<u8> {
    let entries: Vec<&LedgerEntry> = ledger.entries().collect();
    let barriers: Vec<&BarrierIncident> = ledger.barriers().collect();
    let proved = ledger.proved();

    let mut out = Vec::new();
    out.push(MAGIC);
    out.extend_from_slice(&[0u8, 0, 0]);
    out.extend_from_slice(&LEDGER_ENVELOPE_VERSION.to_le_bytes());
    write_count(&mut out, entries.len(), "entries");
    write_count(&mut out, barriers.len(), "barriers");
    write_count(&mut out, proved.len(), "proofs");
    debug_assert_eq!(out.len(), HEADER_LEN);

    for entry in entries {
        if single_domain {
            encode_single_domain_entry(&mut out, entry);
        } else {
            encode_entry(&mut out, entry);
        }
    }
    for barrier in barriers {
        encode_barrier(&mut out, barrier);
    }
    for (generation, domain) in proved {
        out.extend_from_slice(&generation.to_le_bytes());
        encode_domain(&mut out, domain);
    }

    let compacted = ledger.compacted();
    write_count(&mut out, compacted.len(), "discharge audits");
    for (scope, audit) in compacted {
        write_bytes(&mut out, &encode_scope(scope));
        out.extend_from_slice(&audit.count.to_le_bytes());
        // Fixed 32 bytes, written as the digest sum's own little-endian byte
        // order rather than through an integer type: the root is a 256-bit
        // value, and routing it through anything narrower is how a durable
        // record silently loses half of one.
        out.extend_from_slice(&audit.root);
        out.extend_from_slice(&audit.latest_generation.to_le_bytes());
    }

    let lineages = ledger.lineages();
    write_count(&mut out, lineages.len(), "lineage budgets");
    for (lineage, budget) in lineages {
        write_bytes(&mut out, &lineage.0);
        out.extend_from_slice(&budget.attempts.to_le_bytes());
        out.push(u8::from(budget.exhausted));
    }
    // v20: scopes owed a backfill purge; v21: scopes owed a change-cursor
    // purge. Each always present in its version (count may be zero).
    let lanes: &[crate::cursor::PurgeLane] = match purge_tables {
        #[cfg(test)]
        PurgeTables::None => &[],
        #[cfg(test)]
        PurgeTables::Backfill => &[crate::cursor::PurgeLane::Backfill],
        PurgeTables::Both => &crate::cursor::PurgeLane::ALL,
    };
    for &lane in lanes {
        let purges = ledger.purges_owed(lane);
        write_count(&mut out, purges.len(), "purges owed");
        for scope in purges {
            write_bytes(&mut out, &encode_scope(scope));
        }
    }
    if !single_domain {
        for lane in crate::PurgeLane::ALL {
            let owed = ledger.retirements_owed(lane);
            write_count(&mut out, owed.len(), "retirements owed");
            for (scope, op) in owed {
                write_bytes(&mut out, &encode_scope(scope));
                out.extend_from_slice(&op.epoch().to_le_bytes());
                out.extend_from_slice(&op.sequence().to_le_bytes());
            }
        }
        let demands = ledger.rebaseline_demands();
        write_count(&mut out, demands.len(), "rebaseline demands");
        for demand in demands {
            write_rebaseline_demand(&mut out, demand);
        }
        let repaired = ledger.rebaseline_repaired();
        write_count(&mut out, repaired.len(), "repaired rebaseline children");
        for (scope, namespace) in repaired {
            write_bytes(&mut out, &encode_scope(scope));
            write_namespace(&mut out, namespace);
        }
        let staged = &ledger.staged_rebaselines;
        write_count(&mut out, staged.len(), "staged rebaselines");
        for entry in staged {
            out.extend_from_slice(entry.attempt.as_bytes());
            write_bytes(&mut out, &encode_scope(&entry.scope));
            out.extend_from_slice(entry.staged.as_bytes());
            match &entry.prior {
                StagedRebaselinePrior::Nothing => out.push(0),
                StagedRebaselinePrior::Demand(demand) => {
                    out.push(1);
                    write_rebaseline_demand(&mut out, demand);
                }
                StagedRebaselinePrior::Repaired(namespace) => {
                    out.push(2);
                    write_namespace(&mut out, namespace);
                }
            }
        }
    }
    if !single_domain {
        write_count(&mut out, ledger.topology_listed.len(), "topology listings");
        for scope in &ledger.topology_listed {
            write_bytes(&mut out, &encode_scope(scope));
        }
        write_count(&mut out, ledger.live_exposure.len(), "live exposure");
        for scope in &ledger.live_exposure {
            write_bytes(&mut out, &encode_scope(scope));
        }
    }
    if !single_domain {
        write_count(&mut out, ledger.restart_intents.len(), "restart intents");
        for scope in &ledger.restart_intents {
            write_bytes(&mut out, &encode_scope(scope));
        }
    }
    // Optional v15 extension, keyed by record identity so historical digest
    // layouts remain readable. No extension is needed when no reason is known.
    // Record 0 (an entry's one error) is pre-v22; v22 writes record 2, an
    // observation named by its entry key and position.
    let reasons: Vec<_> = ledger
        .entries()
        .flat_map(|entry| {
            entry
                .observations()
                .iter()
                .enumerate()
                .take(if single_domain { 1 } else { usize::MAX })
                .filter_map(|(index, observation)| {
                    observation
                        .last_error
                        .unsupported_reason
                        .and_then(&encode_reason)
                        .map(|tag| {
                            if single_domain {
                                (0u8, &entry.key, None, tag)
                            } else {
                                (2u8, &entry.key, Some(index), tag)
                            }
                        })
                })
        })
        .chain(ledger.barriers().filter_map(|barrier| {
            barrier
                .evidence
                .unsupported_reason
                .and_then(&encode_reason)
                .map(|tag| (1u8, &barrier.key, None, tag))
        }))
        .collect();
    if !reasons.is_empty() {
        write_count(&mut out, reasons.len(), "unsupported reasons");
        for (record, key, index, reason) in reasons {
            out.push(record);
            write_bytes(&mut out, &key.0);
            if let Some(index) = index {
                write_count(&mut out, index, "observation index");
            }
            out.push(reason);
        }
    }
    out
}

fn write_rebaseline_demand(out: &mut Vec<u8>, demand: &RebaselineDemand) {
    out.extend_from_slice(demand.id.as_bytes());
    match &demand.target {
        RebaselineTarget::Account => out.push(0),
        RebaselineTarget::Scope(scope) => {
            out.push(1);
            write_bytes(out, &encode_scope(scope));
        }
    }
    out.push(match demand.reason {
        RebaselineReason::UnreadableLedger => 0,
        RebaselineReason::SchemaReset => 1,
        RebaselineReason::RestartScope => 2,
        RebaselineReason::MissingCheckpoint => 3,
        RebaselineReason::UntrustedInventoryResume => 4,
        RebaselineReason::UnprovenContinuation => 5,
        RebaselineReason::DeliveryGap => 6,
        RebaselineReason::InventorySighting => 7,
    });
    match &demand.namespace {
        None => out.push(0),
        Some(namespace) => {
            out.push(1);
            write_namespace(out, namespace);
        }
    }
}

fn read_rebaseline_demand(
    reader: &mut Reader<'_>,
    version: u32,
) -> Result<RebaselineDemand, Error> {
    let id = uuid::Uuid::from_bytes(reader.array()?);
    let target = match reader.u8()? {
        0 => RebaselineTarget::Account,
        1 => RebaselineTarget::Scope(decode_scope(&reader.bytes()?)?),
        _ => {
            return Err(Error::Other(
                "ledger envelope: unknown rebaseline target".into(),
            ));
        }
    };
    let reason = match reader.u8()? {
        0 => RebaselineReason::UnreadableLedger,
        1 => RebaselineReason::SchemaReset,
        2 => RebaselineReason::RestartScope,
        3 => RebaselineReason::MissingCheckpoint,
        4 => RebaselineReason::UntrustedInventoryResume,
        5 => RebaselineReason::UnprovenContinuation,
        6 if version >= DELIVERY_GAP_REASON_VERSION => RebaselineReason::DeliveryGap,
        7 if version >= INVENTORY_SIGHTING_VERSION => RebaselineReason::InventorySighting,
        _ => {
            return Err(Error::Other(
                "ledger envelope: unknown rebaseline reason".into(),
            ));
        }
    };
    let namespace = match reader.u8()? {
        0 => None,
        1 => Some(read_namespace(reader)?),
        _ => {
            return Err(Error::Other(
                "ledger envelope: unknown rebaseline binding".into(),
            ));
        }
    };
    Ok(RebaselineDemand {
        id,
        target,
        reason,
        namespace,
    })
}

/// Decode a whole `DebtLedger` read from a store row.
///
/// Every refusal is `Error::LedgerUnreadable`: out-of-window versions as
/// [`LedgerFault::TooOld`] / [`LedgerFault::TooNew`], everything else
/// (bad magic, truncation, an unknown tag, a failed validation rule) as
/// [`LedgerFault::Corrupt`]. A store's `get_ledger` passes that through
/// unchanged, and attach answers it by discarding the row together with the
/// account's checkpoints: there is no compatibility to preserve, and the
/// alternative is an account that never attaches again.
///
/// A version inside the window is MIGRATED and the result VALIDATED, never
/// healed: see [`decode_ledger_strict`].
pub fn decode_ledger(bytes: &[u8]) -> Result<DebtLedger, Error> {
    decode_ledger_strict(bytes).map_err(|error| {
        let fault = match error {
            Error::SchemaIncompatible => {
                let found = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
                if found > LEDGER_ENVELOPE_VERSION {
                    LedgerFault::TooNew { found }
                } else if found < MIN_MIGRATABLE_LEDGER {
                    LedgerFault::TooOld { found }
                } else {
                    // The outer version is readable; a nested cursor
                    // envelope (a barrier's resume position) is not.
                    LedgerFault::Corrupt("nested cursor envelope schema is unreadable".into())
                }
            }
            other => LedgerFault::Corrupt(other.to_string()),
        };
        Error::LedgerUnreadable(fault)
    })
}

/// Highest walk generation a decoded ledger may hold. Restoring the proof
/// order seeds the allocator one past the ledger's latest generation and
/// every walk increments it, so a value near `u64::MAX` (which no honest
/// writer reaches) would panic the first walk; it is refused as corrupt
/// instead. A ledger already at the ceiling (itself only reachable through
/// corruption) can still persist one more generation and be refused on the
/// next load; that costs one more discard and full re-sync, losing whatever
/// that ledger recorded meanwhile (an operator decision included), but never
/// a panic or a wedge, so the bound is not carried into issuance.
const GENERATION_CEILING: u64 = u64::MAX / 2;

/// Decode with the codec's own split, for ledgers that are not store rows
/// (an acknowledgement token's nested reports keep their token-domain
/// classification).
///
/// Errors:
/// - `Error::Other` for malformed bytes (bad magic, truncation, an unknown
///   tag this codec never wrote).
/// - `Error::SchemaIncompatible` for a version outside
///   `[MIN_MIGRATABLE_LEDGER, LEDGER_ENVELOPE_VERSION]`.
///
/// A version inside the window is MIGRATED, not merely accepted: whatever this
/// returns is current-shaped ledger state, exactly as `decode_envelope` returns
/// a `ChangeCursor` its own consumers will accept.
///
/// Decoded state is VALIDATED, never healed. A duplicated key, a lineage that
/// is not flat, an entry whose lineage has no budget row, a row with no
/// retained member, or a retrying entry disagreeing with its row is
/// `Error::Other`: repairing
/// it would mean choosing which half of a contradiction to believe, and a
/// guessed retry budget is exactly the silent reset budgets exist to stop.
pub(crate) fn decode_ledger_strict(bytes: &[u8]) -> Result<DebtLedger, Error> {
    if bytes.len() < HEADER_LEN {
        return Err(Error::Other("ledger envelope: truncated header".into()));
    }
    if bytes[0] != MAGIC {
        return Err(Error::Other("ledger envelope: bad magic".into()));
    }
    if bytes[1] != 0 || bytes[2] != 0 || bytes[3] != 0 {
        return Err(Error::Other(
            "ledger envelope: reserved header bytes non-zero".into(),
        ));
    }
    let version = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
    if !(MIN_MIGRATABLE_LEDGER..=LEDGER_ENVELOPE_VERSION).contains(&version) {
        return Err(Error::SchemaIncompatible);
    }

    let mut reader = Reader::new(&bytes[HEADER_LEN..], version);
    let entry_count = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]) as usize;
    let barrier_count = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]) as usize;
    let proof_count = u32::from_le_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]) as usize;

    let mut entries = BTreeMap::new();
    let mut legacy_attempts = BTreeMap::new();
    for _ in 0..entry_count {
        let (entry, attempts) = decode_entry(&mut reader, version)?;
        if let Some(attempts) = attempts {
            legacy_attempts.insert(entry.key.clone(), attempts);
        }
        if entries.insert(entry.key.clone(), entry).is_some() {
            return Err(duplicate("entry"));
        }
    }
    let mut barriers = BTreeMap::new();
    for _ in 0..barrier_count {
        let barrier = decode_barrier(&mut reader)?;
        if barriers.insert(barrier.key.clone(), barrier).is_some() {
            return Err(duplicate("barrier"));
        }
    }
    let mut proved = Vec::with_capacity(proof_count.min(1024));
    for _ in 0..proof_count {
        let generation = crate::cursor::WalkGeneration::restore(reader.u64()?);
        proved.push((generation, decode_domain(&mut reader)?));
    }

    let audit_count = reader.u32()? as usize;
    let mut compacted = Vec::with_capacity(audit_count.min(1024));
    for _ in 0..audit_count {
        let scope = decode_scope(&reader.bytes()?)?;
        compacted.push((
            scope,
            DischargeAudit {
                count: reader.u64()?,
                root: reader.array()?,
                latest_generation: crate::cursor::WalkGeneration::restore(reader.u64()?),
            },
        ));
    }

    let lineage_count = reader.u32()? as usize;
    let mut lineages = BTreeMap::new();
    for _ in 0..lineage_count {
        let lineage = ObligationKey(reader.bytes()?);
        let attempts = reader.u32()?;
        let exhausted = match reader.u8()? {
            0 => false,
            1 => true,
            other => return Err(unknown_tag("lineage exhausted flag", other)),
        };
        let budget = LineageBudget {
            attempts,
            exhausted,
        };
        if lineages.insert(lineage, budget).is_some() {
            return Err(duplicate("lineage budget"));
        }
    }

    let mut read_purges = || -> Result<Vec<bifrost_types::CursorScope>, Error> {
        let count = reader.u32()? as usize;
        let mut owed: Vec<bifrost_types::CursorScope> = Vec::new();
        for _ in 0..count {
            let scope = decode_scope(&reader.bytes()?)?;
            if owed.contains(&scope) {
                return Err(duplicate("purge owed"));
            }
            owed.push(scope);
        }
        Ok(owed)
    };
    let backfill_purges_owed = if version >= 20 {
        read_purges()?
    } else {
        Vec::new()
    };
    // A version-20 mark was written by a deletion that owed both rows.
    let change_purges_owed = if version >= 21 {
        read_purges()?
    } else {
        backfill_purges_owed.clone()
    };

    let mut retirements = Vec::new();
    if version >= RETIREMENT_OPS_VERSION {
        for lane in crate::PurgeLane::ALL {
            let count = reader.u32()?;
            let mut seen = std::collections::HashSet::new();
            for _ in 0..count {
                let scope = decode_scope(&reader.bytes()?)?;
                if !seen.insert(scope.clone()) {
                    return Err(duplicate("retirement owed"));
                }
                let fence = crate::AttachmentFence::new(reader.u64()?);
                let op = crate::RetirementOp::new(fence, reader.u64()?);
                retirements.push((scope, lane, op));
            }
        }
    }

    let mut demands = Vec::new();
    let mut repaired = Vec::new();
    if version >= REBASELINE_DEMANDS_VERSION {
        let count = reader.u32()?;
        let mut ids = std::collections::HashSet::new();
        let mut targets = std::collections::HashSet::new();
        for _ in 0..count {
            let demand = read_rebaseline_demand(&mut reader, version)?;
            if !ids.insert(demand.id) || !targets.insert(demand.target.clone()) {
                return Err(duplicate("rebaseline demand"));
            }
            demands.push(demand);
        }
        let count = reader.u32()?;
        for _ in 0..count {
            let scope = decode_scope(&reader.bytes()?)?;
            let namespace = read_namespace(&mut reader)?;
            if repaired
                .iter()
                .any(|(seen, _): &(bifrost_types::CursorScope, _)| *seen == scope)
                || targets.contains(&RebaselineTarget::Scope(scope.clone()))
            {
                return Err(duplicate("repaired rebaseline child"));
            }
            repaired.push((scope, namespace));
        }
    }

    let mut staged = Vec::new();
    if version >= STAGED_REBASELINES_VERSION {
        let count = reader.u32()?;
        let mut ids = std::collections::HashSet::new();
        for _ in 0..count {
            let attempt = uuid::Uuid::from_bytes(reader.array()?);
            let scope = decode_scope(&reader.bytes()?)?;
            let id = uuid::Uuid::from_bytes(reader.array()?);
            if !ids.insert(id) {
                return Err(duplicate("staged rebaseline demand"));
            }
            let prior = match reader.u8()? {
                0 => StagedRebaselinePrior::Nothing,
                1 => {
                    let demand = read_rebaseline_demand(&mut reader, version)?;
                    if demand.target != RebaselineTarget::Scope(scope.clone()) {
                        return Err(Error::Other(
                            "ledger envelope: staged prior belongs to another scope".into(),
                        ));
                    }
                    StagedRebaselinePrior::Demand(demand)
                }
                2 => StagedRebaselinePrior::Repaired(read_namespace(&mut reader)?),
                _ => return Err(Error::Other("ledger envelope: unknown staged prior".into())),
            };
            staged.push(StagedRebaseline {
                attempt,
                scope,
                staged: id,
                prior,
            });
        }
    }

    let mut topology_listed = Vec::new();
    if version >= TOPOLOGY_LISTED_VERSION {
        let count = reader.u32()?;
        let mut seen = std::collections::HashSet::new();
        for _ in 0..count {
            let scope = decode_scope(&reader.bytes()?)?;
            if !seen.insert(scope.clone()) {
                return Err(duplicate("topology listing"));
            }
            topology_listed.push(scope);
        }
    }

    let mut live_exposure = Vec::new();
    if version >= LIVE_EXPOSURE_VERSION {
        let count = reader.u32()?;
        let mut seen = std::collections::HashSet::new();
        for _ in 0..count {
            let scope = decode_scope(&reader.bytes()?)?;
            if !seen.insert(scope.clone()) {
                return Err(duplicate("live exposure scope"));
            }
            live_exposure.push(scope);
        }
    }

    let mut restart_intents = Vec::new();
    if version >= RESTART_INTENT_VERSION {
        let count = reader.u32()?;
        let mut seen = std::collections::HashSet::new();
        for _ in 0..count {
            let scope = decode_scope(&reader.bytes()?)?;
            if !seen.insert(scope.clone()) {
                return Err(duplicate("restart intent"));
            }
            restart_intents.push(scope);
        }
    }

    if version >= 15 && !reader.is_finished() {
        let count = reader.u32()?;
        // The reason extension first appeared in v15. Its encoder omits an
        // empty table, so rejecting this cannot strand historical ledgers.
        if count == 0 {
            return Err(Error::Other("ledger envelope: empty reason table".into()));
        }
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..count {
            let record = reader.u8()?;
            let key = ObligationKey(reader.bytes()?);
            let index = match record {
                0 if version < OBSERVATIONS_VERSION => 0,
                2 if version >= OBSERVATIONS_VERSION => reader.u32()? as usize,
                0 | 1 => 0,
                other => return Err(unknown_tag("reason record", other)),
            };
            if !seen.insert((record, key.clone(), index)) {
                return Err(duplicate("unsupported reason"));
            }
            let reason = decode_unsupported_reason(reader.u8()?, version)?;
            let digest = match record {
                0 if version < OBSERVATIONS_VERSION => entries
                    .get_mut(&key)
                    .and_then(|entry| entry.observations.get_mut(0))
                    .map(|observation| &mut observation.last_error),
                2 => entries
                    .get_mut(&key)
                    .and_then(|entry| entry.observations.get_mut(index))
                    .map(|observation| &mut observation.last_error),
                1 => barriers.get_mut(&key).map(|barrier| &mut barrier.evidence),
                other => return Err(unknown_tag("reason record", other)),
            }
            .ok_or_else(|| Error::Other("ledger envelope: reason without record".into()))?;
            if !matches!(digest.kind, bifrost_types::AccountErrorKind::Unsupported(_)) {
                return Err(Error::Other(
                    "ledger envelope: reason on supported error".into(),
                ));
            }
            digest.unsupported_reason = reason;
        }
    }
    if !reader.is_finished() {
        return Err(Error::Other("ledger envelope: trailing bytes".into()));
    }

    // Historical writers persisted the count twice. Check their agreement
    // before dropping the old view; migration must not hide corrupt budgets.
    for (key, attempts) in legacy_attempts {
        let entry = &entries[&key];
        if entry.is_open() {
            let lineage = entry.parent.as_ref().unwrap_or(&entry.key);
            if lineages
                .get(lineage)
                .is_none_or(|budget| budget.attempts != attempts)
            {
                return Err(Error::Other(
                    "ledger envelope: legacy policy disagrees with lineage budget".into(),
                ));
            }
        }
    }

    let mut ledger = migrate_ledger(
        version,
        DebtLedger::from_parts(
            entries,
            barriers,
            proved,
            compacted,
            lineages,
            backfill_purges_owed,
            change_purges_owed,
        ),
    );
    for (scope, lane, op) in retirements {
        ledger.owe_retirement(scope, lane, op);
    }
    for demand in demands {
        ledger.put_rebaseline_demand(demand);
    }
    ledger.restore_rebaseline_repaired(repaired);
    ledger.staged_rebaselines = staged;
    ledger.topology_listed = topology_listed;
    ledger.live_exposure = live_exposure;
    ledger.restart_intents = restart_intents;
    ledger
        .validate_lineages()
        .map_err(|reason| Error::Other(format!("ledger envelope: {reason}")))?;
    if u64::from_le_bytes(ledger.latest_generation().to_le_bytes()) > GENERATION_CEILING {
        return Err(Error::Other(
            "ledger envelope: walk generation past the issuable range".into(),
        ));
    }
    Ok(ledger)
}

/// Bring a ledger decoded from an accepted historical layout up to the current
/// one.
///
/// Historical policy counters are checked and removed while decoding, before
/// current lineage validation. This final boundary is otherwise a no-op.
/// Like `migrate_change_cursor`, the codec alone may hold ledger state in
/// an older shape, so a fixup written anywhere else spreads knowledge of a dead
/// layout into consumers that have no code to interpret it.
fn migrate_ledger(from_version: u32, ledger: DebtLedger) -> DebtLedger {
    let _ = from_version;
    ledger
}

fn duplicate(what: &str) -> Error {
    Error::Other(format!("ledger envelope: duplicate {what} key"))
}

// ---------- entries and barriers ----------

/// The first version whose entries carry an observation list.
const OBSERVATIONS_VERSION: u32 = 22;
/// The first version whose observations and entries carry sighting
/// identities.
const SIGHTINGS_VERSION: u32 = 34;

// v22: key, observation count, each observation (domain, generation, repair
// target, error), the entry's generation high-water, proof, policy, parent,
// first sighting.
fn encode_entry(out: &mut Vec<u8>, entry: &LedgerEntry) {
    write_bytes(out, &entry.key.0);
    write_count(out, entry.observations().len(), "observations");
    for observation in entry.observations() {
        encode_domain(out, &observation.domain);
        out.extend_from_slice(&observation.generation.to_le_bytes());
        encode_repair_target(out, observation.target.as_ref());
        encode_error(out, &observation.last_error);
        encode_sightings(out, &observation.sightings);
    }
    out.extend_from_slice(&entry.generation.to_le_bytes());
    encode_proof(out, &entry.proof);
    encode_policy(out, &entry.policy);
    encode_parent(out, entry.parent.as_ref());
    out.extend_from_slice(&entry.first_seen_unix_seconds.to_le_bytes());
    encode_sightings(out, &entry.repaired);
}

/// v34: a count, then each sighting identity as its 16-byte report origin and
/// its u32 ordinal.
fn encode_sightings(out: &mut Vec<u8>, sightings: &[super::ledger::SightingId]) {
    write_count(out, sightings.len(), "sightings");
    for sighting in sightings {
        out.extend_from_slice(&sighting.origin.0.to_le_bytes());
        out.extend_from_slice(&sighting.ordinal.to_le_bytes());
    }
}

/// Absent before v34: a row of that era decodes with no identities, so each
/// of its sightings reads as fresh evidence to a later copy (the behaviour it
/// was written under). A list above the cap, or holding one identity twice,
/// was not written by this engine.
fn decode_sightings(
    reader: &mut Reader<'_>,
    version: u32,
) -> Result<Vec<super::ledger::SightingId>, Error> {
    if version < SIGHTINGS_VERSION {
        return Ok(Vec::new());
    }
    let count = reader.u32()? as usize;
    if count > super::ledger::SIGHTING_HISTORY_CAP {
        return Err(Error::Other(
            "ledger envelope: a sighting list above its cap".into(),
        ));
    }
    let mut sightings = Vec::with_capacity(count);
    for _ in 0..count {
        let origin = u128::from_le_bytes(
            reader
                .take(16)?
                .try_into()
                .map_err(|_| Error::Other("ledger envelope: short sighting origin".into()))?,
        );
        let sighting = super::ledger::SightingId {
            origin: super::ledger::ReportOrigin(origin),
            ordinal: reader.u32()?,
        };
        if sightings.contains(&sighting) {
            return Err(Error::Other(
                "ledger envelope: a sighting listed twice".into(),
            ));
        }
        sightings.push(sighting);
    }
    Ok(sightings)
}

/// The pre-v22 entry layout, written from the entry's first observation.
/// Reached only from the historical-row test encoders.
fn encode_single_domain_entry(out: &mut Vec<u8>, entry: &LedgerEntry) {
    let observation = &entry.observations()[0];
    write_bytes(out, &entry.key.0);
    encode_domain(out, &observation.domain);
    out.extend_from_slice(&observation.generation.to_le_bytes());
    encode_proof(out, &entry.proof);
    encode_policy(out, &entry.policy);
    encode_repair_target(out, observation.target.as_ref());
    encode_parent(out, entry.parent.as_ref());
    out.extend_from_slice(&entry.first_seen_unix_seconds.to_le_bytes());
    encode_error(out, &observation.last_error);
}

fn encode_parent(out: &mut Vec<u8>, parent: Option<&ObligationKey>) {
    match parent {
        None => out.push(0),
        Some(parent) => {
            out.push(1);
            write_bytes(out, &parent.0);
        }
    }
}

fn decode_parent(reader: &mut Reader<'_>) -> Result<Option<ObligationKey>, Error> {
    match reader.u8()? {
        0 => Ok(None),
        1 => Ok(Some(ObligationKey(reader.bytes()?))),
        other => Err(Error::Other(format!(
            "ledger envelope: unknown parent tag {other}"
        ))),
    }
}

fn decode_entry(
    reader: &mut Reader<'_>,
    version: u32,
) -> Result<(LedgerEntry, Option<u32>), Error> {
    // Never encoded: a decoded observation is a new incarnation to any repair
    // result, which binds within one loaded ledger only.
    let fresh = super::EntryRevision::fresh;
    let key = ObligationKey(reader.bytes()?);
    if version < OBSERVATIONS_VERSION {
        // One domain per entry: it decodes as the entry's only observation,
        // and its stamp is the high-water. Sightings an older binary rebound
        // over are not in the row and cannot be recovered.
        let domain = decode_domain(reader)?;
        let generation = crate::cursor::WalkGeneration::restore(reader.u64()?);
        let proof = decode_proof(reader)?;
        let (policy, legacy_attempts) = decode_policy(reader)?;
        let target = decode_repair_target(reader)?;
        let parent = decode_parent(reader)?;
        let first_seen_unix_seconds = reader.i64()?;
        let last_error = decode_error(reader)?;
        return Ok((
            LedgerEntry {
                key,
                generation,
                proof,
                policy,
                parent,
                first_seen_unix_seconds,
                observations: vec![Observation {
                    domain,
                    generation,
                    target,
                    last_error,
                    revision: fresh(),
                    sightings: Vec::new(),
                }],
                repaired: Vec::new(),
            },
            legacy_attempts,
        ));
    }
    let count = reader.u32()? as usize;
    if count == 0 {
        return Err(Error::Other(
            "ledger envelope: an entry with no observation".into(),
        ));
    }
    let mut observations = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        observations.push(Observation {
            domain: decode_domain(reader)?,
            generation: crate::cursor::WalkGeneration::restore(reader.u64()?),
            target: decode_repair_target(reader)?,
            last_error: decode_error(reader)?,
            revision: fresh(),
            sightings: decode_sightings(reader, version)?,
        });
    }
    // One identity names one sighting, so two observations holding it were
    // not written by this engine either.
    if observations.iter().enumerate().any(|(index, observation)| {
        observation.sightings.iter().any(|id| {
            observations[..index]
                .iter()
                .any(|earlier| earlier.sightings.contains(id))
        })
    }) {
        return Err(Error::Other(
            "ledger envelope: two observations hold one sighting".into(),
        ));
    }
    // Admission coalesces the same evidence, so a row holding it twice was
    // not written by this engine. Accepting it would plan two repairs for one
    // sighting and leave a binding to the second copy valid after a
    // re-sighting refreshed the first.
    if observations.iter().enumerate().any(|(index, observation)| {
        observations[..index]
            .iter()
            .any(|earlier| earlier.same_evidence(observation))
    }) {
        return Err(Error::Other(
            "ledger envelope: an entry holds the same sighting twice".into(),
        ));
    }
    let generation = crate::cursor::WalkGeneration::restore(reader.u64()?);
    if observations
        .iter()
        .any(|observation| observation.generation > generation)
    {
        return Err(Error::Other(
            "ledger envelope: an observation above its entry's high-water".into(),
        ));
    }
    let proof = decode_proof(reader)?;
    let (policy, legacy_attempts) = decode_policy(reader)?;
    let parent = decode_parent(reader)?;
    let first_seen_unix_seconds = reader.i64()?;
    let repaired = decode_sightings(reader, version)?;
    Ok((
        LedgerEntry {
            key,
            generation,
            proof,
            policy,
            parent,
            first_seen_unix_seconds,
            observations,
            repaired,
        },
        legacy_attempts,
    ))
}

fn encode_barrier(out: &mut Vec<u8>, barrier: &BarrierIncident) {
    write_bytes(out, &barrier.key.0);
    encode_domain(out, &barrier.domain);
    out.extend_from_slice(&barrier.generation.to_le_bytes());
    write_string(out, &barrier.failure_label);
    encode_error(out, &barrier.evidence);
    encode_barrier_policy(out, &barrier.policy);
    match &barrier.resume_from {
        None => out.push(0),
        Some(checkpoint) => {
            out.push(1);
            // Nested whole, through the checkpoint codec that owns the layout.
            // A second decoder for these bytes would be a second thing to keep
            // in step with the cursor envelope's migration chain.
            write_bytes(out, &encode_envelope(checkpoint));
        }
    }
}

fn decode_barrier(reader: &mut Reader<'_>) -> Result<BarrierIncident, Error> {
    let key = ObligationKey(reader.bytes()?);
    let domain = decode_domain(reader)?;
    let generation = crate::cursor::WalkGeneration::restore(reader.u64()?);
    let failure_label = reader.string()?;
    let evidence = decode_error(reader)?;
    let (entry_policy, _) = decode_policy(reader)?;
    // The legacy automatic barrier counter was inert, regardless of its value.
    let policy = match entry_policy {
        EntryPolicy::Automatic => BarrierPolicy::Undecided,
        EntryPolicy::OperatorBlocked => BarrierPolicy::OperatorBlocked,
        EntryPolicy::Waived {
            by,
            at_unix_seconds,
        } => BarrierPolicy::Waived {
            by,
            at_unix_seconds,
        },
    };
    let resume_from = match reader.u8()? {
        0 => None,
        1 => Some(decode_envelope(&reader.bytes()?)?),
        other => {
            return Err(Error::Other(format!(
                "ledger envelope: unknown resume_from tag {other}"
            )));
        }
    };
    Ok(BarrierIncident {
        key,
        domain,
        generation,
        failure_label,
        evidence,
        policy,
        resume_from,
    })
}

// ---------- proof / policy ----------

fn encode_proof(out: &mut Vec<u8>, proof: &ProofStatus) {
    match proof {
        ProofStatus::Unresolved => out.push(0),
        ProofStatus::Discharged { evidence } => {
            out.push(1);
            match evidence {
                DischargeEvidence::CoveringWalk { domain } => {
                    out.push(0);
                    encode_domain(out, domain);
                }
                DischargeEvidence::RepairedAndPublished { attempt } => {
                    out.push(1);
                    out.extend_from_slice(&attempt.0.to_le_bytes());
                }
                DischargeEvidence::ProvedIrrelevant { detail } => {
                    out.push(2);
                    write_string(out, detail);
                }
                DischargeEvidence::ReplacedByChildren { children } => {
                    out.push(3);
                    write_count(out, children.len(), "discharge children");
                    for child in children {
                        write_bytes(out, &child.0);
                    }
                }
            }
        }
    }
}

fn decode_proof(reader: &mut Reader<'_>) -> Result<ProofStatus, Error> {
    match reader.u8()? {
        0 => Ok(ProofStatus::Unresolved),
        1 => {
            let evidence = match reader.u8()? {
                0 => DischargeEvidence::CoveringWalk {
                    domain: decode_domain(reader)?,
                },
                1 => DischargeEvidence::RepairedAndPublished {
                    attempt: bifrost_types::RepairAttemptId(reader.u64()?),
                },
                2 => DischargeEvidence::ProvedIrrelevant {
                    detail: reader.string()?,
                },
                3 => {
                    let count = reader.u32()? as usize;
                    let mut children = Vec::with_capacity(count.min(1024));
                    for _ in 0..count {
                        children.push(ObligationKey(reader.bytes()?));
                    }
                    DischargeEvidence::ReplacedByChildren { children }
                }
                other => {
                    return Err(Error::Other(format!(
                        "ledger envelope: unknown discharge evidence tag {other}"
                    )));
                }
            };
            Ok(ProofStatus::Discharged { evidence })
        }
        other => Err(Error::Other(format!(
            "ledger envelope: unknown proof status tag {other}"
        ))),
    }
}

fn encode_policy(out: &mut Vec<u8>, policy: &EntryPolicy) {
    match policy {
        EntryPolicy::Automatic => out.push(0),
        EntryPolicy::OperatorBlocked => out.push(1),
        EntryPolicy::Waived {
            by,
            at_unix_seconds,
        } => {
            out.push(2);
            encode_waiver(out, by, *at_unix_seconds);
        }
    }
}

fn encode_barrier_policy(out: &mut Vec<u8>, policy: &BarrierPolicy) {
    match policy {
        BarrierPolicy::Undecided => out.push(0),
        BarrierPolicy::OperatorBlocked => out.push(1),
        BarrierPolicy::Waived {
            by,
            at_unix_seconds,
        } => {
            out.push(2);
            encode_waiver(out, by, *at_unix_seconds);
        }
    }
}

fn encode_waiver(out: &mut Vec<u8>, by: &OperatorId, at: UnixSeconds) {
    write_string(out, &by.0);
    out.extend_from_slice(&at.0.to_le_bytes());
}

// Returns the historical mirror only at the migration boundary. It never
// enters current ledger state. Barrier callers intentionally discard it.
fn decode_policy(reader: &mut Reader<'_>) -> Result<(EntryPolicy, Option<u32>), Error> {
    match reader.u8()? {
        0 => {
            let attempts = if reader.version() < 12 {
                Some(reader.u32()?)
            } else {
                None
            };
            Ok((EntryPolicy::Automatic, attempts))
        }
        1 => Ok((EntryPolicy::OperatorBlocked, None)),
        2 => Ok((
            EntryPolicy::Waived {
                by: OperatorId(reader.string()?),
                at_unix_seconds: UnixSeconds(reader.i64()?),
            },
            None,
        )),
        other => Err(Error::Other(format!(
            "ledger envelope: unknown policy status tag {other}"
        ))),
    }
}

// ---------- account error digest ----------

fn encode_error(out: &mut Vec<u8>, error: &ErrorDigest) {
    encode_error_kind(out, error.kind());
    match error.scope() {
        None => out.push(0),
        Some(scope) => {
            out.push(1);
            encode_error_scope(out, scope);
        }
    }
    match error.operation() {
        None => out.push(0),
        Some(operation) => {
            out.push(1);
            out.push(encode_operation(operation));
        }
    }
    match error.provider() {
        None => out.push(0),
        Some(provider) => {
            out.push(1);
            out.push(encode_provider(provider));
        }
    }
    match error.protocol() {
        None => out.push(0),
        Some(protocol) => {
            out.push(1);
            out.push(encode_protocol(protocol));
        }
    }

    encode_diagnostics(out, &error.diagnostics);
}

fn decode_error(reader: &mut Reader<'_>) -> Result<ErrorDigest, Error> {
    let kind = decode_error_kind(reader)?;
    let scope = match reader.u8()? {
        0 => None,
        1 => Some(decode_error_scope(reader)?),
        other => {
            return Err(Error::Other(format!(
                "ledger envelope: unknown error scope tag {other}"
            )));
        }
    };
    let operation = match reader.u8()? {
        0 => None,
        1 => Some(decode_operation(reader.u8()?, reader.version())?),
        other => {
            return Err(Error::Other(format!(
                "ledger envelope: unknown operation tag {other}"
            )));
        }
    };
    let provider = match reader.u8()? {
        0 => None,
        1 => Some(decode_provider(reader.u8()?, reader.version())?),
        other => {
            return Err(Error::Other(format!(
                "ledger envelope: unknown provider tag {other}"
            )));
        }
    };
    let protocol = match reader.u8()? {
        0 => None,
        1 => Some(decode_protocol(reader.u8()?, reader.version())?),
        other => {
            return Err(Error::Other(format!(
                "ledger envelope: unknown protocol tag {other}"
            )));
        }
    };
    let diagnostics = decode_diagnostics(reader)?;
    Ok(ErrorDigest {
        unsupported_reason: None,
        kind,
        scope,
        operation,
        provider,
        protocol,
        diagnostics,
    })
}

fn encode_unsupported_reason(reason: bifrost_types::UnsupportedReason) -> Option<u8> {
    Some(match reason {
        bifrost_types::UnsupportedReason::OperationUnavailable => 0,
        bifrost_types::UnsupportedReason::CapabilityUnavailable => 1,
        bifrost_types::UnsupportedReason::SubmissionUnavailable => 2,
        bifrost_types::UnsupportedReason::ScheduledSendUnavailable => 3,
        bifrost_types::UnsupportedReason::SendAsUnavailable => 4,
        bifrost_types::UnsupportedReason::ForeignScheduledSend => 5,
        bifrost_types::UnsupportedReason::ForeignSubmissionUnavailable => 6,
        bifrost_types::UnsupportedReason::ContainerKind => 7,
        bifrost_types::UnsupportedReason::FlagOperation => 9,
        bifrost_types::UnsupportedReason::CursorScope => 10,
        bifrost_types::UnsupportedReason::Projection => 11,
        bifrost_types::UnsupportedReason::RangeTransport => 12,
        bifrost_types::UnsupportedReason::RequestShape => 13,
        bifrost_types::UnsupportedReason::DataRepresentation => 14,
        bifrost_types::UnsupportedReason::MissingMailboxRole => 15,
        bifrost_types::UnsupportedReason::IdentitySelection => 16,
        bifrost_types::UnsupportedReason::ConfigurationUnavailable => 17,
        bifrost_types::UnsupportedReason::ConditionalRelocation => 18,
        bifrost_types::UnsupportedReason::IdentityListingTooLarge => 19,
        // A newer types crate may add reasons before this codec learns their
        // tags. Preserve the debt without optional detail, as old rows do;
        // users must not lose checkpoint writing to a diagnostic addition.
        _ => return None,
    })
}

/// A tag is accepted only from the version that introduced it on, so bytes
/// claiming an older version that carry a newer tag are refused as malformed
/// rather than read as something that version could never have written.
fn decode_unsupported_reason(
    tag: u8,
    version: u32,
) -> Result<Option<bifrost_types::UnsupportedReason>, Error> {
    use bifrost_types::UnsupportedReason;

    Ok(Some(match tag {
        0 => UnsupportedReason::OperationUnavailable,
        1 => UnsupportedReason::CapabilityUnavailable,
        2 => UnsupportedReason::SubmissionUnavailable,
        3 => UnsupportedReason::ScheduledSendUnavailable,
        4 => UnsupportedReason::SendAsUnavailable,
        5 => UnsupportedReason::ForeignScheduledSend,
        6 => UnsupportedReason::ForeignSubmissionUnavailable,
        7 => UnsupportedReason::ContainerKind,
        9 => UnsupportedReason::FlagOperation,
        10 => UnsupportedReason::CursorScope,
        11 => UnsupportedReason::Projection,
        12 => UnsupportedReason::RangeTransport,
        13 => UnsupportedReason::RequestShape,
        14 => UnsupportedReason::DataRepresentation,
        15 => UnsupportedReason::MissingMailboxRole,
        16 => UnsupportedReason::IdentitySelection,
        17 => UnsupportedReason::ConfigurationUnavailable,
        18 => UnsupportedReason::ConditionalRelocation,
        19 if version >= IDENTITY_LISTING_REASON_VERSION => {
            UnsupportedReason::IdentityListingTooLarge
        }
        // Label primitives now declare their shape. Read historical ledgers
        // with this retired diagnostic tag without losing their recovery debt.
        8 => return Ok(None),
        other => return Err(unknown_tag("unsupported reason", other)),
    }))
}

fn unknown_tag(what: &str, tag: u8) -> Error {
    Error::Other(format!("ledger envelope: unknown {what} tag {tag}"))
}

fn write_namespace(out: &mut Vec<u8>, namespace: &bifrost_types::NamespaceId) {
    write_bytes(out, namespace.family.0.as_bytes());
    write_bytes(out, namespace.key.as_bytes());
}

fn read_namespace(reader: &mut Reader<'_>) -> Result<bifrost_types::NamespaceId, Error> {
    let text = |bytes: Vec<u8>| {
        String::from_utf8(bytes)
            .map_err(|_| Error::Other("ledger envelope: namespace is not UTF-8".into()))
    };
    Ok(bifrost_types::NamespaceId {
        family: bifrost_types::NamespaceFamily(text(reader.bytes()?)?),
        key: text(reader.bytes()?)?,
    })
}

fn write_count(out: &mut Vec<u8>, count: usize, what: &str) {
    let count = u32::try_from(count)
        .unwrap_or_else(|_| panic!("ledger envelope: {what} exceed the u32 count limit"));
    out.extend_from_slice(&count.to_le_bytes());
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use bifrost_types::wire::ledger::decode_resource;
    use bifrost_types::{AccountErrorKind, CursorScope};

    // The codec's own split; the public store-row classification is pinned
    // by `a_store_row_refusal_is_ledger_unreadable_with_its_reason`.
    use super::{LEDGER_ENVELOPE_VERSION, decode_ledger_strict as decode_ledger, encode_ledger};
    use crate::cursor::ledger::{DebtLedger, DischargeAudit, DischargeEvidence, ErrorDigest};
    use crate::error::Error;

    /// The empty ledger is the state every account starts in, so a consumer
    /// writes it far more often than any populated one. It must survive the
    /// round trip as EMPTY rather than as "nothing decoded" - the two are the
    /// same value here and would stop being the same value the moment decode
    /// grew a silent early return.
    #[test]
    fn an_empty_ledger_round_trips() {
        let bytes = encode_ledger(&DebtLedger::new());
        let restored = decode_ledger(&bytes).expect("empty ledger decodes");
        assert!(restored.is_empty());
        assert_eq!(restored.entries().count(), 0);
        assert_eq!(restored.barriers().count(), 0);
    }

    #[test]
    fn restart_intents_round_trip_and_v31_starts_without_them() {
        // Empty v31 header and eleven zero payload counts.
        let mut v31 = [0; 64];
        v31[0] = 0xB6;
        v31[4] = 31;
        let mut ledger = decode_ledger(&v31).expect("outgoing v31 layout");
        assert!(ledger.restart_intents.is_empty());

        ledger.record_restart_intent(&CursorScope::Account);
        ledger.record_restart_intent(&CursorScope::Account);
        assert!(!ledger.is_empty());
        let bytes = encode_ledger(&ledger);
        let mut restored = decode_ledger(&bytes).expect("v32 intent");
        assert_eq!(restored.restart_intents, [CursorScope::Account]);
        assert!(restored.purges_owed(crate::PurgeLane::Change).is_empty());
        restored.forget_cleared_rows();
        assert!(restored.is_empty());

        ledger.restart_intents.push(CursorScope::Account);
        assert!(decode_ledger(&encode_ledger(&ledger)).is_err());
    }

    #[test]
    fn live_exposure_round_trips_and_v29_starts_unarmed() {
        let mut ledger = DebtLedger::new();
        let mut v29 = encode_ledger(&ledger);
        v29[4..8].copy_from_slice(&29u32.to_le_bytes());
        v29.truncate(v29.len() - 8);
        assert!(decode_ledger(&v29).unwrap().live_exposure.is_empty());

        ledger.live_exposure.push(CursorScope::Account);
        assert!(!ledger.is_empty());
        let restored = decode_ledger(&encode_ledger(&ledger)).unwrap();
        assert_eq!(restored.live_exposure, ledger.live_exposure);

        ledger.live_exposure.push(CursorScope::Account);
        assert!(decode_ledger(&encode_ledger(&ledger)).is_err());
    }

    #[test]
    fn rebaseline_demands_round_trip_and_old_ledgers_owe_none() {
        use super::{RebaselineDemand, RebaselineReason, RebaselineTarget};

        let mut ledger = DebtLedger::new();
        let mut v24 = encode_ledger(&ledger);
        v24[4..8].copy_from_slice(&24u32.to_le_bytes());
        // Demand, repaired children, staged undo, listing, exposure and restart counts.
        v24.truncate(v24.len() - 24);
        assert!(decode_ledger(&v24).unwrap().rebaseline_demands().is_empty());

        ledger.rebaseline_after_account_clear(RebaselineReason::SchemaReset);
        ledger.put_rebaseline_demand(RebaselineDemand::new(
            RebaselineTarget::Scope(CursorScope::Account),
            RebaselineReason::MissingCheckpoint,
        ));
        let namespace = |key: &str| bifrost_types::NamespaceId {
            family: bifrost_types::NamespaceFamily("primary".into()),
            key: key.into(),
        };
        let folder = |id: &str| CursorScope::Folder(bifrost_types::FolderId(id.into()));
        ledger.activate_topology_evidence(&bifrost_types::TopologyEvidence {
            namespaces: vec![bifrost_types::RebaselineNamespace {
                namespace: namespace("me"),
                discovered: vec![folder("inbox"), folder("sent")],
                disposition: bifrost_types::NamespaceDisposition::Complete,
            }],
            authoritative_families: Vec::new(),
            families_complete: false,
        });
        let sent = ledger
            .rebaseline_demands()
            .iter()
            .find(|demand| demand.target == RebaselineTarget::Scope(folder("sent")))
            .expect("sent child")
            .id;
        assert!(ledger.settle_scope_rebaseline(sent));
        let bytes = encode_ledger(&ledger);
        let restored = decode_ledger(&bytes).expect("decode demands");
        assert_eq!(restored.rebaseline_demands(), ledger.rebaseline_demands());
        assert_eq!(
            restored.rebaseline_repaired(),
            &[(folder("sent"), namespace("me"))]
        );
        assert!(!restored.is_empty());
        assert_eq!(encode_ledger(&restored), bytes);
    }

    #[test]
    fn ckpt_retirement_ops_round_trip_and_survive_bare_purge_cleanup() {
        use crate::{AttachmentFence, PurgeLane, RetirementOp};
        let scope = CursorScope::Account;
        let older = RetirementOp::new(AttachmentFence::new(4), 12);
        let newer = RetirementOp::new(AttachmentFence::new(5), 1);
        let mut ledger =
            refusal_ledger(Some(bifrost_types::UnsupportedReason::ForeignScheduledSend));
        ledger.owe_deletion_purge(&scope);
        ledger.owe_retirement(scope.clone(), PurgeLane::Backfill, older);
        ledger.owe_retirement(scope.clone(), PurgeLane::Change, newer);
        ledger.owe_retirement(scope.clone(), PurgeLane::Change, older);
        let encoded = encode_ledger(&ledger);
        let mut restored = decode_ledger(&encoded).expect("retirement ops decode");
        assert_eq!(encode_ledger(&restored), encoded);
        restored.settle_retirement(&scope, PurgeLane::Change, older);
        restored.settle_purge(&scope, PurgeLane::Change);
        restored.forget_cleared_rows();
        assert_eq!(
            restored.retirements_owed(PurgeLane::Backfill),
            &[(scope.clone(), older)]
        );
        assert_eq!(
            restored.retirements_owed(PurgeLane::Change),
            &[(scope, newer)]
        );
    }

    #[test]
    fn ckpt_v23_ledger_reads_without_retirement_ops() {
        let bytes = [
            0xB6, 0, 0, 0, 23, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0,
        ];
        let ledger = decode_ledger(&bytes).expect("a version-23 ledger decodes");
        assert!(ledger.is_empty());
    }

    /// An owed deletion purge outlives the attachment, so it must outlive the
    /// codec; a version-19 row, written before the table existed, owes none.
    #[test]
    fn owed_purges_round_trip_per_lane_and_older_rows_owe_what_they_wrote() {
        use crate::cursor::PurgeLane;
        let both = CursorScope::Type(bifrost_types::ObjectType::Email);
        let change_only = CursorScope::Type(bifrost_types::ObjectType::Contact);
        let mut ledger = DebtLedger::new();
        ledger.owe_deletion_purge(&both);
        ledger.owe_deletion_purge(&both);
        ledger.owe_deletion_purge(&change_only);
        ledger.settle_purge(&change_only, PurgeLane::Backfill);
        let restored = decode_ledger(&encode_ledger(&ledger)).expect("decodes");
        assert_eq!(
            restored.purges_owed(PurgeLane::Backfill),
            std::slice::from_ref(&both)
        );
        assert_eq!(
            restored.purges_owed(PurgeLane::Change),
            &[both.clone(), change_only.clone()]
        );
        assert!(!restored.is_empty());

        // A version-20 mark owed the backfill rows of a deletion that owed
        // the change cursor too, so it reads as owing both.
        let mut backfill_only = DebtLedger::new();
        backfill_only.owe_purge(&both, PurgeLane::Backfill);
        let restored =
            decode_ledger(&super::encode_ledger_v20(&backfill_only)).expect("a v20 row decodes");
        assert!(restored.purge_owed(&both, PurgeLane::Backfill));
        assert!(restored.purge_owed(&both, PurgeLane::Change));

        let mut v19 = super::encode_ledger_before_purges(&DebtLedger::new());
        v19[4..8].copy_from_slice(&19u32.to_le_bytes());
        let restored = decode_ledger(&v19).expect("a version-19 row decodes");
        assert!(restored.purges_owed(PurgeLane::Backfill).is_empty());
        assert!(restored.purges_owed(PurgeLane::Change).is_empty());
        assert!(restored.is_empty());
    }

    #[test]
    fn an_explicit_empty_reason_table_is_malformed() {
        for ledger in [DebtLedger::new(), refusal_ledger(None)] {
            let mut bytes = encode_ledger(&ledger);
            decode_ledger(&bytes).expect("omitted reason table is canonical");
            bytes.extend_from_slice(&0u32.to_le_bytes());
            assert!(matches!(decode_ledger(&bytes), Err(Error::Other(_))));
        }
    }

    fn refusal_ledger(reason: Option<bifrost_types::UnsupportedReason>) -> DebtLedger {
        let mut builder = bifrost_types::AccountError::unsupported(
            bifrost_types::AccountOperation::Send,
            bifrost_types::Protocol::Jmap,
        )
        .into_builder();
        if let Some(reason) = reason {
            builder = builder.unsupported_reason(reason);
        }
        let error = builder.try_build().expect("valid refusal");
        let domain = bifrost_types::CoverageDomain::full(CursorScope::Account);
        let generation = crate::cursor::WalkGeneration::for_test(1);
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &bifrost_types::InventoryCoverageReport::degraded(
                domain.clone(),
                vec![bifrost_types::InventoryObligation::Region {
                    key: bifrost_types::ObligationKey(b"entry".to_vec()),
                    failure_label: "refused".into(),
                    error: error.clone(),
                    recovery: bifrost_types::RegionRecovery::DurableReplay {
                        token: b"token".to_vec(),
                    },
                }],
            ),
            generation,
            100,
        );
        ledger.record_barrier(super::BarrierIncident {
            key: bifrost_types::ObligationKey(b"barrier".to_vec()),
            domain,
            generation,
            failure_label: "refused".into(),
            evidence: error.into(),
            policy: super::BarrierPolicy::Undecided,
            resume_from: None,
        });
        ledger
    }

    #[test]
    fn every_unsupported_reason_tag_round_trips() {
        // Pin existing tags independently of the fallback for future reasons.
        for tag in (0..8).chain(9..=19) {
            let reason = super::decode_unsupported_reason(tag, super::LEDGER_ENVELOPE_VERSION)
                .expect("valid tag")
                .expect("mapped reason");
            assert_eq!(super::encode_unsupported_reason(reason), Some(tag));
        }
        assert!(super::decode_unsupported_reason(20, super::LEDGER_ENVELOPE_VERSION).is_err());
    }

    /// Tag 19 first appears in version 23: a row claiming version 22 that
    /// carries it was written by nothing that version could be, so it is
    /// refused rather than read.
    #[test]
    fn a_reason_tag_is_refused_below_its_introduction_version() {
        assert!(
            super::decode_unsupported_reason(19, super::IDENTITY_LISTING_REASON_VERSION - 1)
                .is_err()
        );
        assert_eq!(
            super::decode_unsupported_reason(19, super::IDENTITY_LISTING_REASON_VERSION)
                .expect("valid tag"),
            Some(bifrost_types::UnsupportedReason::IdentityListingTooLarge)
        );
    }

    /// A version-21 row holds one domain per entry. It decodes as one
    /// observation at the stored stamp, which is also the high-water, with
    /// its record-0 refusal reason on that observation, and re-encodes as the
    /// current layout.
    #[test]
    fn a_v21_entry_migrates_to_one_observation() {
        let reason = bifrost_types::UnsupportedReason::ForeignScheduledSend;
        let ledger = refusal_ledger(Some(reason));
        let restored =
            decode_ledger(&super::encode_ledger_v21(&ledger)).expect("a v21 row decodes");
        let entry = restored.entries().next().expect("entry");
        let original = ledger.entries().next().expect("entry");
        assert_eq!(entry.observations().len(), 1);
        let observation = &entry.observations()[0];
        assert_eq!(observation.domain, original.observations()[0].domain);
        assert_eq!(observation.generation, entry.generation);
        assert_eq!(observation.last_error.unsupported_reason, Some(reason));
        assert_eq!(encode_ledger(&restored), encode_ledger(&ledger));
    }

    /// A v22 row whose entry carries no observation, or one above its
    /// high-water, is corrupt rather than migrated.
    #[test]
    fn a_v22_entry_must_hold_a_sighting_within_its_high_water() {
        let ledger = refusal_ledger(None);
        let bytes = encode_ledger(&ledger);
        let entry = ledger.entries().next().expect("entry");
        let count_at = super::HEADER_LEN + 4 + entry.key.0.len();
        let mut empty = bytes.clone();
        empty[count_at..count_at + 4].copy_from_slice(&0u32.to_le_bytes());
        assert!(matches!(decode_ledger(&empty), Err(Error::Other(_))));

        let mut raised = entry.clone();
        raised.generation = crate::cursor::WalkGeneration::for_test(0);
        let mut low = Vec::new();
        super::encode_entry(&mut low, &raised);
        let mut good = Vec::new();
        super::encode_entry(&mut good, entry);
        let at = super::HEADER_LEN;
        let mut lowered = bytes.clone();
        lowered.splice(at..at + good.len(), low);
        assert!(matches!(decode_ledger(&lowered), Err(Error::Other(_))));

        let mut doubled = entry.clone();
        doubled.observations.push(entry.observations()[0].clone());
        let mut twice = Vec::new();
        super::encode_entry(&mut twice, &doubled);
        let mut duplicated = bytes;
        duplicated.splice(at..at + good.len(), twice);
        assert!(
            matches!(decode_ledger(&duplicated), Err(Error::Other(message)) if message.contains("twice")),
            "admission coalesces the same sighting, so a row holding it twice is corrupt"
        );
    }

    #[test]
    fn retired_label_reason_preserves_ledger_records() {
        let ledger = refusal_ledger(Some(bifrost_types::UnsupportedReason::OperationUnavailable));
        let historical = super::encode_ledger_with_reasons(&ledger, |_| Some(8));
        let restored = decode_ledger(&historical).expect("historical tag remains readable");
        assert_eq!(
            encode_ledger(&restored),
            encode_ledger(&refusal_ledger(None))
        );
    }

    #[test]
    fn unmapped_reason_encoding_preserves_entries_and_barriers_without_detail() {
        let ledger = refusal_ledger(Some(bifrost_types::UnsupportedReason::ForeignScheduledSend));
        // No future enum variant can be constructed by this crate. Inject the
        // encoder's unmapped result through the real envelope writer instead.
        let encoded = super::encode_ledger_with_reasons(&ledger, |_| None);
        assert_eq!(encoded, encode_ledger(&refusal_ledger(None)));
        let restored = decode_ledger(&encoded).expect("unmapped reasons remain readable");
        assert_eq!(restored.entries().count(), 1);
        assert_eq!(restored.barriers().count(), 1);
        assert_eq!(
            restored.entries().next().expect("entry").observations()[0]
                .last_error
                .unsupported_reason,
            None
        );
        assert_eq!(
            restored
                .barriers()
                .next()
                .expect("barrier")
                .evidence
                .unsupported_reason,
            None
        );
    }

    #[test]
    fn refusal_reasons_round_trip_for_entries_and_barriers_and_old_rows_still_decode() {
        let reason = bifrost_types::UnsupportedReason::ForeignScheduledSend;
        let current = refusal_ledger(Some(reason));
        let encoded = encode_ledger(&current);
        let restored = decode_ledger(&encoded).expect("v15 reasons");
        assert_eq!(
            restored.entries().next().expect("entry").observations()[0]
                .last_error
                .unsupported_reason,
            Some(reason)
        );
        assert_eq!(
            restored
                .barriers()
                .next()
                .expect("barrier")
                .evidence
                .unsupported_reason,
            Some(reason)
        );
        assert_eq!(encode_ledger(&restored), encoded);
        let mut legacy = super::encode_ledger_before_purges(&refusal_ledger(None));
        legacy[4..8].copy_from_slice(&14u32.to_le_bytes());
        let restored = decode_ledger(&legacy).expect("stored v14 ledger");
        assert_eq!(
            restored.entries().next().expect("entry").observations()[0]
                .last_error
                .unsupported_reason,
            None
        );
        assert_eq!(
            restored
                .barriers()
                .next()
                .expect("barrier")
                .evidence
                .unsupported_reason,
            None
        );
        let mut invalid = encoded;
        *invalid.last_mut().expect("reason tag") = u8::MAX;
        assert!(decode_ledger(&invalid).is_err());
    }

    #[test]
    fn a_version_above_the_window_is_schema_incompatible() {
        let mut bytes = encode_ledger(&DebtLedger::new());
        bytes[4..8].copy_from_slice(&(LEDGER_ENVELOPE_VERSION + 1).to_le_bytes());
        assert!(matches!(
            decode_ledger(&bytes),
            Err(Error::SchemaIncompatible)
        ));
    }

    #[test]
    fn a_version_below_the_window_is_schema_incompatible() {
        let mut bytes = encode_ledger(&DebtLedger::new());
        bytes[4..8].copy_from_slice(&0u32.to_le_bytes());
        assert!(matches!(
            decode_ledger(&bytes),
            Err(Error::SchemaIncompatible)
        ));
    }

    /// Inside the codec, malformed framing is `Error::Other`, not
    /// `SchemaIncompatible`, so the public wrapper can tell a downgrade from
    /// corruption. (Both discard a store row at attach.)
    #[test]
    fn corrupt_framing_is_not_a_schema_signal() {
        let mut bytes = encode_ledger(&DebtLedger::new());
        bytes[0] = 0x00;
        assert!(matches!(decode_ledger(&bytes), Err(Error::Other(_))));

        let mut reserved = encode_ledger(&DebtLedger::new());
        reserved[2] = 1;
        assert!(matches!(decode_ledger(&reserved), Err(Error::Other(_))));

        assert!(matches!(decode_ledger(&[]), Err(Error::Other(_))));
    }

    /// A store row's every refusal is `LedgerUnreadable`, the one class
    /// attach discards on, with the reason that tells a downgrade apart.
    #[test]
    fn a_store_row_refusal_is_ledger_unreadable_with_its_reason() {
        use crate::error::LedgerFault;
        let encoded = encode_ledger(&DebtLedger::new());
        let at = |version: u32| {
            let mut bytes = encoded.clone();
            bytes[4..8].copy_from_slice(&version.to_le_bytes());
            super::decode_ledger(&bytes)
        };
        assert!(matches!(
            at(LEDGER_ENVELOPE_VERSION + 1),
            Err(Error::LedgerUnreadable(LedgerFault::TooNew { found })) if found == LEDGER_ENVELOPE_VERSION + 1
        ));
        assert!(matches!(
            at(0),
            Err(Error::LedgerUnreadable(LedgerFault::TooOld { found: 0 }))
        ));
        let mut corrupt = encoded.clone();
        corrupt[0] ^= 0xFF;
        assert!(matches!(
            super::decode_ledger(&corrupt),
            Err(Error::LedgerUnreadable(LedgerFault::Corrupt(_)))
        ));
        assert!(matches!(
            super::decode_ledger(&[]),
            Err(Error::LedgerUnreadable(LedgerFault::Corrupt(_)))
        ));
    }

    /// A proof order no further walk could be issued from would panic the
    /// first walk after attach; the decoder refuses it, so attach discards it.
    #[test]
    fn a_walk_generation_past_the_issuable_range_is_refused() {
        use crate::cursor::WalkGeneration;
        let at = |generation: u64| {
            DebtLedger::from_parts(
                BTreeMap::new(),
                BTreeMap::new(),
                vec![(
                    WalkGeneration::for_test(generation),
                    bifrost_types::CoverageDomain::full(CursorScope::Account),
                )],
                Vec::new(),
                BTreeMap::new(),
                Vec::new(),
                Vec::new(),
            )
        };
        assert!(decode_ledger(&encode_ledger(&at(super::GENERATION_CEILING))).is_ok());
        for generation in [super::GENERATION_CEILING + 1, u64::MAX - 1, u64::MAX] {
            assert!(
                matches!(decode_ledger(&encode_ledger(&at(generation))), Err(Error::Other(message)) if message.contains("issuable")),
                "generation {generation} must be refused"
            );
        }
    }

    /// A truncated payload must be refused rather than silently yielding a
    /// short ledger, which is the failure mode that loses debt without anyone
    /// noticing.
    #[test]
    fn a_truncated_payload_is_refused() {
        let mut bytes = encode_ledger(&DebtLedger::new());
        bytes[8..12].copy_from_slice(&1u32.to_le_bytes());
        assert!(decode_ledger(&bytes).is_err());
    }

    /// Version 2 carried the retry budget on the discharged root entry and has
    /// no lineage table. The owner ruled no consumer had persisted one, so it
    /// is outside the window rather than migrated from counters that disagreed
    /// with each other.
    #[test]
    fn a_version_two_row_is_schema_incompatible() {
        let mut bytes = encode_ledger(&DebtLedger::new());
        bytes[4..8].copy_from_slice(&2u32.to_le_bytes());
        assert!(matches!(
            decode_ledger(&bytes),
            Err(Error::SchemaIncompatible)
        ));
    }

    /// Both trailing sections are genuinely read: dropping the lineage count
    /// truncates the row, and bytes past it are refused rather than ignored.
    #[test]
    fn the_payload_must_be_consumed_exactly() {
        let mut short = encode_ledger(&DebtLedger::new());
        short.truncate(short.len() - 4);
        assert!(matches!(decode_ledger(&short), Err(Error::Other(_))));

        let mut long = encode_ledger(&DebtLedger::new());
        long.push(0);
        assert!(matches!(decode_ledger(&long), Err(Error::Other(_))));
    }

    fn replayable(key: &str) -> bifrost_types::InventoryObligation {
        bifrost_types::InventoryObligation::Region {
            key: bifrost_types::ObligationKey(key.as_bytes().to_vec()),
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
        }
    }

    /// A split lineage with a spent budget crosses the durable boundary with
    /// its budget intact - the table, the flat parent links and the blocked
    /// members all come back, and the restored ledger still refuses to plan
    /// them.
    #[test]
    fn a_split_lineage_round_trips_with_its_budget() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(CursorScope::Account),
                vec![replayable("root")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
            100,
        );
        let root = bifrost_types::ObligationKey(b"root".to_vec());
        let a = bifrost_types::ObligationKey(b"a".to_vec());
        ledger
            .replace_obligation(
                &root,
                &[],
                &[replayable("a"), replayable("b")],
                ledger.binding_at(&root, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        assert!(!ledger.record_attempt(&a, 2));

        let restored = decode_ledger(&encode_ledger(&ledger)).expect("decodes");
        assert_eq!(restored.lineages(), ledger.lineages());
        assert_eq!(restored.lineage_root(&a), root);

        let mut restored = restored;
        assert!(
            restored.record_attempt(&a, 2),
            "the charge made before the round trip still counts"
        );
        assert_eq!(restored.repairable().count(), 0);
    }

    // Rebuild the historical policy prefix explicitly, rather than changing
    // only the header of a current-shaped record.
    fn historical_entry_row(ledger: &DebtLedger, version: u32, attempts: u32) -> Vec<u8> {
        let entry = ledger.entries().next().expect("one entry");
        let mut prefix = Vec::new();
        super::write_bytes(&mut prefix, &entry.key.0);
        super::encode_domain(&mut prefix, &entry.observations()[0].domain);
        prefix.extend_from_slice(&entry.observations()[0].generation.to_le_bytes());
        super::encode_proof(&mut prefix, &entry.proof);
        let mut bytes = super::encode_ledger_before_purges(ledger);
        let counter_at = super::HEADER_LEN + prefix.len() + 1;
        bytes.splice(counter_at..counter_at, attempts.to_le_bytes());
        bytes[4..8].copy_from_slice(&version.to_le_bytes());
        bytes
    }

    #[test]
    fn historical_policy_counters_migrate_only_when_the_lineage_agrees() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(CursorScope::Account),
                vec![replayable("root")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
            100,
        );
        let key = bifrost_types::ObligationKey(b"root".to_vec());
        ledger.record_attempt(&key, 3);
        ledger.record_attempt(&key, 3);
        for version in super::MIN_MIGRATABLE_LEDGER..12 {
            let restored = decode_ledger(&historical_entry_row(&ledger, version, 2))
                .expect("historical budget retained");
            assert_eq!(restored.lineage_budget(&key).expect("budget").attempts, 2);
            assert_eq!(encode_ledger(&restored), encode_ledger(&ledger));
            assert!(matches!(
                decode_ledger(&historical_entry_row(&ledger, version, 1)),
                Err(Error::Other(_))
            ));
        }
    }

    #[test]
    fn historical_barrier_counters_are_inert_for_every_readable_version() {
        let mut ledger = DebtLedger::new();
        let obligation = replayable("barrier");
        let incident = super::BarrierIncident {
            key: obligation.key().clone(),
            domain: bifrost_types::CoverageDomain::full(CursorScope::Account),
            generation: crate::cursor::WalkGeneration::for_test(1),
            failure_label: "unknown extent".into(),
            evidence: obligation.error().into(),
            policy: super::BarrierPolicy::Undecided,
            resume_from: None,
        };
        let mut prefix = Vec::new();
        super::write_bytes(&mut prefix, &incident.key.0);
        super::encode_domain(&mut prefix, &incident.domain);
        prefix.extend_from_slice(&incident.generation.to_le_bytes());
        super::write_string(&mut prefix, &incident.failure_label);
        super::encode_error(&mut prefix, &incident.evidence);
        ledger.record_barrier(incident);
        for version in super::MIN_MIGRATABLE_LEDGER..12 {
            let mut bytes = super::encode_ledger_before_purges(&ledger);
            let counter_at = super::HEADER_LEN + prefix.len() + 1;
            bytes.splice(counter_at..counter_at, u32::MAX.to_le_bytes());
            bytes[4..8].copy_from_slice(&version.to_le_bytes());
            let restored = decode_ledger(&bytes).expect("inert barrier count migrates");
            assert_eq!(encode_ledger(&restored), encode_ledger(&ledger));
        }
    }

    /// A whole version-12 row - open split lineage, barrier and budget table -
    /// is the last pre-Owner layout a consumer can hold on disk. It must read
    /// back to the same ledger, and an Owner scope (tag 15) inside it is a
    /// version-13 tag that row could never have carried.
    #[test]
    fn a_whole_version_twelve_ledger_decodes() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(CursorScope::Account),
                vec![replayable("root")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
            100,
        );
        let root = bifrost_types::ObligationKey(b"root".to_vec());
        ledger
            .replace_obligation(
                &root,
                &[],
                &[replayable("a"), replayable("b")],
                ledger.binding_at(&root, crate::cursor::WalkGeneration::for_test(1)),
                crate::cursor::WalkGeneration::for_test(2),
                200,
            )
            .expect("replacement accepted");
        ledger.record_attempt(&bifrost_types::ObligationKey(b"a".to_vec()), 3);
        let obligation = replayable("barrier");
        ledger.record_barrier(super::BarrierIncident {
            key: obligation.key().clone(),
            domain: bifrost_types::CoverageDomain::full(CursorScope::Account),
            generation: crate::cursor::WalkGeneration::for_test(1),
            failure_label: "unknown extent".into(),
            evidence: obligation.error().into(),
            policy: super::BarrierPolicy::Undecided,
            resume_from: None,
        });
        let current = encode_ledger(&ledger);
        let mut v12 = super::encode_ledger_before_purges(&ledger);
        v12[4..8].copy_from_slice(&12u32.to_le_bytes());
        let restored = decode_ledger(&v12).expect("version 12 ledger decodes");
        assert_eq!(restored.entries().count(), ledger.entries().count());
        assert_eq!(restored.barriers().count(), 1);
        assert_eq!(restored.lineages(), ledger.lineages());
        assert_eq!(encode_ledger(&restored), current);

        let mut owned = DebtLedger::new();
        let owner_obligation = bifrost_types::InventoryObligation::Region {
            key: bifrost_types::ObligationKey(b"owner".to_vec()),
            failure_label: "truncated".into(),
            error: bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
                bifrost_types::RequestCause::Malformed {
                    detail: bifrost_types::DiagnosticText::support_only("unrepresentable"),
                },
            ))
            .scope(bifrost_types::ErrorScope::Owner {
                id: bifrost_types::PrincipalId("shared".into()),
            })
            .try_build()
            .expect("valid account error classification"),
            recovery: bifrost_types::RegionRecovery::DurableReplay {
                token: b"tok".to_vec(),
            },
        };
        owned.ingest(
            &bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(CursorScope::Account),
                vec![owner_obligation],
            ),
            crate::cursor::WalkGeneration::for_test(1),
            100,
        );
        decode_ledger(&encode_ledger(&owned)).expect("current version reads the Owner scope");
        let mut owned_v12 = super::encode_ledger_before_purges(&owned);
        owned_v12[4..8].copy_from_slice(&12u32.to_le_bytes());
        assert!(decode_ledger(&owned_v12).is_err());
    }

    /// Decode validates rather than heals: an open member whose budget row
    /// was dropped from the bytes is refused, not given a fresh budget.
    #[test]
    fn a_row_missing_its_lineage_budget_is_refused() {
        let mut ledger = DebtLedger::new();
        ledger.ingest(
            &bifrost_types::InventoryCoverageReport::degraded(
                bifrost_types::CoverageDomain::full(CursorScope::Account),
                vec![replayable("root")],
            ),
            crate::cursor::WalkGeneration::for_test(1),
            100,
        );
        decode_ledger(&encode_ledger(&ledger)).expect("the complete row decodes");

        // Let the encoder frame every table so new trailing sections cannot
        // turn the missing budget into an unrelated framing error.
        let without_budget = DebtLedger::from_parts(
            ledger
                .entries()
                .map(|entry| (entry.key.clone(), entry.clone()))
                .collect(),
            BTreeMap::new(),
            Vec::new(),
            Vec::new(),
            BTreeMap::new(),
            Vec::new(),
            Vec::new(),
        );
        let result = decode_ledger(&encode_ledger(&without_budget));
        assert!(
            matches!(&result, Err(Error::Other(reason)) if reason == "ledger envelope: an entry's lineage has no budget row"),
            "expected missing lineage budget, got {result:?}"
        );
    }

    /// The audit is the whole point of compaction, so it must cross the durable
    /// boundary intact. A root that changed value on the way through would make
    /// every later verification fail against a ledger that lost nothing.
    #[test]
    fn a_compacted_audit_round_trips_with_its_root() {
        let mut audit = DischargeAudit::default();
        audit.fold(
            &bifrost_types::ObligationKey(b"gone".to_vec()),
            crate::cursor::WalkGeneration::for_test(9),
            &DischargeEvidence::ProvedIrrelevant {
                detail: "out of scope".into(),
            },
        );
        let ledger = DebtLedger::from_parts(
            BTreeMap::new(),
            BTreeMap::new(),
            Vec::new(),
            vec![(CursorScope::Account, audit)],
            BTreeMap::new(),
            Vec::new(),
            Vec::new(),
        );

        let restored = decode_ledger(&encode_ledger(&ledger)).expect("decodes");
        let restored = restored
            .discharge_audit(&CursorScope::Account)
            .expect("audit survives");
        assert_eq!(*restored, audit);
        assert_ne!(
            restored.root, [0u8; 32],
            "a folded entry must move the root"
        );
    }

    // Literal historical digest bytes, rather than a round trip through the
    // current encoder, pin the readable window and absence of invented scope.
    #[test]
    fn legacy_cursor_invalid_digest_keeps_absent_scope() {
        let bytes = [4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        for version in super::MIN_MIGRATABLE_LEDGER..=LEDGER_ENVELOPE_VERSION {
            let mut reader = super::Reader::new(&bytes, version);
            let digest = super::decode_error(&mut reader).expect("historical digest");
            assert_eq!(
                digest.kind,
                AccountErrorKind::SyncState(bifrost_types::SyncStateErrorKind::CursorInvalid)
            );
            assert!(
                digest.scope.is_none(),
                "audit evidence must not acquire a scope"
            );
            let mut encoded = Vec::new();
            super::encode_error(&mut encoded, &digest);
            assert_eq!(encoded, bytes);
        }
    }

    // Operation tag 83 (ScheduledSendsList) was writable through the public
    // ledger API from version 23, before the vocabulary advertised it at 28.
    // A digest of that era naming it in both the Unsupported kind and the
    // operation field must still read: refusing it would make attach clear
    // the account's ledger and checkpoints as corrupt.
    #[test]
    fn scheduled_sends_list_digest_reads_from_version_23() {
        let bytes = [8, 83, 0, 1, 83, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let op = bifrost_types::AccountOperation::ScheduledSendsList;
        for version in 23..=LEDGER_ENVELOPE_VERSION {
            let mut reader = super::Reader::new(&bytes, version);
            let digest = super::decode_error(&mut reader).expect("digest of the tag's era");
            assert_eq!(digest.kind, AccountErrorKind::Unsupported(op));
            assert_eq!(digest.operation, Some(op));
            let mut encoded = Vec::new();
            super::encode_error(&mut encoded, &digest);
            assert_eq!(encoded, bytes);
        }
        assert!(super::decode_error(&mut super::Reader::new(&bytes, 22)).is_err());
    }

    #[test]
    fn namespace_scope_requires_version_eleven() {
        let scope = bifrost_types::ErrorScope::Namespace {
            prefix: "Shared/".into(),
        };
        let mut bytes = Vec::new();
        super::encode_error_scope(&mut bytes, &scope);
        assert_eq!(
            super::decode_error_scope(&mut super::Reader::new(&bytes, 11)).unwrap(),
            scope
        );
        assert!(super::decode_error_scope(&mut super::Reader::new(&bytes, 10)).is_err());
    }

    #[test]
    fn directory_gateway_scope_digest_round_trips_and_requires_version_six() {
        assert_eq!(
            &encode_ledger(&DebtLedger::new())[4..8],
            &super::LEDGER_ENVELOPE_VERSION.to_le_bytes(),
            "writers use the current envelope version",
        );
        let scope = bifrost_types::ErrorScope::DirectoryGateway {
            url: "https://dav.example.test/gal/".into(),
        };
        let mut bytes = Vec::new();
        super::encode_error_scope(&mut bytes, &scope);
        assert_eq!(
            super::decode_error_scope(&mut super::Reader::new(&bytes, 6)).expect("scope"),
            scope
        );
        for version in [3, 4, 5] {
            assert!(super::decode_error_scope(&mut super::Reader::new(&bytes, version)).is_err());
            let mut previous = super::encode_ledger_before_purges(&DebtLedger::new());
            previous[4..8].copy_from_slice(&version.to_le_bytes());
            assert!(decode_ledger(&previous).is_ok());
        }
    }

    #[test]
    fn nc2c_event_error_digest_retains_resource_and_scope() {
        use bifrost_types::{AccountOperation, ErrorScope, ResourceKind};
        let error = bifrost_types::AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
            bifrost_types::RequestCause::NotFound {
                what: ResourceKind::Event,
                id: Some("public-instance".into()),
                evidence: bifrost_types::AbsenceEvidence::Unqualified,
            },
        ))
        .operation(AccountOperation::EventGet)
        .scope(ErrorScope::Event {
            id: bifrost_types::EventId("public-instance".into()),
        })
        .try_build()
        .expect("valid error");
        let mut bytes = Vec::new();
        super::encode_error(&mut bytes, &ErrorDigest::from(&error));
        let restored =
            super::decode_error(&mut super::Reader::new(&bytes, 5)).expect("event digest");
        assert_eq!(restored.kind(), error.kind());
        assert_eq!(restored.scope(), error.scope());
        assert_eq!(restored.operation(), error.operation());
        for version in [3, 4] {
            assert!(super::decode_error(&mut super::Reader::new(&bytes, version)).is_err());
            assert!(decode_resource(11, version).is_err());
            let mut scope = Vec::new();
            super::encode_error_scope(&mut scope, error.scope().expect("scope"));
            assert!(super::decode_error_scope(&mut super::Reader::new(&scope, version)).is_err());
        }
        let mut previous = super::encode_ledger_before_purges(&DebtLedger::new());
        previous[4..8].copy_from_slice(&4u32.to_le_bytes());
        assert!(super::decode_ledger(&previous).is_ok());
    }

    /// Version 4 only widened the error-kind vocabulary, so a version-3 row
    /// is still read as is.
    #[test]
    fn a_version_three_row_still_decodes() {
        let mut bytes = super::encode_ledger_before_purges(&DebtLedger::new());
        bytes[4..8].copy_from_slice(&3u32.to_le_bytes());
        assert!(decode_ledger(&bytes).is_ok());
    }

    /// Every internal kind round-trips through the error digest in a
    /// version-4 row, and the same bytes in a version-3 row are corruption:
    /// no version-3 writer could have produced the tag.
    #[test]
    fn the_internal_kind_is_a_version_four_tag() {
        use bifrost_types::InternalErrorKind;
        for kind in [
            InternalErrorKind::InvariantViolated,
            InternalErrorKind::RuntimeFailure,
            InternalErrorKind::Panicked,
            InternalErrorKind::AccountContract,
            InternalErrorKind::LimitExceeded,
        ] {
            let kind = AccountErrorKind::Internal(kind);
            let mut bytes = Vec::new();
            super::encode_error_kind(&mut bytes, &kind);
            assert_eq!(
                super::decode_error_kind(&mut super::Reader::new(&bytes, 4)).expect("v4 tag"),
                kind
            );
            assert!(super::decode_error_kind(&mut super::Reader::new(&bytes, 3)).is_err());
        }
    }
}

#[cfg(test)]
mod partial_commit_scope_tests {
    use super::*;
    use bifrost_types::{
        AccountError, AccountErrorKind, AccountOperation, ErrorScope, ObjectId, Protocol, Provider,
        TelemetryToken,
    };
    #[test]
    fn google_api_error_digests_require_version_nine() {
        const { assert!(LEDGER_ENVELOPE_VERSION >= 9) };
        for protocol in [
            Protocol::GoogleCalendar,
            Protocol::GooglePeople,
            Protocol::GoogleDrive,
        ] {
            let error = AccountError::unsupported(AccountOperation::Search, protocol)
                .into_builder()
                .provider(Provider::Google)
                .request_id("google-request")
                .try_build()
                .unwrap();
            let mut bytes = Vec::new();
            encode_error(&mut bytes, &ErrorDigest::from(&error));
            let restored = decode_error(&mut Reader::new(&bytes, 9)).unwrap();
            assert_eq!(restored.provider(), Some(Provider::Google));
            assert_eq!(restored.protocol(), Some(protocol));
            assert_eq!(
                restored
                    .diagnostics
                    .request_id
                    .as_ref()
                    .map(TelemetryToken::as_str),
                Some("google-request")
            );
            for version in MIN_MIGRATABLE_LEDGER..9 {
                assert!(decode_error(&mut Reader::new(&bytes, version)).is_err());
                assert!(decode_protocol(encode_protocol(protocol), version).is_err());
                assert!(decode_provider(encode_provider(Provider::Google), version).is_err());
                let mut legacy = encode_ledger_before_purges(&DebtLedger::new());
                legacy[4..8].copy_from_slice(&version.to_le_bytes());
                assert!(decode_ledger(&legacy).is_ok());
            }
        }
    }

    #[test]
    fn ledger_account_closed_v10_tag_round_trips() {
        let kind = AccountErrorKind::AccountClosed;
        let mut bytes = Vec::new();
        encode_error_kind(&mut bytes, &kind);
        assert_eq!(
            decode_error_kind(&mut Reader::new(&bytes, 10)).unwrap(),
            kind
        );
        for version in MIN_MIGRATABLE_LEDGER..10 {
            assert!(decode_error_kind(&mut Reader::new(&bytes, version)).is_err());
        }
    }

    #[test]
    fn ledger_control_wait_ended_v8_tag_round_trips() {
        const { assert!(LEDGER_ENVELOPE_VERSION >= 8) };
        let kind = AccountErrorKind::ControlWaitEnded;
        let mut bytes = Vec::new();
        encode_error_kind(&mut bytes, &kind);
        assert_eq!(
            decode_error_kind(&mut Reader::new(&bytes, 8)).unwrap(),
            kind
        );
        assert!(decode_error_kind(&mut Reader::new(&bytes, 7)).is_err());
    }

    #[test]
    fn ledger_error_scope_v7_tags_round_trip() {
        const { assert!(LEDGER_ENVELOPE_VERSION >= 7) };
        for scope in [
            ErrorScope::Submission {
                id: ObjectId("submission".into()),
            },
            ErrorScope::CloudFile { id: "file".into() },
            ErrorScope::UploadSession,
        ] {
            let mut bytes = Vec::new();
            encode_error_scope(&mut bytes, &scope);
            assert_eq!(
                decode_error_scope(&mut Reader::new(&bytes, 7)).unwrap(),
                scope
            );
            assert!(decode_error_scope(&mut Reader::new(&bytes, 6)).is_err());
        }
    }
}

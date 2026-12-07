//! A conformance suite for [`CheckpointStore`] implementations.
//!
//! Storage is consumer-owned: the engine ships only
//! [`crate::InMemoryCheckpointStore`], a test double, and every persistent
//! backend is written downstream. This module checks such a backend against
//! the contract the trait documents, through the trait alone, so a consumer can
//! run it from their own test suite:
//!
//! ```ignore
//! #[tokio::test]
//! async fn my_store_conforms() {
//!     let harness = MyHarness::new(disposable_database().await);
//!     bifrost_sync::store_conformance::run(&harness).await.assert_conforms();
//! }
//! ```
//!
//! # What the harness supplies
//!
//! [`StoreHarness::store`] is the only required method. The other methods are
//! optional hooks that reach below the trait (reopening the durable state,
//! writing raw bytes where a row lives, failing a retrieval). A check that
//! needs a hook the harness does not provide is reported
//! [`Outcome::Skipped`], never passed; [`Report::assert_conforms`] accepts
//! skips, so a consumer that wants every check run asserts
//! [`Report::skipped`] is empty as well.
//!
//! Every check mints fresh account ids (`bifrost-conformance-<uuid>`) and
//! leaves its rows behind. Attachment epochs and retirement-op history are
//! never cleared by design, so point the suite at a disposable database or
//! namespace, not at production state.
//!
//! # What a green run does not prove
//!
//! The suite observes results through the trait, one call after another. It
//! cannot see:
//!
//! - atomicity across a crash or an injected fault between backend effects
//!   (checkpoint and ledger in one transaction, the fence compared under the
//!   write's own lock rather than read before it);
//! - terminality: that no part of a mutating call, retries included, takes
//!   effect after it returned;
//! - the historical calendar Event scope tag 3 versus canonical tag 6 in a
//!   raw-byte index, which needs rows seeded under a historical key;
//! - physical compaction where it does not change the selected row (rows a
//!   completion marker hides);
//! - whether `put_change_cursor` and `put_backfill` were overridden, beyond
//!   their observable effect.
//!
//! The concurrent-claim check is a smoke test of claim uniqueness, not a proof
//! of the fence's atomicity.

use std::fmt;
use std::sync::Arc;

use bifrost_types::{
    AccountId, BackfillCheckpoint, BackfillProgress, ChangeCursor, Checkpoint, CursorScope,
    FolderId, OpaqueChangeState, Partition, PayloadVersion, ProtocolKind, TraitEnvelopeVersion,
};
use futures::future::BoxFuture;

use crate::cursor::store::{backfill_checkpoint_compacts, backfill_checkpoint_is_later};
use crate::cursor::{
    AttachmentFence, ChangeLaneRead, ChangeRowIdentity, ChangeRowMetadata, CheckpointStore,
    CheckpointTransition, DebtLedger, LaneGeneration, LaneRead, LineageBegin, LineageId, PurgeLane,
    RetireExpect, RetirementOp, RowTag, ScopeGenerations, ScopeLineage,
};
use crate::error::Error;

/// A hook below the trait that some checks need.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Hook {
    /// [`StoreHarness::reopen`].
    Reopen,
    /// [`StoreHarness::write_raw_ledger`].
    WriteRawLedger,
    /// [`StoreHarness::fail_next_ledger_read`].
    FailNextLedgerRead,
    /// [`StoreHarness::corrupt_change_row`].
    CorruptChangeRow,
    /// [`StoreHarness::corrupt_backfill_rows`].
    CorruptBackfillRows,
}

/// The store under test, and the optional hooks below its trait.
///
/// Each hook returns `None` when the harness does not support it; the checks
/// that need it are then skipped.
pub trait StoreHarness: Send + Sync {
    /// The current handle to the store.
    fn store(&self) -> Arc<dyn CheckpointStore>;

    /// Open a new, independent handle over the same durable state, as a
    /// process restart would, and make it what [`Self::store`] returns from
    /// now on. The suite drops its own handle first; the harness must release
    /// everything the old handle held (connections, pools, caches) before it
    /// returns, or the check proves nothing about durability.
    fn reopen(&self) -> Option<BoxFuture<'_, Result<Arc<dyn CheckpointStore>, Error>>> {
        None
    }

    /// Store `bytes` as `account`'s debt ledger row, exactly as given, where
    /// the backend keeps the bytes it would otherwise get from
    /// [`crate::encode_ledger`].
    fn write_raw_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        bytes: Vec<u8>,
    ) -> Option<BoxFuture<'a, Result<(), Error>>> {
        let _ = (account, bytes);
        None
    }

    /// Make the next `get_ledger` of `account` fail at retrieval, as a lost
    /// connection or a failed decryption would, without changing the row.
    fn fail_next_ledger_read<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Option<BoxFuture<'a, Result<(), Error>>> {
        let _ = account;
        None
    }

    /// Replace the payload of the existing change row of `(account, scope)`
    /// with `bytes` (in [`crate::encode_envelope`] format), keeping the row's
    /// key, row tag and lane generation.
    fn corrupt_change_row<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
        bytes: Vec<u8>,
    ) -> Option<BoxFuture<'a, Result<(), Error>>> {
        let _ = (account, scope, bytes);
        None
    }

    /// Replace the payload of every existing backfill row of
    /// `(account, scope)` with `bytes` (in [`crate::encode_envelope`]
    /// format), keeping keys and the lane generation.
    fn corrupt_backfill_rows<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
        bytes: Vec<u8>,
    ) -> Option<BoxFuture<'a, Result<(), Error>>> {
        let _ = (account, scope, bytes);
        None
    }
}

/// How one check ended.
#[derive(Debug)]
#[non_exhaustive]
pub enum Outcome {
    Passed,
    /// The store broke the contract. Each entry names what was observed.
    Failed(Vec<String>),
    /// The harness lacks a hook this check needs.
    Skipped(Hook),
    /// The check could not verify its clause, and saw no violation: an
    /// operation it used for setup returned an error (a refused claim, a
    /// failed seed write), or an operation under test returned a plain store
    /// failure (`Error::CheckpointStore`), which the contract permits even
    /// after a commit. Not a pass. A write that errored may still have
    /// committed, so retry with a fresh run, which mints fresh accounts.
    Inconclusive {
        operation: String,
        error: Error,
    },
}

/// One check of the suite.
pub struct Check {
    /// Stable identifier, for [`run_check`] and reports.
    pub id: &'static str,
    /// The contract obligation it checks.
    pub clause: &'static str,
    run: for<'h> fn(&'h dyn StoreHarness) -> BoxFuture<'h, Outcome>,
}

impl fmt::Debug for Check {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Check")
            .field("id", &self.id)
            .field("clause", &self.clause)
            .finish_non_exhaustive()
    }
}

impl Check {
    /// Run this check alone.
    pub async fn run(&self, harness: &dyn StoreHarness) -> Outcome {
        (self.run)(harness).await
    }
}

/// The outcome of every check of a run.
#[derive(Debug)]
pub struct Report {
    pub results: Vec<(&'static str, Outcome)>,
}

impl Report {
    /// No check failed and none was inconclusive. Skips are allowed.
    #[must_use]
    pub fn conforms(&self) -> bool {
        self.results
            .iter()
            .all(|(_, outcome)| matches!(outcome, Outcome::Passed | Outcome::Skipped(_)))
    }

    /// The checks skipped for a missing hook.
    #[must_use]
    pub fn skipped(&self) -> Vec<(&'static str, Hook)> {
        self.results
            .iter()
            .filter_map(|(id, outcome)| match outcome {
                Outcome::Skipped(hook) => Some((*id, *hook)),
                _ => None,
            })
            .collect()
    }

    /// The outcome of check `id`, if it ran.
    #[must_use]
    pub fn outcome(&self, id: &str) -> Option<&Outcome> {
        self.results
            .iter()
            .find_map(|(check, outcome)| (*check == id).then_some(outcome))
    }

    /// Panic with every failure and inconclusive check unless the run
    /// [`Self::conforms`].
    ///
    /// # Panics
    ///
    /// When any check failed or could not establish its preconditions.
    pub fn assert_conforms(&self) {
        assert!(self.conforms(), "CheckpointStore does not conform:\n{self}");
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (id, outcome) in &self.results {
            match outcome {
                Outcome::Passed => writeln!(f, "pass  {id}")?,
                Outcome::Skipped(hook) => writeln!(f, "skip  {id} (needs {hook:?})")?,
                Outcome::Inconclusive { operation, error } => {
                    writeln!(f, "INCONCLUSIVE {id}: {operation} failed: {error:?}")?;
                }
                Outcome::Failed(violations) => {
                    writeln!(f, "FAIL  {id}")?;
                    for violation in violations {
                        writeln!(f, "      - {violation}")?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// Run every check, in [`CHECKS`] order, and report each outcome.
pub async fn run(harness: &dyn StoreHarness) -> Report {
    let mut results = Vec::with_capacity(CHECKS.len());
    for check in CHECKS {
        results.push((check.id, check.run(harness).await));
    }
    Report { results }
}

/// Run the check named `id`, or `None` when no check has that id.
pub async fn run_check(harness: &dyn StoreHarness, id: &str) -> Option<Outcome> {
    match CHECKS.iter().find(|check| check.id == id) {
        Some(check) => Some(check.run(harness).await),
        None => None,
    }
}

// ---------------------------------------------------------------------------
// Check plumbing.

enum Stop {
    Inconclusive { operation: String, error: Error },
    Violation(String),
    Unsupported(Hook),
}

type Step<T = ()> = Result<T, Stop>;

struct Cx<'h> {
    harness: &'h dyn StoreHarness,
    store: Option<Arc<dyn CheckpointStore>>,
    violations: Vec<String>,
}

impl<'h> Cx<'h> {
    fn new(harness: &'h dyn StoreHarness) -> Self {
        Self {
            harness,
            store: Some(harness.store()),
            violations: Vec::new(),
        }
    }

    fn store(&self) -> Arc<dyn CheckpointStore> {
        Arc::clone(self.store.as_ref().expect("store handle present"))
    }

    /// Record a violation and carry on with the check.
    fn check(&mut self, ok: bool, violation: impl FnOnce() -> String) {
        if !ok {
            self.violations.push(violation());
        }
    }

    async fn reopen(&mut self) -> Step<Arc<dyn CheckpointStore>> {
        // Drop the suite's handle before the harness opens the new one.
        self.store = None;
        let Some(reopen) = self.harness.reopen() else {
            return Err(Stop::Unsupported(Hook::Reopen));
        };
        let store = setup("reopen", reopen.await)?;
        self.store = Some(Arc::clone(&store));
        Ok(store)
    }

    fn finish(mut self, step: Step) -> Outcome {
        match step {
            Ok(()) => {}
            Err(Stop::Violation(violation)) => self.violations.push(violation),
            Err(Stop::Inconclusive { operation, error }) if self.violations.is_empty() => {
                return Outcome::Inconclusive { operation, error };
            }
            Err(Stop::Unsupported(hook)) if self.violations.is_empty() => {
                return Outcome::Skipped(hook);
            }
            Err(Stop::Inconclusive { .. } | Stop::Unsupported(_)) => {}
        }
        if self.violations.is_empty() {
            Outcome::Passed
        } else {
            Outcome::Failed(self.violations)
        }
    }
}

/// An operation used only to establish a check's preconditions.
fn setup<T>(operation: &str, result: Result<T, Error>) -> Step<T> {
    result.map_err(|error| Stop::Inconclusive {
        operation: operation.into(),
        error,
    })
}

/// An operation under test. A typed engine answer (`Superseded`,
/// `AttachmentFenced`, a decode classification) where success was owed is a
/// violation; a plain store failure leaves the check inconclusive. Either
/// ends the check.
fn must<T>(operation: &str, result: Result<T, Error>) -> Step<T> {
    result.map_err(|error| match error {
        Error::CheckpointStore(_) => Stop::Inconclusive {
            operation: operation.into(),
            error,
        },
        error => Stop::Violation(format!("{operation} failed: {error:?}")),
    })
}

fn hook<T>(hook: Hook, future: Option<T>) -> Step<T> {
    future.ok_or(Stop::Unsupported(hook))
}

macro_rules! checks {
    ($($id:literal => $f:ident: $clause:literal;)*) => {
        /// Every check, in the order [`run`] runs them.
        pub const CHECKS: &[Check] = &[$(Check {
            id: $id,
            clause: $clause,
            run: {
                fn run<'h>(harness: &'h dyn StoreHarness) -> BoxFuture<'h, Outcome> {
                    Box::pin(async move {
                        let mut cx = Cx::new(harness);
                        let step = $f(&mut cx).await;
                        cx.finish(step)
                    })
                }
                run
            },
        }),*];
    };
}

checks! {
    "fence.claims_increase" => claims_increase:
        "claim_attachment epochs strictly increase per account, are independent across accounts and survive clear_account_checkpoints";
    "fence.stale_writes_refused" => stale_writes_refused:
        "every mutating method under a fence older than the latest claim returns AttachmentFenced and changes nothing";
    "fence.concurrent_claims_distinct" => concurrent_claims_distinct:
        "concurrent claims of one account return distinct epochs (smoke test)";
    "transition.change" => transition_change:
        "apply_transition stores the change cursor, its opaque row tag and the ledger together; an untagged write clears the tag; a stale expected generation is Superseded and changes nothing; success keeps the generation";
    "transition.backfill" => transition_backfill:
        "a backfill transition ignores the row tag, keeps the generation and writes the ledger; a stale expected generation is Superseded and changes nothing";
    "transition.isolation" => transition_isolation:
        "rows are isolated per account and per scope";
    "backfill.selection" => backfill_selection:
        "get_backfill and read_backfill_lane select with backfill_checkpoint_is_later among the rows backfill_checkpoint_compacts and same-partition replacement leave";
    "invalidate.retires_named_lanes" => invalidate_retires_named_lanes:
        "invalidate_scope gives every named lane, empty or repeated, a new generation, removes its rows, and leaves other lanes, scopes and the ledger alone";
    "invalidate.op_history" => invalidate_op_history:
        "invalidate_scope applies an op at most once per lane, judged per lane against the highest op applied there, across retire_lane, lineage begins, clears and attachments";
    "retire_lane.semantics" => retire_lane_semantics:
        "retire_lane Current, Generation and Row compare and retire one lane, answer false without change on a mismatch, and keep the ledger";
    "metadata.agrees" => metadata_agrees:
        "read_change_metadata reports the presence, tag and generation read_change_lane does";
    "clear.account" => clear_account:
        "clear_account_checkpoints drops every change, backfill and lineage row of the account and only that account, writes the ledger, and invalidates every generation the account exposed";
    "lineage.begin" => lineage_begin:
        "begin_scope_lineage compares both generations and a retaining begin's row identity before any change, then installs lineage and ledger, retires both lanes, deletes backfill rows and deletes or adopts the change row with its tag";
    "ledger.round_trip" => ledger_round_trip:
        "get_ledger returns an empty ledger for an unknown account and exactly the last ledger written; put_change_cursor and put_backfill keep it";
    "raw.ledger_unreadable" => raw_ledger_unreadable:
        "a fully read ledger row decode_ledger refuses is returned as that LedgerUnreadable fault, and clear_account_checkpoints replaces it without decoding it";
    "raw.ledger_historical" => raw_ledger_historical:
        "a ledger row of a historical version inside the readable window is migrated by decode_ledger, not refused or emptied";
    "raw.ledger_retrieval_fault" => raw_ledger_retrieval_fault:
        "a failed ledger retrieval is a store error, never LedgerUnreadable, and leaves the row in place";
    "raw.change_row_unreadable" => raw_change_row_unreadable:
        "an unreadable change row is SchemaIncompatible from read_change_lane, while metadata, retire_lane by tag and clear work without decoding it";
    "raw.backfill_row_unreadable" => raw_backfill_row_unreadable:
        "an unreadable backfill row leaves read_change_lane and its backfill generation readable and retires by generation without decoding";
    "reopen.durability" => reopen_durability:
        "rows, tags, generations, lineages, ledgers, attachment epochs and retirement-op history survive a reopen";
}

// ---------------------------------------------------------------------------
// Fixtures.

fn fresh_account() -> AccountId {
    AccountId(format!("bifrost-conformance-{}", uuid::Uuid::new_v4()))
}

fn folder(name: &str) -> CursorScope {
    CursorScope::Folder(FolderId(name.into()))
}

fn cursor(scope: &CursorScope, state: &[u8]) -> ChangeCursor {
    ChangeCursor {
        scope: scope.clone(),
        server_state: OpaqueChangeState {
            protocol: ProtocolKind::Gmail,
            envelope_version: PayloadVersion::new(1),
            bytes: state.to_vec(),
        },
        advanced_through: None,
        envelope_version: TraitEnvelopeVersion::new(bifrost_types::CHANGE_CURSOR_ENVELOPE_VERSION),
    }
}

fn backfill(scope: &CursorScope, key: &[u8], items_done: u64) -> BackfillCheckpoint {
    BackfillCheckpoint {
        scope: scope.clone(),
        partition: Partition(key.to_vec()),
        progress_marker: None,
        progress: BackfillProgress {
            items_done,
            items_estimated: None,
        },
        envelope_version: TraitEnvelopeVersion::new(crate::cursor::ENGINE_VERSION),
    }
}

fn window(key: &[u8], items_done: u64, closed: bool) -> BackfillCheckpoint {
    let mut row = backfill(&CursorScope::Account, key, items_done);
    row.progress_marker = Some(crate::backfill::partitioner::WindowMark::marker(closed));
    row
}

/// A ledger that differs from every other `label`.
fn ledger(label: &str) -> DebtLedger {
    let mut ledger = DebtLedger::new();
    ledger.owe_purge(
        &folder(&format!("ledger-mark-{label}")),
        PurgeLane::Backfill,
    );
    ledger
}

/// A ledger carrying coverage debt: an open entry, a retained proof-free
/// degraded report and an undecided barrier, beside a purge mark and a
/// retirement op, so a store dropping any table is caught.
fn obligated_ledger(label: &str, fence: AttachmentFence) -> DebtLedger {
    use bifrost_types::{
        AccountError, AccountOperation, CoverageDomain, InventoryCoverageReport,
        InventoryObligation, ObligationKey, Protocol, RegionRecovery,
    };
    let mut ledger = ledger(label);
    let error = AccountError::unsupported(AccountOperation::Send, Protocol::Jmap);
    let domain = CoverageDomain::full(CursorScope::Account);
    let generation = crate::cursor::WalkGeneration::restore(1);
    ledger.ingest(
        &InventoryCoverageReport::degraded(
            domain.clone(),
            vec![InventoryObligation::Region {
                key: ObligationKey(format!("entry-{label}").into_bytes()),
                failure_label: "refused".into(),
                error: error.clone(),
                recovery: RegionRecovery::DurableReplay {
                    token: b"token".to_vec(),
                },
            }],
        ),
        generation,
        100,
    );
    ledger.record_barrier(crate::cursor::BarrierIncident {
        key: ObligationKey(format!("barrier-{label}").into_bytes()),
        domain,
        generation,
        failure_label: "refused".into(),
        evidence: error.into(),
        policy: crate::cursor::BarrierPolicy::Undecided,
        resume_from: None,
    });
    ledger.put_rebaseline_demand(crate::RebaselineDemand::new(
        crate::RebaselineTarget::Scope(folder("obligated")),
        crate::RebaselineReason::RestartScope,
    ));
    let scope = folder("obligated");
    ledger.owe_purge(&scope, PurgeLane::Change);
    ledger.owe_retirement(scope, PurgeLane::Backfill, op(fence, 3));
    ledger
}

fn bytes(ledger: &DebtLedger) -> Vec<u8> {
    crate::cursor::encode_ledger(ledger)
}

/// A writer-minted tag, and a chain tag (high bit of `epoch` set).
fn tag(sequence: u64) -> RowTag {
    RowTag { epoch: 1, sequence }
}

fn chain_tag(sequence: u64) -> RowTag {
    RowTag {
        epoch: (1 << 63) | 1,
        sequence,
    }
}

fn change_tx(
    cursor: ChangeCursor,
    row_tag: Option<RowTag>,
    expected: Option<LaneGeneration>,
    ledger: DebtLedger,
) -> CheckpointTransition {
    CheckpointTransition {
        row_tag,
        checkpoint: Checkpoint::Change(cursor),
        expected_generation: expected,
        ledger,
    }
}

fn backfill_tx(
    row: BackfillCheckpoint,
    row_tag: Option<RowTag>,
    expected: Option<LaneGeneration>,
    ledger: DebtLedger,
) -> CheckpointTransition {
    CheckpointTransition {
        row_tag,
        checkpoint: Checkpoint::Backfill(row),
        expected_generation: expected,
        ledger,
    }
}

fn op(fence: AttachmentFence, sequence: u64) -> RetirementOp {
    RetirementOp::new(fence, sequence)
}

fn is_superseded<T>(result: &Result<T, Error>) -> bool {
    matches!(result, Err(Error::Superseded))
}

fn is_fenced<T>(result: &Result<T, Error>) -> bool {
    matches!(result, Err(Error::AttachmentFenced(_)))
}

/// Everything the trait shows of one scope of one account.
#[derive(Debug, PartialEq)]
struct Snapshot {
    change: ChangeLaneRead,
    backfill: LaneRead<BackfillCheckpoint>,
    lineage: Option<ScopeLineage>,
    ledger: Vec<u8>,
}

async fn snapshot(
    store: &dyn CheckpointStore,
    account: &AccountId,
    scope: &CursorScope,
) -> Step<Snapshot> {
    Ok(Snapshot {
        change: must(
            "read_change_lane",
            store.read_change_lane(account, scope).await,
        )?,
        backfill: must(
            "read_backfill_lane",
            store.read_backfill_lane(account, scope).await,
        )?,
        lineage: must(
            "get_scope_lineage",
            store.get_scope_lineage(account, scope).await,
        )?,
        ledger: bytes(&must("get_ledger", store.get_ledger(account).await)?),
    })
}

async fn change_lane(
    store: &dyn CheckpointStore,
    account: &AccountId,
    scope: &CursorScope,
) -> Step<ChangeLaneRead> {
    must(
        "read_change_lane",
        store.read_change_lane(account, scope).await,
    )
}

async fn ledger_bytes(store: &dyn CheckpointStore, account: &AccountId) -> Step<Vec<u8>> {
    Ok(bytes(&must("get_ledger", store.get_ledger(account).await)?))
}

/// Write a change row under the lane's current generation.
async fn seed_change(
    store: &dyn CheckpointStore,
    account: &AccountId,
    fence: AttachmentFence,
    scope: &CursorScope,
    state: &[u8],
    row_tag: Option<RowTag>,
) -> Step<ChangeCursor> {
    let generation = setup(
        "read_change_lane (seed)",
        store.read_change_lane(account, scope).await,
    )?
    .generation;
    let ledger = setup("get_ledger (seed)", store.get_ledger(account).await)?;
    let cursor = cursor(scope, state);
    setup(
        "apply_transition (seed change row)",
        store
            .apply_transition(
                account,
                fence,
                change_tx(cursor.clone(), row_tag, Some(generation), ledger),
            )
            .await,
    )?;
    Ok(cursor)
}

/// Write a backfill row under the lane's current generation.
async fn seed_backfill(
    store: &dyn CheckpointStore,
    account: &AccountId,
    fence: AttachmentFence,
    scope: &CursorScope,
    key: &[u8],
) -> Step<BackfillCheckpoint> {
    let generation = setup(
        "read_backfill_lane (seed)",
        store.read_backfill_lane(account, scope).await,
    )?
    .generation;
    let ledger = setup("get_ledger (seed)", store.get_ledger(account).await)?;
    let row = backfill(scope, key, 5);
    setup(
        "apply_transition (seed backfill row)",
        store
            .apply_transition(
                account,
                fence,
                backfill_tx(row.clone(), None, Some(generation), ledger),
            )
            .await,
    )?;
    Ok(row)
}

fn lineage(generation: u8) -> ScopeLineage {
    ScopeLineage {
        id: LineageId::mint(),
        generation: bifrost_types::IdentityGeneration(vec![generation]),
    }
}

fn begin(scope: &CursorScope, lineage: ScopeLineage, delete_change_cursor: bool) -> LineageBegin {
    LineageBegin {
        expected_change_row: None,
        scope: scope.clone(),
        lineage,
        delete_change_cursor,
        expected_generations: None,
    }
}

async fn claim(store: &dyn CheckpointStore, account: &AccountId) -> Step<AttachmentFence> {
    setup("claim_attachment", store.claim_attachment(account).await)
}

// ---------------------------------------------------------------------------
// Checks.

async fn claims_increase(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let (a, b) = (fresh_account(), fresh_account());
    let a1 = claim(&*store, &a).await?;
    let a2 = claim(&*store, &a).await?;
    cx.check(a2.epoch() > a1.epoch(), || {
        format!(
            "a second claim returned epoch {} after {}",
            a2.epoch(),
            a1.epoch()
        )
    });
    let b1 = claim(&*store, &b).await?;
    must(
        "put_ledger under account A's latest fence after account B claimed",
        store.put_ledger(&a, a2, ledger("a")).await,
    )?;
    must(
        "put_ledger under account B's fence",
        store.put_ledger(&b, b1, ledger("b")).await,
    )?;
    must(
        "clear_account_checkpoints",
        store
            .clear_account_checkpoints(&a, a2, ledger("cleared"))
            .await,
    )?;
    let stale = store.put_ledger(&a, a1, ledger("stale")).await;
    cx.check(is_fenced(&stale), || {
        format!("after a clear, a write under a superseded fence returned {stale:?}")
    });
    let a3 = claim(&*store, &a).await?;
    cx.check(a3.epoch() > a2.epoch(), || {
        format!(
            "the claim after clear_account_checkpoints returned epoch {}, not above {}",
            a3.epoch(),
            a2.epoch()
        )
    });
    Ok(())
}

async fn stale_writes_refused(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let scope = folder("inbox");
    let f1 = claim(&*store, &account).await?;
    setup(
        "begin_scope_lineage (seed)",
        store
            .begin_scope_lineage(
                &account,
                f1,
                begin(&scope, lineage(1), true),
                ledger("seed"),
            )
            .await,
    )?;
    seed_change(&*store, &account, f1, &scope, b"seed", Some(tag(1))).await?;
    seed_backfill(&*store, &account, f1, &scope, b"page:0:10").await?;
    let f2 = claim(&*store, &account).await?;
    let before = snapshot(&*store, &account, &scope).await?;
    let stale_op = op(f1, 7);

    let operations = [
        "apply_transition (change)",
        "apply_transition (backfill)",
        "put_ledger",
        "clear_account_checkpoints",
        "invalidate_scope",
        "retire_lane",
        "begin_scope_lineage",
    ];
    for (index, operation) in operations.into_iter().enumerate() {
        let result = match index {
            0 => {
                store
                    .apply_transition(
                        &account,
                        f1,
                        change_tx(cursor(&scope, b"stale"), None, None, ledger("stale")),
                    )
                    .await
            }
            1 => {
                store
                    .apply_transition(
                        &account,
                        f1,
                        backfill_tx(
                            backfill(&scope, b"page:10:20", 9),
                            None,
                            None,
                            ledger("stale"),
                        ),
                    )
                    .await
            }
            2 => store.put_ledger(&account, f1, ledger("stale")).await,
            3 => {
                store
                    .clear_account_checkpoints(&account, f1, ledger("stale"))
                    .await
            }
            4 => {
                store
                    .invalidate_scope(
                        &account,
                        f1,
                        stale_op,
                        std::slice::from_ref(&scope),
                        &PurgeLane::ALL,
                    )
                    .await
            }
            5 => store
                .retire_lane(
                    &account,
                    f1,
                    &scope,
                    PurgeLane::Change,
                    RetireExpect::Current,
                )
                .await
                .map(|_| ()),
            _ => store
                .begin_scope_lineage(
                    &account,
                    f1,
                    begin(&scope, lineage(2), true),
                    ledger("stale"),
                )
                .await
                .map(|_| ()),
        };
        cx.check(is_fenced(&result), || {
            format!(
                "{operation} under a fence older than the latest claim returned {result:?}, not AttachmentFenced"
            )
        });
        // Checked after each call, so a later refusal cannot hide an
        // earlier one's effect.
        let after = snapshot(&*store, &account, &scope).await?;
        cx.check(after == before, || {
            format!(
                "a refused stale {operation} changed the scope: before {before:?}, after {after:?}"
            )
        });
    }

    // The refused invalidation must not have recorded its op: replayed under
    // the current fence, it takes effect.
    must(
        "invalidate_scope replaying a refused op under the current fence",
        store
            .invalidate_scope(
                &account,
                f2,
                stale_op,
                std::slice::from_ref(&scope),
                &PurgeLane::ALL,
            )
            .await,
    )?;
    let replayed = snapshot(&*store, &account, &scope).await?;
    cx.check(
        replayed.change.generation != before.change.generation
            && replayed.change.checkpoint.is_none()
            && replayed.backfill.generation != before.backfill.generation
            && replayed.backfill.checkpoint.is_none(),
        || format!("an op whose invalidate_scope was refused as fenced was recorded anyway: replaying it under the current fence did not retire both lanes ({replayed:?})"),
    );
    Ok(())
}

async fn concurrent_claims_distinct(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let claims = futures::future::join_all((0..8).map(|_| store.claim_attachment(&account))).await;
    let mut epochs: Vec<u64> = claims
        .into_iter()
        .filter_map(|claim| claim.ok().map(AttachmentFence::epoch))
        .collect();
    let granted = epochs.len();
    if granted < 2 {
        return Err(Stop::Inconclusive {
            operation: "claim_attachment (concurrent)".into(),
            error: Error::CheckpointStore(format!(
                "only {granted} of 8 concurrent claims were granted"
            )),
        });
    }
    epochs.sort_unstable();
    epochs.dedup();
    cx.check(epochs.len() == granted, || {
        format!(
            "{granted} concurrent claims of one account returned only {} distinct epochs",
            epochs.len()
        )
    });
    Ok(())
}

async fn transition_change(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let scope = folder("inbox");
    let fence = claim(&*store, &account).await?;
    let empty = change_lane(&*store, &account, &scope).await?;
    cx.check(
        empty.checkpoint.is_none() && empty.row_tag.is_none(),
        || format!("a fresh account's change lane is not empty: {empty:?}"),
    );

    let first = cursor(&scope, b"position-1");
    let chain = chain_tag(7);
    must(
        "apply_transition (tagged change row)",
        store
            .apply_transition(
                &account,
                fence,
                change_tx(
                    first.clone(),
                    Some(chain),
                    Some(empty.generation),
                    ledger("one"),
                ),
            )
            .await,
    )?;
    let read = change_lane(&*store, &account, &scope).await?;
    cx.check(read.checkpoint.as_ref() == Some(&first), || {
        format!(
            "the change cursor did not round-trip: wrote {first:?}, read {:?}",
            read.checkpoint
        )
    });
    cx.check(read.row_tag == Some(chain), || {
        format!(
            "the opaque chain row tag did not round-trip: wrote {chain:?}, read {:?}",
            read.row_tag
        )
    });
    cx.check(read.generation == empty.generation, || {
        "a successful transition changed the change lane's generation".into()
    });
    cx.check(
        read.backfill_generation == empty.backfill_generation,
        || "a change transition changed the backfill lane's generation".into(),
    );
    let stored = ledger_bytes(&*store, &account).await?;
    cx.check(stored == bytes(&ledger("one")), || {
        "the ledger written with a change transition is not the ledger read back".into()
    });
    let got = must(
        "get_change_cursor",
        store.get_change_cursor(&account, &scope).await,
    )?;
    cx.check(got.as_ref() == Some(&first), || {
        format!("get_change_cursor disagrees with read_change_lane: {got:?}")
    });

    // A second ordered advance under the same generation, untagged, clears
    // the tag.
    let second = cursor(&scope, b"position-2");
    must(
        "apply_transition (second advance under the same generation, untagged)",
        store
            .apply_transition(
                &account,
                fence,
                change_tx(second.clone(), None, Some(empty.generation), ledger("two")),
            )
            .await,
    )?;
    let read = change_lane(&*store, &account, &scope).await?;
    cx.check(read.checkpoint.as_ref() == Some(&second), || {
        "the second advance did not replace the change cursor".into()
    });
    cx.check(read.row_tag.is_none(), || {
        format!("an untagged write kept the previous tag {:?}", read.row_tag)
    });

    // A token from before a retirement is refused and changes nothing.
    let retired = must(
        "retire_lane Current",
        store
            .retire_lane(
                &account,
                fence,
                &scope,
                PurgeLane::Change,
                RetireExpect::Current,
            )
            .await,
    )?;
    cx.check(retired, || "retire_lane Current answered false".into());
    let current = change_lane(&*store, &account, &scope).await?;
    cx.check(current.generation != empty.generation, || {
        "retire_lane Current left the change lane's generation unchanged".into()
    });
    let stale = store
        .apply_transition(
            &account,
            fence,
            change_tx(
                cursor(&scope, b"stale"),
                Some(tag(9)),
                Some(empty.generation),
                ledger("three"),
            ),
        )
        .await;
    cx.check(is_superseded(&stale), || {
        format!("a change transition under a retired generation returned {stale:?}, not Superseded")
    });
    let after = change_lane(&*store, &account, &scope).await?;
    cx.check(after == current, || {
        format!("a Superseded change transition changed the lane: {current:?} became {after:?}")
    });
    let stored = ledger_bytes(&*store, &account).await?;
    cx.check(stored == bytes(&ledger("two")), || {
        "a Superseded change transition (or retire_lane) changed the ledger".into()
    });
    must(
        "apply_transition under the current generation",
        store
            .apply_transition(
                &account,
                fence,
                change_tx(
                    cursor(&scope, b"fresh"),
                    None,
                    Some(current.generation),
                    ledger("four"),
                ),
            )
            .await,
    )?;
    Ok(())
}

async fn transition_backfill(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let scope = folder("inbox");
    let fence = claim(&*store, &account).await?;
    let change = seed_change(&*store, &account, fence, &scope, b"change", Some(tag(1))).await?;
    let lane = must(
        "read_backfill_lane",
        store.read_backfill_lane(&account, &scope).await,
    )?;
    let row = backfill(&scope, b"page:0:10", 10);
    must(
        "apply_transition (backfill row carrying a stray row tag)",
        store
            .apply_transition(
                &account,
                fence,
                backfill_tx(
                    row.clone(),
                    Some(tag(99)),
                    Some(lane.generation),
                    ledger("bf"),
                ),
            )
            .await,
    )?;
    let read = must(
        "read_backfill_lane",
        store.read_backfill_lane(&account, &scope).await,
    )?;
    cx.check(read.checkpoint.as_ref() == Some(&row), || {
        format!(
            "the backfill row did not round-trip: wrote {row:?}, read {:?}",
            read.checkpoint
        )
    });
    cx.check(read.generation == lane.generation, || {
        "a successful backfill transition changed the backfill generation".into()
    });
    let changed = change_lane(&*store, &account, &scope).await?;
    cx.check(
        changed.checkpoint.as_ref() == Some(&change) && changed.row_tag == Some(tag(1)),
        || {
            format!(
                "a backfill transition carrying a row tag disturbed the change row: {changed:?}"
            )
        },
    );
    let stored = ledger_bytes(&*store, &account).await?;
    cx.check(stored == bytes(&ledger("bf")), || {
        "the ledger written with a backfill transition is not the ledger read back".into()
    });

    must(
        "retire_lane Current (backfill)",
        store
            .retire_lane(
                &account,
                fence,
                &scope,
                PurgeLane::Backfill,
                RetireExpect::Current,
            )
            .await,
    )?;
    let current = must(
        "read_backfill_lane",
        store.read_backfill_lane(&account, &scope).await,
    )?;
    let stale = store
        .apply_transition(
            &account,
            fence,
            backfill_tx(
                backfill(&scope, b"page:10:20", 3),
                None,
                Some(lane.generation),
                ledger("stale"),
            ),
        )
        .await;
    cx.check(is_superseded(&stale), || {
        format!(
            "a backfill transition under a retired generation returned {stale:?}, not Superseded"
        )
    });
    let after = must(
        "read_backfill_lane",
        store.read_backfill_lane(&account, &scope).await,
    )?;
    cx.check(after == current, || {
        format!("a Superseded backfill transition changed the lane: {current:?} became {after:?}")
    });
    let stored = ledger_bytes(&*store, &account).await?;
    cx.check(stored == bytes(&ledger("bf")), || {
        "a Superseded backfill transition changed the ledger".into()
    });
    Ok(())
}

async fn transition_isolation(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let (a, b) = (fresh_account(), fresh_account());
    let (inbox, sent) = (folder("inbox"), folder("sent"));
    let fa = claim(&*store, &a).await?;
    let fb = claim(&*store, &b).await?;
    let a_inbox = cursor(&inbox, b"a-inbox");
    let b_inbox = cursor(&inbox, b"b-inbox");
    for (account, fence, cursor) in [(&a, fa, &a_inbox), (&b, fb, &b_inbox)] {
        must(
            "apply_transition",
            store
                .apply_transition(
                    account,
                    fence,
                    change_tx(cursor.clone(), None, None, DebtLedger::new()),
                )
                .await,
        )?;
    }
    let a_sent = backfill(&sent, b"page:0:10", 4);
    must(
        "apply_transition",
        store
            .apply_transition(&a, fa, backfill_tx(a_sent.clone(), None, None, ledger("a")))
            .await,
    )?;
    let reads = [
        (&a, &inbox, Some(&a_inbox), None),
        (&b, &inbox, Some(&b_inbox), None),
        (&a, &sent, None, Some(&a_sent)),
        (&b, &sent, None, None),
    ];
    for (account, scope, change, backfill) in reads {
        let read = change_lane(&*store, account, scope).await?;
        cx.check(read.checkpoint.as_ref() == change, || {
            format!(
                "{account:?} {scope:?}: expected change row {change:?}, read {:?}",
                read.checkpoint
            )
        });
        let read = must("get_backfill", store.get_backfill(account, scope).await)?;
        cx.check(read.as_ref() == backfill, || {
            format!("{account:?} {scope:?}: expected backfill row {backfill:?}, read {read:?}")
        });
    }
    let b_ledger = ledger_bytes(&*store, &b).await?;
    cx.check(b_ledger == bytes(&DebtLedger::new()), || {
        "account A's ledger write reached account B".into()
    });
    Ok(())
}

/// The rows a correct store keeps after writing `rows` in order.
fn surviving(rows: &[BackfillCheckpoint]) -> Vec<BackfillCheckpoint> {
    let mut kept: Vec<BackfillCheckpoint> = Vec::new();
    for row in rows {
        kept.retain(|stored| {
            stored.partition != row.partition && !backfill_checkpoint_compacts(row, stored)
        });
        kept.push(row.clone());
    }
    kept
}

fn selected(rows: &[BackfillCheckpoint]) -> Option<BackfillCheckpoint> {
    rows.iter()
        .fold(None::<&BackfillCheckpoint>, |best, row| match best {
            Some(best) if !backfill_checkpoint_is_later(row, best) => Some(best),
            _ => Some(row),
        })
        .cloned()
}

fn permutations<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut out = Vec::new();
    for (i, item) in items.iter().enumerate() {
        let mut rest = items.to_vec();
        rest.remove(i);
        for mut tail in permutations(&rest) {
            tail.insert(0, item.clone());
            out.push(tail);
        }
    }
    out
}

async fn backfill_selection(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let fence = claim(&*store, &account).await?;
    let plain = |key: &[u8], count| backfill(&CursorScope::Account, key, count);
    // Each scenario names the row a correct store must select whatever the
    // write order (a later write of the same partition replaces it).
    let scenarios: Vec<(&str, Vec<BackfillCheckpoint>)> = vec![
        (
            "a sparse later closed window over a dense earlier one",
            vec![
                window(b"page:0:10", 10, true),
                window(b"page:10:20", 3, true),
            ],
        ),
        (
            "an open later window ties a closed earlier window's end; the count decides",
            vec![
                window(b"page:0:10", 10, true),
                window(b"page:10:20", 3, false),
            ],
        ),
        (
            "a page row over larger non-page rows",
            vec![
                window(b"page:0:10", 10, true),
                plain(b"uid:1:1:100", 50),
                plain(b"time:1:2", 60),
            ],
        ),
        (
            "an unmarked page row resumes from 0",
            vec![plain(b"page:50:60", 100), window(b"page:10:20", 3, true)],
        ),
        (
            "a proven completion over larger partial rows, written before or after them",
            vec![
                plain(b"complete:v2", 0),
                window(b"page:0:500", 500, true),
                plain(b"uid:1:1:900", 900),
            ],
        ),
        (
            "a legacy completion marker proves completion only by its count",
            vec![plain(b"complete", 1), window(b"page:0:500", 500, true)],
        ),
        (
            "a proving legacy completion marker",
            vec![plain(b"complete", 2), window(b"page:0:500", 500, true)],
        ),
        (
            "a later time window compacts an earlier one with a larger count",
            vec![plain(b"time:10:20", 100), plain(b"time:20:30", 1)],
        ),
        (
            "a same-partition rewrite with a lower count replaces the row",
            vec![
                window(b"page:0:10", 10, true),
                window(b"page:0:10", 4, true),
            ],
        ),
    ];
    let mut scope_index = 0_u32;
    for (name, rows) in scenarios {
        for order in permutations(&rows) {
            scope_index += 1;
            let scope = folder(&format!("selection-{scope_index}"));
            let order: Vec<BackfillCheckpoint> = order
                .into_iter()
                .map(|mut row| {
                    row.scope = scope.clone();
                    row
                })
                .collect();
            for row in &order {
                must(
                    "apply_transition (backfill)",
                    store
                        .apply_transition(
                            &account,
                            fence,
                            backfill_tx(row.clone(), None, None, DebtLedger::new()),
                        )
                        .await,
                )?;
            }
            let expected = selected(&surviving(&order));
            let lane = must(
                "read_backfill_lane",
                store.read_backfill_lane(&account, &scope).await,
            )?;
            let got = must("get_backfill", store.get_backfill(&account, &scope).await)?;
            let written: Vec<String> = order
                .iter()
                .map(|row| String::from_utf8_lossy(&row.partition.0).into_owned())
                .collect();
            cx.check(lane.checkpoint == expected, || {
                format!(
                    "{name}: after writing {written:?}, read_backfill_lane selected {:?}, expected {expected:?}",
                    lane.checkpoint
                )
            });
            cx.check(got == lane.checkpoint, || {
                format!(
                    "{name}: get_backfill {got:?} disagrees with read_backfill_lane {:?}",
                    lane.checkpoint
                )
            });
        }
    }
    Ok(())
}

async fn invalidate_retires_named_lanes(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let fence = claim(&*store, &account).await?;
    let (s1, s2, empty, other) = (
        folder("one"),
        folder("two"),
        folder("empty"),
        folder("other"),
    );
    for scope in [&s1, &s2, &other] {
        seed_change(&*store, &account, fence, scope, b"seed", Some(tag(1))).await?;
        seed_backfill(&*store, &account, fence, scope, b"page:0:10").await?;
    }
    setup(
        "put_ledger (seed)",
        store.put_ledger(&account, fence, ledger("inv")).await,
    )?;
    let mut before = Vec::new();
    for scope in [&s1, &s2, &empty, &other] {
        before.push(snapshot(&*store, &account, scope).await?);
    }
    must(
        "invalidate_scope",
        store
            .invalidate_scope(
                &account,
                fence,
                op(fence, 1),
                &[s1.clone(), s2.clone(), s1.clone(), empty.clone()],
                &PurgeLane::ALL,
            )
            .await,
    )?;
    for (scope, before) in [(&s1, &before[0]), (&s2, &before[1]), (&empty, &before[2])] {
        let after = snapshot(&*store, &account, scope).await?;
        cx.check(after.change.generation != before.change.generation, || {
            format!("invalidate_scope left {scope:?}'s change generation unchanged")
        });
        cx.check(
            after.backfill.generation != before.backfill.generation,
            || format!("invalidate_scope left {scope:?}'s backfill generation unchanged"),
        );
        cx.check(after.change.backfill_generation == after.backfill.generation, || {
            format!("read_change_lane and read_backfill_lane disagree on {scope:?}'s backfill generation")
        });
        cx.check(
            after.change.checkpoint.is_none() && after.backfill.checkpoint.is_none(),
            || format!("invalidate_scope left a row of {scope:?} readable: {after:?}"),
        );
    }
    let untouched = snapshot(&*store, &account, &other).await?;
    cx.check(untouched == before[3], || {
        "invalidate_scope changed a scope it did not name".into()
    });
    cx.check(untouched.ledger == bytes(&ledger("inv")), || {
        "invalidate_scope changed the ledger".into()
    });
    let stale = store
        .apply_transition(
            &account,
            fence,
            change_tx(
                cursor(&s1, b"stale"),
                None,
                Some(before[0].change.generation),
                DebtLedger::new(),
            ),
        )
        .await;
    cx.check(is_superseded(&stale), || {
        format!("a change write under a generation invalidate_scope retired returned {stale:?}")
    });
    let stale = store
        .apply_transition(
            &account,
            fence,
            backfill_tx(
                backfill(&empty, b"page:0:1", 1),
                None,
                Some(before[2].backfill.generation),
                DebtLedger::new(),
            ),
        )
        .await;
    cx.check(is_superseded(&stale), || {
        format!("a backfill write under an empty lane's retired generation returned {stale:?}")
    });

    // One lane only: the other lane, its row and its token survive.
    must(
        "invalidate_scope (change lane only)",
        store
            .invalidate_scope(
                &account,
                fence,
                op(fence, 2),
                std::slice::from_ref(&other),
                &[PurgeLane::Change],
            )
            .await,
    )?;
    let after = snapshot(&*store, &account, &other).await?;
    cx.check(
        after.change.generation != before[3].change.generation,
        || "a change-lane invalidation left the change generation unchanged".into(),
    );
    cx.check(after.backfill == before[3].backfill, || {
        "a change-lane invalidation disturbed the backfill lane".into()
    });
    must(
        "apply_transition under the untouched backfill lane's token",
        store
            .apply_transition(
                &account,
                fence,
                backfill_tx(
                    backfill(&other, b"page:10:20", 2),
                    None,
                    Some(before[3].backfill.generation),
                    ledger("inv"),
                ),
            )
            .await,
    )?;
    Ok(())
}

async fn invalidate_op_history(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let f1 = claim(&*store, &account).await?;
    static CHANGE: [PurgeLane; 1] = [PurgeLane::Change];
    let scopes: Vec<CursorScope> = (0..8).map(|i| folder(&format!("op-{i}"))).collect();
    for scope in &scopes {
        seed_change(&*store, &account, f1, scope, b"seed", None).await?;
    }
    let invalidate = |fence, op, scopes: Vec<CursorScope>, lanes: &'static [PurgeLane]| {
        let store = Arc::clone(&store);
        let account = account.clone();
        async move {
            store
                .invalidate_scope(&account, fence, op, &scopes, lanes)
                .await
        }
    };

    // Op x applied to s0; s0 repopulated; x again over s0 and s1 retires only s1.
    let (s0, s1) = (&scopes[0], &scopes[1]);
    let x = op(f1, 10);
    must(
        "invalidate_scope",
        invalidate(f1, x, vec![s0.clone()], &CHANGE).await,
    )?;
    seed_change(&*store, &account, f1, s0, b"replacement", None).await?;
    let replacement = change_lane(&*store, &account, s0).await?;
    let s1_before = change_lane(&*store, &account, s1).await?;
    must(
        "invalidate_scope (an applied op with a lane it is new to)",
        invalidate(f1, x, vec![s0.clone(), s1.clone()], &CHANGE).await,
    )?;
    let s0_after = change_lane(&*store, &account, s0).await?;
    cx.check(s0_after == replacement, || {
        "an op already applied to a lane retired that lane's replacement".into()
    });
    let s1_after = change_lane(&*store, &account, s1).await?;
    cx.check(
        s1_after.generation != s1_before.generation && s1_after.checkpoint.is_none(),
        || {
            "an op applied to one lane was skipped for another lane it had never been applied to"
                .into()
        },
    );

    // A higher op recorded on s0 only: an op between them skips s0, retires s1.
    must(
        "invalidate_scope",
        invalidate(f1, op(f1, 30), vec![s0.clone()], &CHANGE).await,
    )?;
    seed_change(&*store, &account, f1, s0, b"replacement-2", None).await?;
    seed_change(&*store, &account, f1, s1, b"replacement-2", None).await?;
    let s0_before = change_lane(&*store, &account, s0).await?;
    let s1_before = change_lane(&*store, &account, s1).await?;
    must(
        "invalidate_scope (an op below one lane's high-water and above another's)",
        invalidate(f1, op(f1, 20), vec![s0.clone(), s1.clone()], &CHANGE).await,
    )?;
    let s0_after = change_lane(&*store, &account, s0).await?;
    cx.check(s0_after == s0_before, || {
        "an op below a lane's recorded high-water retired it".into()
    });
    let s1_after = change_lane(&*store, &account, s1).await?;
    cx.check(s1_after.generation != s1_before.generation, || {
        "an op above a lane's own high-water was skipped because another lane's was higher (high-water kept per scope or account, not per lane)".into()
    });

    // History survives a retire_lane, a lineage begin and a clear.
    let (s2, s3, s4) = (&scopes[2], &scopes[3], &scopes[4]);
    let z = op(f1, 40);
    must(
        "invalidate_scope",
        invalidate(f1, z, vec![s2.clone()], &CHANGE).await,
    )?;
    seed_change(&*store, &account, f1, s2, b"after-op", None).await?;
    must(
        "retire_lane Current",
        store
            .retire_lane(&account, f1, s2, PurgeLane::Change, RetireExpect::Current)
            .await,
    )?;
    seed_change(&*store, &account, f1, s2, b"after-retire", None).await?;
    let s2_before = change_lane(&*store, &account, s2).await?;
    must(
        "invalidate_scope (replay)",
        invalidate(f1, z, vec![s2.clone()], &CHANGE).await,
    )?;
    let s2_after = change_lane(&*store, &account, s2).await?;
    cx.check(s2_after == s2_before, || {
        "retire_lane erased a lane's retirement-op history: a replayed op retired the replacement"
            .into()
    });

    let w = op(f1, 50);
    must(
        "invalidate_scope",
        invalidate(f1, w, vec![s3.clone()], &PurgeLane::ALL).await,
    )?;
    must(
        "begin_scope_lineage",
        store
            .begin_scope_lineage(&account, f1, begin(s3, lineage(1), true), DebtLedger::new())
            .await,
    )?;
    seed_change(&*store, &account, f1, s3, b"after-begin", None).await?;
    seed_backfill(&*store, &account, f1, s3, b"page:0:10").await?;
    let s3_before = snapshot(&*store, &account, s3).await?;
    must(
        "invalidate_scope (replay)",
        invalidate(f1, w, vec![s3.clone()], &PurgeLane::ALL).await,
    )?;
    let s3_after = snapshot(&*store, &account, s3).await?;
    cx.check(s3_after == s3_before, || {
        "begin_scope_lineage erased a lane's retirement-op history: a replayed op retired the replacement".into()
    });

    let v = op(f1, 60);
    must(
        "invalidate_scope",
        invalidate(f1, v, vec![s4.clone()], &CHANGE).await,
    )?;
    must(
        "clear_account_checkpoints",
        store
            .clear_account_checkpoints(&account, f1, DebtLedger::new())
            .await,
    )?;
    seed_change(&*store, &account, f1, s4, b"after-clear", None).await?;
    let s4_before = change_lane(&*store, &account, s4).await?;
    must(
        "invalidate_scope (replay)",
        invalidate(f1, v, vec![s4.clone()], &CHANGE).await,
    )?;
    let s4_after = change_lane(&*store, &account, s4).await?;
    cx.check(s4_after == s4_before, || {
        "clear_account_checkpoints erased retirement-op history: a replayed op retired the replacement".into()
    });

    // Ops order by attachment epoch first: a successor's op with a smaller
    // sequence still outranks every op of its predecessor.
    let (s5, s6) = (&scopes[5], &scopes[6]);
    seed_change(&*store, &account, f1, s5, b"seed-again", None).await?;
    seed_change(&*store, &account, f1, s6, b"seed-again", None).await?;
    let f2 = claim(&*store, &account).await?;
    must(
        "invalidate_scope",
        invalidate(f2, op(f2, 1), vec![s5.clone()], &CHANGE).await,
    )?;
    seed_change(&*store, &account, f2, s5, b"successor", None).await?;
    let s5_before = change_lane(&*store, &account, s5).await?;
    must(
        "invalidate_scope (predecessor op with a larger sequence)",
        invalidate(f2, op(f1, 70), vec![s5.clone()], &CHANGE).await,
    )?;
    let s5_after = change_lane(&*store, &account, s5).await?;
    cx.check(s5_after == s5_before, || {
        "an op of an earlier attachment with a larger sequence retired a lane a later attachment's op had retired (ops ordered by sequence, not epoch then sequence)".into()
    });
    let s6_before = change_lane(&*store, &account, s6).await?;
    must(
        "invalidate_scope (an earlier attachment's op settled by its successor)",
        invalidate(f2, op(f1, 80), vec![s6.clone()], &CHANGE).await,
    )?;
    let s6_after = change_lane(&*store, &account, s6).await?;
    cx.check(s6_after.generation != s6_before.generation, || {
        "a successor could not apply an op born under an earlier attachment to a lane it was new to"
            .into()
    });

    // The two lanes of one scope keep separate history: an op applied to the
    // change lane alone is still new to the backfill lane.
    let s7 = &scopes[7];
    seed_backfill(&*store, &account, f2, s7, b"page:0:10").await?;
    let lanes = op(f2, 90);
    must(
        "invalidate_scope",
        invalidate(f2, lanes, vec![s7.clone()], &CHANGE).await,
    )?;
    seed_change(&*store, &account, f2, s7, b"replacement", None).await?;
    let s7_before = snapshot(&*store, &account, s7).await?;
    must(
        "invalidate_scope (an op applied to one lane of the scope, over both lanes)",
        invalidate(f2, lanes, vec![s7.clone()], &PurgeLane::ALL).await,
    )?;
    let s7_after = snapshot(&*store, &account, s7).await?;
    cx.check(
        s7_after.change.generation == s7_before.change.generation
            && s7_after.change.checkpoint == s7_before.change.checkpoint,
        || "an op already applied to a change lane retired its replacement".into(),
    );
    cx.check(
        s7_after.backfill.generation != s7_before.backfill.generation
            && s7_after.backfill.checkpoint.is_none(),
        || "an op applied to a scope's change lane was skipped for its backfill lane (history kept per scope, not per lane)".into(),
    );
    Ok(())
}

async fn retire_lane_semantics(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let scope = folder("inbox");
    let fence = claim(&*store, &account).await?;
    setup(
        "put_ledger (seed)",
        store.put_ledger(&account, fence, ledger("retire")).await,
    )?;
    let retire = |lane, expect| {
        let store = Arc::clone(&store);
        let (account, scope) = (account.clone(), scope.clone());
        async move {
            store
                .retire_lane(&account, fence, &scope, lane, expect)
                .await
        }
    };
    let meta = |store: Arc<dyn CheckpointStore>| {
        let (account, scope) = (account.clone(), scope.clone());
        async move {
            must(
                "read_change_metadata",
                store.read_change_metadata(&account, &scope).await,
            )
        }
    };

    let g0 = meta(Arc::clone(&store)).await?.generation;
    let matched = must(
        "retire_lane Generation",
        retire(PurgeLane::Change, RetireExpect::Generation(g0)).await,
    )?;
    cx.check(matched, || {
        "retire_lane Generation matching an empty lane answered false".into()
    });
    let g1 = meta(Arc::clone(&store)).await?.generation;
    cx.check(g1 != g0, || {
        "retire_lane Generation on an empty lane left its generation unchanged".into()
    });
    let again = must(
        "retire_lane Generation",
        retire(PurgeLane::Change, RetireExpect::Generation(g0)).await,
    )?;
    cx.check(!again, || {
        "retire_lane Generation with a retired generation answered true".into()
    });
    let g1_after = meta(Arc::clone(&store)).await?.generation;
    cx.check(g1_after == g1, || {
        "a mismatched retire_lane Generation changed the lane".into()
    });
    let current = must(
        "retire_lane Current",
        retire(PurgeLane::Change, RetireExpect::Current).await,
    )?;
    cx.check(current, || {
        "retire_lane Current on an empty lane answered false".into()
    });
    let g2 = meta(Arc::clone(&store)).await?.generation;
    cx.check(g2 != g1, || {
        "retire_lane Current on an empty lane left its generation unchanged".into()
    });

    // Two writes of the same bytes under different tags: Row matches the tag.
    let row = cursor(&scope, b"same-bytes");
    for row_tag in [tag(1), chain_tag(2)] {
        must(
            "apply_transition",
            store
                .apply_transition(
                    &account,
                    fence,
                    change_tx(row.clone(), Some(row_tag), Some(g2), ledger("retire")),
                )
                .await,
        )?;
    }
    let birth = must(
        "retire_lane Row (replaced tag)",
        retire(PurgeLane::Change, RetireExpect::Row(tag(1))).await,
    )?;
    cx.check(!birth, || {
        "retire_lane Row matched a tag the row no longer carries (same bytes, different tag)".into()
    });
    let kept = meta(Arc::clone(&store)).await?;
    cx.check(
        kept == ChangeRowMetadata {
            generation: g2,
            present: true,
            tag: Some(chain_tag(2)),
        },
        || format!("a mismatched retire_lane Row changed the row: {kept:?}"),
    );
    let replacement = must(
        "retire_lane Row",
        retire(PurgeLane::Change, RetireExpect::Row(chain_tag(2))).await,
    )?;
    cx.check(replacement, || {
        "retire_lane Row with the row's own chain tag answered false".into()
    });
    let gone = meta(Arc::clone(&store)).await?;
    cx.check(!gone.present && gone.generation != g2, || {
        format!("retire_lane Row left the row or its generation: {gone:?}")
    });

    // The backfill lane by generation.
    let lane = must(
        "read_backfill_lane",
        store.read_backfill_lane(&account, &scope).await,
    )?;
    seed_backfill(&*store, &account, fence, &scope, b"page:0:10").await?;
    must(
        "retire_lane Current (backfill)",
        retire(PurgeLane::Backfill, RetireExpect::Current).await,
    )?;
    seed_backfill(&*store, &account, fence, &scope, b"page:0:10").await?;
    let stale = must(
        "retire_lane Generation (backfill, retired generation)",
        retire(
            PurgeLane::Backfill,
            RetireExpect::Generation(lane.generation),
        )
        .await,
    )?;
    cx.check(!stale, || {
        "retire_lane Generation with a retired backfill generation answered true".into()
    });
    let present = must(
        "read_backfill_lane",
        store.read_backfill_lane(&account, &scope).await,
    )?;
    cx.check(present.checkpoint.is_some(), || {
        "a mismatched retire_lane removed the backfill row".into()
    });
    let matched = must(
        "retire_lane Generation (backfill)",
        retire(
            PurgeLane::Backfill,
            RetireExpect::Generation(present.generation),
        )
        .await,
    )?;
    cx.check(matched, || {
        "retire_lane Generation with the current backfill generation answered false".into()
    });
    let gone = must(
        "read_backfill_lane",
        store.read_backfill_lane(&account, &scope).await,
    )?;
    cx.check(
        gone.checkpoint.is_none() && gone.generation != present.generation,
        || format!("retire_lane Generation left the backfill row or generation: {gone:?}"),
    );
    let stored = ledger_bytes(&*store, &account).await?;
    cx.check(stored == bytes(&ledger("retire")), || {
        "retire_lane changed the ledger".into()
    });
    Ok(())
}

async fn metadata_agrees(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let fence = claim(&*store, &account).await?;
    let (absent, tagged, untagged) = (folder("absent"), folder("tagged"), folder("untagged"));
    seed_change(&*store, &account, fence, &tagged, b"t", Some(chain_tag(3))).await?;
    seed_change(&*store, &account, fence, &untagged, b"u", None).await?;
    for scope in [&absent, &tagged, &untagged] {
        let lane = change_lane(&*store, &account, scope).await?;
        let meta = must(
            "read_change_metadata",
            store.read_change_metadata(&account, scope).await,
        )?;
        let expected = ChangeRowMetadata {
            generation: lane.generation,
            present: lane.checkpoint.is_some(),
            tag: lane.row_tag,
        };
        cx.check(meta == expected, || {
            format!(
                "{scope:?}: read_change_metadata {meta:?} disagrees with read_change_lane {lane:?}"
            )
        });
    }
    Ok(())
}

async fn clear_account(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let (a, b) = (fresh_account(), fresh_account());
    let (seeded, untouched) = (folder("seeded"), folder("untouched"));
    let fa = claim(&*store, &a).await?;
    let fb = claim(&*store, &b).await?;
    let untouched_initial = change_lane(&*store, &a, &untouched).await?;
    for (account, fence) in [(&a, fa), (&b, fb)] {
        setup(
            "begin_scope_lineage (seed)",
            store
                .begin_scope_lineage(
                    account,
                    fence,
                    begin(&seeded, lineage(1), true),
                    ledger("seed"),
                )
                .await,
        )?;
        seed_change(&*store, account, fence, &seeded, b"seed", Some(tag(4))).await?;
        seed_backfill(&*store, account, fence, &seeded, b"complete:v2").await?;
    }
    let seeded_before = snapshot(&*store, &a, &seeded).await?;
    let b_before = snapshot(&*store, &b, &seeded).await?;

    let mut replacement = ledger("first");
    replacement.rebaseline_after_account_clear(crate::RebaselineReason::SchemaReset);
    must(
        "clear_account_checkpoints",
        store
            .clear_account_checkpoints(&a, fa, replacement.clone())
            .await,
    )?;
    let cleared = snapshot(&*store, &a, &seeded).await?;
    cx.check(
        cleared.change.checkpoint.is_none()
            && cleared.backfill.checkpoint.is_none()
            && cleared.lineage.is_none(),
        || format!("clear_account_checkpoints left a row of the account: {cleared:?}"),
    );
    cx.check(cleared.ledger == bytes(&replacement), || {
        "clear_account_checkpoints did not write the supplied ledger".into()
    });
    // Twice, with no claim between: every generation exposed so far stays
    // invalid, including one read between the clears.
    replacement.rebaseline_after_account_clear(crate::RebaselineReason::SchemaReset);
    must(
        "clear_account_checkpoints (again)",
        store
            .clear_account_checkpoints(&a, fa, replacement.clone())
            .await,
    )?;
    let stored = ledger_bytes(&*store, &a).await?;
    cx.check(stored == bytes(&replacement), || {
        "a second clear_account_checkpoints did not write its ledger".into()
    });
    let stale_tokens = [
        (
            "the initial generation of a scope that never held a row",
            &untouched,
            untouched_initial.generation,
        ),
        (
            "a generation read before the first clear",
            &seeded,
            seeded_before.change.generation,
        ),
        (
            "a generation read between the two clears",
            &seeded,
            cleared.change.generation,
        ),
    ];
    for (label, scope, generation) in stale_tokens {
        let result = store
            .apply_transition(
                &a,
                fa,
                change_tx(
                    cursor(scope, b"stale"),
                    None,
                    Some(generation),
                    ledger("second"),
                ),
            )
            .await;
        cx.check(is_superseded(&result), || {
            format!(
                "after clear_account_checkpoints, a change write under {label} returned {result:?}"
            )
        });
    }
    let result = store
        .apply_transition(
            &a,
            fa,
            backfill_tx(
                backfill(&seeded, b"page:0:10", 1),
                None,
                Some(seeded_before.backfill.generation),
                ledger("second"),
            ),
        )
        .await;
    cx.check(is_superseded(&result), || {
        format!("after clear_account_checkpoints, a backfill write under a pre-clear generation returned {result:?}")
    });
    let b_after = snapshot(&*store, &b, &seeded).await?;
    cx.check(b_after == b_before, || {
        "clear_account_checkpoints changed another account's rows, lineage or ledger".into()
    });
    let fresh = change_lane(&*store, &a, &seeded).await?;
    must(
        "apply_transition under a generation read after the clear",
        store
            .apply_transition(
                &a,
                fa,
                change_tx(
                    cursor(&seeded, b"fresh"),
                    None,
                    Some(fresh.generation),
                    ledger("second"),
                ),
            )
            .await,
    )?;
    Ok(())
}

async fn lineage_begin(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let fence = claim(&*store, &account).await?;
    let (scope, sibling) = (folder("inbox"), folder("sent"));
    let first = setup(
        "begin_scope_lineage (seed)",
        store
            .begin_scope_lineage(
                &account,
                fence,
                begin(&scope, lineage(1), true),
                ledger("seed"),
            )
            .await,
    )?;
    // Retire both lanes once more, so the begin's generations are exposed
    // and stale: genuine stale tokens, not invented values.
    for lane in PurgeLane::ALL {
        setup(
            "retire_lane Current (seed)",
            store
                .retire_lane(&account, fence, &scope, lane, RetireExpect::Current)
                .await,
        )?;
    }
    let row = seed_change(&*store, &account, fence, &scope, b"g1", Some(chain_tag(5))).await?;
    seed_backfill(&*store, &account, fence, &scope, b"complete:v2").await?;
    seed_change(&*store, &account, fence, &sibling, b"sibling", Some(tag(6))).await?;
    seed_backfill(&*store, &account, fence, &sibling, b"page:0:10").await?;
    let before = snapshot(&*store, &account, &scope).await?;
    let sibling_before = snapshot(&*store, &account, &sibling).await?;
    let current = ScopeGenerations {
        change: before.change.generation,
        backfill: before.backfill.generation,
    };
    let retaining = |expected_generations, expected_change_row| LineageBegin {
        expected_change_row,
        scope: scope.clone(),
        lineage: lineage(2),
        delete_change_cursor: false,
        expected_generations,
    };
    let deleting = |expected_generations| LineageBegin {
        expected_change_row: None,
        scope: scope.clone(),
        lineage: lineage(2),
        delete_change_cursor: true,
        expected_generations: Some(expected_generations),
    };
    let refused: Vec<(&str, LineageBegin)> = vec![
        (
            "a mismatched change generation with a matching backfill generation",
            retaining(
                Some(ScopeGenerations {
                    change: first.change,
                    backfill: current.backfill,
                }),
                Some(ChangeRowIdentity::Tagged(chain_tag(5))),
            ),
        ),
        (
            "a mismatched backfill generation with a matching change generation",
            retaining(
                Some(ScopeGenerations {
                    change: current.change,
                    backfill: first.backfill,
                }),
                Some(ChangeRowIdentity::Tagged(chain_tag(5))),
            ),
        ),
        (
            "a retaining begin naming another tag",
            retaining(Some(current), Some(ChangeRowIdentity::Tagged(tag(5)))),
        ),
        (
            "a retaining begin expecting no row",
            retaining(Some(current), Some(ChangeRowIdentity::Absent)),
        ),
        (
            "a retaining begin expecting an untagged legacy row with the same bytes",
            retaining(Some(current), Some(ChangeRowIdentity::Legacy(row.clone()))),
        ),
        (
            "a deleting begin with a mismatched change generation",
            deleting(ScopeGenerations {
                change: first.change,
                backfill: current.backfill,
            }),
        ),
        (
            "a deleting begin with a mismatched backfill generation",
            deleting(ScopeGenerations {
                change: current.change,
                backfill: first.backfill,
            }),
        ),
    ];
    for (label, begin) in refused {
        let result = store
            .begin_scope_lineage(&account, fence, begin, ledger("refused"))
            .await;
        cx.check(is_superseded(&result), || {
            format!("begin_scope_lineage with {label} returned {result:?}, not Superseded")
        });
        let after = snapshot(&*store, &account, &scope).await?;
        cx.check(after == before, || {
            format!("a refused begin_scope_lineage ({label}) changed the scope: {before:?} became {after:?}")
        });
    }

    // A matching retaining begin adopts the row and its tag.
    let next = lineage(2);
    let mut adopt = retaining(Some(current), Some(ChangeRowIdentity::Tagged(chain_tag(5))));
    adopt.lineage = next.clone();
    let returned = must(
        "begin_scope_lineage (retaining, matching)",
        store
            .begin_scope_lineage(&account, fence, adopt, ledger("adopted"))
            .await,
    )?;
    let after = snapshot(&*store, &account, &scope).await?;
    cx.check(
        returned.change != current.change && returned.backfill != current.backfill,
        || "begin_scope_lineage returned an unchanged generation".into(),
    );
    cx.check(
        after.change.generation == returned.change
            && after.change.backfill_generation == returned.backfill
            && after.backfill.generation == returned.backfill,
        || format!("begin_scope_lineage returned {returned:?} but the lanes read {after:?}"),
    );
    cx.check(
        after.change.checkpoint.as_ref() == Some(&row)
            && after.change.row_tag == Some(chain_tag(5)),
        || {
            format!(
                "a retaining begin did not adopt the change row with its tag: {:?}",
                after.change
            )
        },
    );
    cx.check(after.backfill.checkpoint.is_none(), || {
        "begin_scope_lineage kept a backfill row (the completion marker included)".into()
    });
    cx.check(after.lineage.as_ref() == Some(&next), || {
        format!(
            "begin_scope_lineage stored lineage {:?}, not the one begun",
            after.lineage
        )
    });
    cx.check(after.ledger == bytes(&ledger("adopted")), || {
        "begin_scope_lineage did not write the supplied ledger".into()
    });
    let stale = store
        .apply_transition(
            &account,
            fence,
            change_tx(
                cursor(&scope, b"old"),
                None,
                Some(current.change),
                ledger("adopted"),
            ),
        )
        .await;
    cx.check(is_superseded(&stale), || {
        format!("a change write under the generation before the begin returned {stale:?}")
    });
    // The adopted row is still retired by its original tag.
    let retired = must(
        "retire_lane Row (adopted row, original tag)",
        store
            .retire_lane(
                &account,
                fence,
                &scope,
                PurgeLane::Change,
                RetireExpect::Row(chain_tag(5)),
            )
            .await,
    )?;
    cx.check(retired, || {
        "retire_lane Row could not retire an adopted row by the tag it was written with".into()
    });

    // A legacy row: an absent tag and equal bytes.
    let legacy = seed_change(&*store, &account, fence, &scope, b"legacy", None).await?;
    let lanes = snapshot(&*store, &account, &scope).await?;
    let generations = ScopeGenerations {
        change: lanes.change.generation,
        backfill: lanes.backfill.generation,
    };
    let mismatch = store
        .begin_scope_lineage(
            &account,
            fence,
            retaining(
                Some(generations),
                Some(ChangeRowIdentity::Legacy(cursor(&scope, b"other"))),
            ),
            ledger("legacy"),
        )
        .await;
    cx.check(is_superseded(&mismatch), || {
        format!("a retaining begin naming a different legacy cursor returned {mismatch:?}")
    });
    let returned = must(
        "begin_scope_lineage (retaining a legacy row)",
        store
            .begin_scope_lineage(
                &account,
                fence,
                retaining(
                    Some(generations),
                    Some(ChangeRowIdentity::Legacy(legacy.clone())),
                ),
                ledger("legacy"),
            )
            .await,
    )?;
    let adopted = change_lane(&*store, &account, &scope).await?;
    cx.check(
        adopted.checkpoint.as_ref() == Some(&legacy)
            && adopted.row_tag.is_none()
            && adopted.generation == returned.change,
        || format!("a retaining begin did not adopt the legacy row: {adopted:?}"),
    );

    // A deleting begin removes the change row.
    must(
        "begin_scope_lineage (deleting)",
        store
            .begin_scope_lineage(
                &account,
                fence,
                begin(&scope, lineage(3), true),
                ledger("deleted"),
            )
            .await,
    )?;
    let deleted = change_lane(&*store, &account, &scope).await?;
    cx.check(deleted.checkpoint.is_none(), || {
        "a deleting begin kept the change row".into()
    });
    // An absent row matches Absent.
    let lanes = snapshot(&*store, &account, &scope).await?;
    must(
        "begin_scope_lineage (retaining, expecting no row)",
        store
            .begin_scope_lineage(
                &account,
                fence,
                retaining(
                    Some(ScopeGenerations {
                        change: lanes.change.generation,
                        backfill: lanes.backfill.generation,
                    }),
                    Some(ChangeRowIdentity::Absent),
                ),
                ledger("absent"),
            )
            .await,
    )?;
    let mut sibling_after = snapshot(&*store, &account, &sibling).await?;
    let mut sibling_expected = sibling_before;
    // The ledger is account-wide; compare the sibling's rows only.
    sibling_after.ledger.clear();
    sibling_expected.ledger.clear();
    cx.check(sibling_after == sibling_expected, || {
        "begin_scope_lineage changed another scope".into()
    });
    Ok(())
}

async fn ledger_round_trip(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let unknown = ledger_bytes(&*store, &account).await?;
    cx.check(unknown == bytes(&DebtLedger::new()), || {
        "get_ledger of an account never written is not the empty ledger".into()
    });
    let fence = claim(&*store, &account).await?;
    let rich = obligated_ledger("rich", fence);
    let scope = folder("inbox");
    must(
        "put_ledger",
        store.put_ledger(&account, fence, rich.clone()).await,
    )?;
    let stored = ledger_bytes(&*store, &account).await?;
    cx.check(stored == bytes(&rich), || {
        "put_ledger did not round-trip the ledger".into()
    });

    must(
        "put_change_cursor",
        store
            .put_change_cursor(&account, fence, cursor(&scope, b"plain"))
            .await,
    )?;
    must(
        "put_backfill",
        store
            .put_backfill(&account, fence, backfill(&scope, b"page:0:10", 3))
            .await,
    )?;
    let stored = ledger_bytes(&*store, &account).await?;
    cx.check(stored == bytes(&rich), || {
        "put_change_cursor or put_backfill changed the ledger (overridden convenience method?)"
            .into()
    });
    let lane = change_lane(&*store, &account, &scope).await?;
    cx.check(lane.checkpoint == Some(cursor(&scope, b"plain")), || {
        "put_change_cursor did not write the change row".into()
    });
    Ok(())
}

/// Ledger bytes with the header's version field replaced.
fn relabel(mut bytes: Vec<u8>, version: u32) -> Vec<u8> {
    bytes[4..8].copy_from_slice(&version.to_le_bytes());
    bytes
}

async fn raw_ledger_unreadable(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let readable = bytes(&ledger("raw"));
    let mut trailing = readable.clone();
    trailing.push(0);
    let fixtures = [
        (
            "a version above the readable window",
            relabel(readable.clone(), crate::LEDGER_ENVELOPE_VERSION + 1),
        ),
        (
            "a version below the readable window",
            relabel(readable.clone(), crate::MIN_MIGRATABLE_LEDGER - 1),
        ),
        ("a corrupt row (trailing bytes)", trailing),
    ];
    for (label, raw) in fixtures {
        let account = fresh_account();
        let fence = claim(&*store, &account).await?;
        let expected = match crate::cursor::decode_ledger(&raw) {
            Err(Error::LedgerUnreadable(fault)) => fault,
            other => unreachable!("fixture {label} decodes to {other:?}"),
        };
        setup(
            "write_raw_ledger",
            hook(
                Hook::WriteRawLedger,
                cx.harness.write_raw_ledger(&account, raw),
            )?
            .await,
        )?;
        for read in ["first", "second"] {
            let result = store.get_ledger(&account).await;
            cx.check(
                matches!(&result, Err(Error::LedgerUnreadable(fault)) if *fault == expected),
                || format!("{label}: the {read} get_ledger returned {result:?}, not LedgerUnreadable({expected:?})"),
            );
        }
        must(
            &format!("clear_account_checkpoints over {label}"),
            store
                .clear_account_checkpoints(&account, fence, ledger("rebuilt"))
                .await,
        )?;
        let stored = ledger_bytes(&*store, &account).await?;
        cx.check(stored == bytes(&ledger("rebuilt")), || {
            format!("{label}: clear_account_checkpoints did not replace the unreadable ledger")
        });
    }
    Ok(())
}

async fn raw_ledger_historical(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    // An empty version-23 row, and a version-21 row owing a purge on each
    // lane: both inside the readable window, both migrated on decode.
    let empty_v23 = vec![
        0xB6, 0, 0, 0, 23, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0,
    ];
    let mut owing = DebtLedger::new();
    owing.owe_purge(&folder("historical-backfill"), PurgeLane::Backfill);
    owing.owe_purge(&folder("historical-change"), PurgeLane::Change);
    let fixtures = [
        ("an empty version-23 row", empty_v23),
        (
            "a version-21 row owing purges",
            crate::cursor::ledger_envelope::encode_ledger_v21(&owing),
        ),
    ];
    for (label, raw) in fixtures {
        let account = fresh_account();
        let expected = bytes(&crate::cursor::decode_ledger(&raw).expect("fixture decodes"));
        setup(
            "write_raw_ledger",
            hook(
                Hook::WriteRawLedger,
                cx.harness.write_raw_ledger(&account, raw),
            )?
            .await,
        )?;
        let result = store.get_ledger(&account).await;
        match result {
            Ok(read) => cx.check(bytes(&read) == expected, || {
                format!("{label}: get_ledger returned a ledger other than decode_ledger's migration of the row")
            }),
            Err(error) => cx.check(false, || {
                format!("{label}: get_ledger refused a row inside the readable window: {error:?}")
            }),
        }
    }
    Ok(())
}

async fn raw_ledger_retrieval_fault(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let fence = claim(&*store, &account).await?;
    setup(
        "put_ledger (seed)",
        store.put_ledger(&account, fence, ledger("kept")).await,
    )?;
    setup(
        "fail_next_ledger_read",
        hook(
            Hook::FailNextLedgerRead,
            cx.harness.fail_next_ledger_read(&account),
        )?
        .await,
    )?;
    let result = store.get_ledger(&account).await;
    cx.check(matches!(result, Err(Error::CheckpointStore(_))), || {
        format!("a failed ledger retrieval returned {result:?}, not a CheckpointStore error (LedgerUnreadable makes attach discard a healthy ledger)")
    });
    let stored = ledger_bytes(&*store, &account).await?;
    cx.check(stored == bytes(&ledger("kept")), || {
        "the ledger changed after a failed retrieval".into()
    });
    Ok(())
}

/// Envelope bytes of `checkpoint` relabelled past the readable window.
fn unreadable_envelope(checkpoint: &Checkpoint) -> Vec<u8> {
    let mut raw = crate::cursor::encode_envelope(checkpoint);
    raw[4..8].copy_from_slice(&(crate::ENGINE_VERSION + 1).to_le_bytes());
    raw
}

async fn raw_change_row_unreadable(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let fence = claim(&*store, &account).await?;
    let (scope, cleared) = (folder("inbox"), folder("cleared"));
    let row = seed_change(
        &*store,
        &account,
        fence,
        &scope,
        b"readable",
        Some(chain_tag(8)),
    )
    .await?;
    let generation = change_lane(&*store, &account, &scope).await?.generation;
    let raw = unreadable_envelope(&Checkpoint::Change(row));
    setup(
        "corrupt_change_row",
        hook(
            Hook::CorruptChangeRow,
            cx.harness.corrupt_change_row(&account, &scope, raw.clone()),
        )?
        .await,
    )?;
    let read = store.read_change_lane(&account, &scope).await;
    cx.check(matches!(read, Err(Error::SchemaIncompatible)), || {
        format!(
            "read_change_lane of an unreadable change row returned {read:?}, not SchemaIncompatible"
        )
    });
    let meta = must(
        "read_change_metadata of an unreadable row",
        store.read_change_metadata(&account, &scope).await,
    )?;
    cx.check(
        meta == ChangeRowMetadata {
            generation,
            present: true,
            tag: Some(chain_tag(8)),
        },
        || format!("read_change_metadata of an unreadable row returned {meta:?}"),
    );
    let retired = must(
        "retire_lane Row of an unreadable row",
        store
            .retire_lane(
                &account,
                fence,
                &scope,
                PurgeLane::Change,
                RetireExpect::Row(chain_tag(8)),
            )
            .await,
    )?;
    cx.check(retired, || {
        "retire_lane Row could not retire an unreadable row by its tag".into()
    });
    let after = change_lane(&*store, &account, &scope).await?;
    cx.check(after.checkpoint.is_none(), || {
        "the unreadable row survived its retirement".into()
    });

    let other = seed_change(&*store, &account, fence, &cleared, b"readable", None).await?;
    setup(
        "corrupt_change_row",
        hook(
            Hook::CorruptChangeRow,
            cx.harness.corrupt_change_row(
                &account,
                &cleared,
                unreadable_envelope(&Checkpoint::Change(other)),
            ),
        )?
        .await,
    )?;
    must(
        "clear_account_checkpoints over an unreadable change row",
        store
            .clear_account_checkpoints(&account, fence, ledger("after-clear"))
            .await,
    )?;
    let after = change_lane(&*store, &account, &cleared).await?;
    cx.check(after.checkpoint.is_none(), || {
        "clear_account_checkpoints left an unreadable change row".into()
    });
    let stored = ledger_bytes(&*store, &account).await?;
    cx.check(stored == bytes(&ledger("after-clear")), || {
        "clear_account_checkpoints over an unreadable row did not write its ledger".into()
    });
    Ok(())
}

async fn raw_backfill_row_unreadable(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let fence = claim(&*store, &account).await?;
    let scope = folder("inbox");
    let change = seed_change(&*store, &account, fence, &scope, b"readable", Some(tag(2))).await?;
    let row = seed_backfill(&*store, &account, fence, &scope, b"page:0:10").await?;
    let before = change_lane(&*store, &account, &scope).await?;
    setup(
        "corrupt_backfill_rows",
        hook(
            Hook::CorruptBackfillRows,
            cx.harness.corrupt_backfill_rows(
                &account,
                &scope,
                unreadable_envelope(&Checkpoint::Backfill(row)),
            ),
        )?
        .await,
    )?;
    // The injected row must be unreadable to the backfill reader, or the
    // rest proves nothing about decode-free handling.
    let unreadable = store.read_backfill_lane(&account, &scope).await;
    if unreadable.is_ok() {
        return Err(Stop::Inconclusive {
            operation: "corrupt_backfill_rows".into(),
            error: Error::CheckpointStore(format!(
                "the backfill reader still reads the corrupted rows: {unreadable:?}"
            )),
        });
    }
    let read = must(
        "read_change_lane with an unreadable backfill row",
        store.read_change_lane(&account, &scope).await,
    )?;
    cx.check(
        read.checkpoint.as_ref() == Some(&change)
            && read.row_tag == Some(tag(2))
            && read.backfill_generation == before.backfill_generation,
        || format!("read_change_lane beside an unreadable backfill row returned {read:?}, expected {before:?}"),
    );
    let retired = must(
        "retire_lane Generation of an unreadable backfill lane",
        store
            .retire_lane(
                &account,
                fence,
                &scope,
                PurgeLane::Backfill,
                RetireExpect::Generation(before.backfill_generation),
            )
            .await,
    )?;
    cx.check(retired, || {
        "retire_lane Generation could not retire an unreadable backfill lane".into()
    });
    let lane = must(
        "read_backfill_lane after retiring the unreadable rows",
        store.read_backfill_lane(&account, &scope).await,
    )?;
    cx.check(lane.checkpoint.is_none(), || {
        "an unreadable backfill row survived its retirement".into()
    });
    cx.check(lane.generation != before.backfill_generation, || {
        "retiring an unreadable backfill lane left its generation unchanged".into()
    });
    Ok(())
}

async fn reopen_durability(cx: &mut Cx<'_>) -> Step {
    let store = cx.store();
    let account = fresh_account();
    let (scope, replaced, fresh) = (folder("inbox"), folder("replaced"), folder("fresh"));
    let f1 = claim(&*store, &account).await?;
    let f2 = claim(&*store, &account).await?;
    setup(
        "begin_scope_lineage (seed)",
        store
            .begin_scope_lineage(
                &account,
                f2,
                begin(&scope, lineage(4), true),
                ledger("seed"),
            )
            .await,
    )?;
    seed_change(
        &*store,
        &account,
        f2,
        &scope,
        b"durable",
        Some(chain_tag(9)),
    )
    .await?;
    seed_backfill(&*store, &account, f2, &scope, b"page:0:10").await?;
    let applied = op(f2, 5);
    seed_change(&*store, &account, f2, &replaced, b"first", None).await?;
    seed_change(&*store, &account, f2, &fresh, b"first", None).await?;
    setup(
        "invalidate_scope (seed)",
        store
            .invalidate_scope(
                &account,
                f2,
                applied,
                std::slice::from_ref(&replaced),
                &[PurgeLane::Change],
            )
            .await,
    )?;
    seed_change(&*store, &account, f2, &replaced, b"replacement", None).await?;
    setup(
        "put_ledger (seed)",
        store
            .put_ledger(&account, f2, obligated_ledger("durable", f2))
            .await,
    )?;
    let before = snapshot(&*store, &account, &scope).await?;
    let replaced_before = change_lane(&*store, &account, &replaced).await?;
    let fresh_before = change_lane(&*store, &account, &fresh).await?;
    drop(store);

    let store = cx.reopen().await?;
    let after = snapshot(&*store, &account, &scope).await?;
    cx.check(after == before, || {
        format!("state did not survive a reopen: {before:?} became {after:?}")
    });
    let stale = store.put_ledger(&account, f1, ledger("stale")).await;
    cx.check(is_fenced(&stale), || {
        format!("after a reopen, a write under a fence superseded before it returned {stale:?}")
    });
    must(
        "invalidate_scope (an applied op replayed after the reopen)",
        store
            .invalidate_scope(
                &account,
                f2,
                applied,
                std::slice::from_ref(&replaced),
                &[PurgeLane::Change],
            )
            .await,
    )?;
    let replaced_after = change_lane(&*store, &account, &replaced).await?;
    cx.check(replaced_after == replaced_before, || {
        "retirement-op history did not survive a reopen: a replayed op retired the replacement"
            .into()
    });
    must(
        "invalidate_scope (an older op never applied to this lane, after the reopen)",
        store
            .invalidate_scope(
                &account,
                f2,
                op(f1, 1),
                std::slice::from_ref(&fresh),
                &[PurgeLane::Change],
            )
            .await,
    )?;
    let fresh_after = change_lane(&*store, &account, &fresh).await?;
    cx.check(fresh_after.generation != fresh_before.generation, || {
        "after a reopen, an op new to a lane was skipped (history kept per account, not per lane, or ops born before the reopen refused)".into()
    });
    let f3 = claim(&*store, &account).await?;
    cx.check(f3.epoch() > f2.epoch(), || {
        format!(
            "the first claim after a reopen returned epoch {}, not above {}",
            f3.epoch(),
            f2.epoch()
        )
    });
    Ok(())
}

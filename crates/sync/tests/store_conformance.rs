//! The exported `CheckpointStore` conformance suite, run against the
//! in-memory store, against a wrapper that supports every hook, and against
//! deliberately broken stores to prove each check bites.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bifrost_sync::cursor::store::backfill_checkpoint_compacts;
use bifrost_sync::store_conformance::{self, Hook, Outcome, StoreHarness};
use bifrost_sync::{
    AttachmentFence, ChangeLaneRead, ChangeRowMetadata, CheckpointStore, CheckpointTransition,
    DebtLedger, Error, InMemoryCheckpointStore, LaneRead, LedgerFault, LineageBegin, PurgeLane,
    RetireExpect, RetirementOp, ScopeGenerations, ScopeLineage, decode_envelope, decode_ledger,
};
use bifrost_types::{AccountId, BackfillCheckpoint, ChangeCursor, Checkpoint, CursorScope};
use futures::future::BoxFuture;

type Fut<'a, T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>;

/// One contract violation a broken store commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Defect {
    None,
    /// Writes under any fence, as a store that reads the fence and never
    /// compares it.
    IgnoresFence,
    /// Selects the backfill row with the most items.
    SelectsByItemsDone,
    /// Keeps one retirement-op high-water per account, not per lane.
    AccountWideOpHistory,
    /// Never stores a change row's tag.
    DropsRowTag,
    /// Begins a lineage without comparing the expected generations.
    LineageBeginIgnoresGenerations,
    /// Begins a retaining lineage without comparing the expected row.
    LineageBeginIgnoresRow,
    /// Reports a failed ledger retrieval as an unreadable row.
    RetrievalFaultIsUnreadable,
    /// Decodes a change row before retiring it.
    RetireDecodes,
    /// Keeps lineages across an account clear.
    ClearKeepsLineage,
}

#[derive(Default)]
struct Overlay {
    raw_ledgers: HashMap<AccountId, Vec<u8>>,
    failing_ledger_reads: HashSet<AccountId>,
    raw_change: HashMap<(AccountId, CursorScope), Vec<u8>>,
    raw_backfill: HashMap<(AccountId, CursorScope), Vec<u8>>,
    latest_fence: HashMap<AccountId, AttachmentFence>,
    op_high_water: HashMap<AccountId, RetirementOp>,
    backfill_rows: HashMap<(AccountId, CursorScope), Vec<BackfillCheckpoint>>,
    kept_lineages: HashMap<(AccountId, CursorScope), ScopeLineage>,
}

/// The in-memory store, with raw-byte overlays for the suite's hooks and an
/// optional defect. The state is shared, so a reopen is a new handle over the
/// same "durable" state.
struct HookedStore {
    inner: Arc<InMemoryCheckpointStore>,
    overlay: Arc<Mutex<Overlay>>,
    defect: Defect,
}

impl HookedStore {
    fn new(defect: Defect) -> Self {
        Self {
            inner: Arc::new(InMemoryCheckpointStore::new()),
            overlay: Arc::new(Mutex::new(Overlay::default())),
            defect,
        }
    }

    /// A new handle over this handle's state.
    fn reopened(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            overlay: Arc::clone(&self.overlay),
            defect: self.defect,
        }
    }

    fn overlay(&self) -> std::sync::MutexGuard<'_, Overlay> {
        self.overlay.lock().unwrap()
    }

    fn fence(&self, account: &AccountId, fence: AttachmentFence) -> AttachmentFence {
        if self.defect == Defect::IgnoresFence {
            self.overlay()
                .latest_fence
                .get(account)
                .copied()
                .unwrap_or(fence)
        } else {
            fence
        }
    }

    fn forget(&self, account: &AccountId, scope: &CursorScope, lane: PurgeLane) {
        let mut overlay = self.overlay();
        let key = (account.clone(), scope.clone());
        match lane {
            PurgeLane::Change => {
                overlay.raw_change.remove(&key);
            }
            _ => {
                overlay.raw_backfill.remove(&key);
                overlay.backfill_rows.remove(&key);
            }
        }
    }
}

impl CheckpointStore for HookedStore {
    fn claim_attachment<'a>(&'a self, account: &'a AccountId) -> Fut<'a, AttachmentFence> {
        Box::pin(async move {
            let fence = self.inner.claim_attachment(account).await?;
            self.overlay().latest_fence.insert(account.clone(), fence);
            Ok(fence)
        })
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        mut transition: CheckpointTransition,
    ) -> Fut<'a, ()> {
        Box::pin(async move {
            if self.defect == Defect::DropsRowTag {
                transition.row_tag = None;
            }
            let written = transition.checkpoint.clone();
            self.inner
                .apply_transition(account, self.fence(account, fence), transition)
                .await?;
            let mut overlay = self.overlay();
            overlay.raw_ledgers.remove(account);
            match written {
                Checkpoint::Change(cursor) => {
                    overlay.raw_change.remove(&(account.clone(), cursor.scope));
                }
                Checkpoint::Backfill(row) => {
                    let key = (account.clone(), row.scope.clone());
                    overlay.raw_backfill.remove(&key);
                    let rows = overlay.backfill_rows.entry(key).or_default();
                    rows.retain(|stored| {
                        stored.partition != row.partition
                            && !backfill_checkpoint_compacts(&row, stored)
                    });
                    rows.push(row);
                }
                _ => {}
            }
            Ok(())
        })
    }

    fn invalidate_scope<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        op: RetirementOp,
        scopes: &'a [CursorScope],
        lanes: &'a [PurgeLane],
    ) -> Fut<'a, ()> {
        Box::pin(async move {
            if self.defect == Defect::AccountWideOpHistory {
                let mut overlay = self.overlay();
                if overlay
                    .op_high_water
                    .get(account)
                    .is_some_and(|applied| *applied >= op)
                {
                    return Ok(());
                }
                overlay.op_high_water.insert(account.clone(), op);
            }
            self.inner
                .invalidate_scope(account, self.fence(account, fence), op, scopes, lanes)
                .await?;
            for scope in scopes {
                for &lane in lanes {
                    self.forget(account, scope, lane);
                }
            }
            Ok(())
        })
    }

    fn read_change_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Fut<'a, ChangeLaneRead> {
        Box::pin(async move {
            let raw = self
                .overlay()
                .raw_change
                .get(&(account.clone(), scope.clone()))
                .cloned();
            if let Some(raw) = raw {
                decode_envelope(&raw)?;
            }
            self.inner.read_change_lane(account, scope).await
        })
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Fut<'a, LaneRead<BackfillCheckpoint>> {
        Box::pin(async move {
            let key = (account.clone(), scope.clone());
            let raw = self.overlay().raw_backfill.get(&key).cloned();
            if let Some(raw) = raw {
                decode_envelope(&raw)?;
            }
            let mut read = self.inner.read_backfill_lane(account, scope).await?;
            if self.defect == Defect::SelectsByItemsDone {
                read.checkpoint = self.overlay().backfill_rows.get(&key).and_then(|rows| {
                    rows.iter()
                        .max_by_key(|row| row.progress.items_done)
                        .cloned()
                });
            }
            Ok(read)
        })
    }

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Fut<'a, ()> {
        Box::pin(async move {
            self.inner
                .clear_account_checkpoints(account, self.fence(account, fence), ledger)
                .await?;
            let mut overlay = self.overlay();
            overlay.raw_ledgers.remove(account);
            overlay.raw_change.retain(|(aid, _), _| aid != account);
            overlay.raw_backfill.retain(|(aid, _), _| aid != account);
            overlay.backfill_rows.retain(|(aid, _), _| aid != account);
            if self.defect != Defect::ClearKeepsLineage {
                overlay.kept_lineages.retain(|(aid, _), _| aid != account);
            }
            Ok(())
        })
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Fut<'a, Option<ChangeCursor>> {
        Box::pin(async move { Ok(self.read_change_lane(account, scope).await?.checkpoint) })
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Fut<'a, ()> {
        Box::pin(async move {
            self.inner
                .put_ledger(account, self.fence(account, fence), ledger)
                .await?;
            self.overlay().raw_ledgers.remove(account);
            Ok(())
        })
    }

    fn get_ledger<'a>(&'a self, account: &'a AccountId) -> Fut<'a, DebtLedger> {
        Box::pin(async move {
            let (failing, raw) = {
                let mut overlay = self.overlay();
                (
                    overlay.failing_ledger_reads.remove(account),
                    overlay.raw_ledgers.get(account).cloned(),
                )
            };
            if failing {
                return Err(if self.defect == Defect::RetrievalFaultIsUnreadable {
                    Error::LedgerUnreadable(LedgerFault::Corrupt("read failed".into()))
                } else {
                    Error::CheckpointStore("injected retrieval fault".into())
                });
            }
            match raw {
                Some(raw) => decode_ledger(&raw),
                None => self.inner.get_ledger(account).await,
            }
        })
    }

    fn read_change_metadata<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Fut<'a, ChangeRowMetadata> {
        self.inner.read_change_metadata(account, scope)
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        scope: &'a CursorScope,
        lane: PurgeLane,
        expect: RetireExpect,
    ) -> Fut<'a, bool> {
        Box::pin(async move {
            if self.defect == Defect::RetireDecodes && lane == PurgeLane::Change {
                self.read_change_lane(account, scope).await?;
            }
            let retired = self
                .inner
                .retire_lane(account, self.fence(account, fence), scope, lane, expect)
                .await?;
            if retired {
                self.forget(account, scope, lane);
            }
            Ok(retired)
        })
    }

    fn get_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Fut<'a, Option<ScopeLineage>> {
        Box::pin(async move {
            let kept = self
                .overlay()
                .kept_lineages
                .get(&(account.clone(), scope.clone()))
                .cloned();
            match self.inner.get_scope_lineage(account, scope).await? {
                Some(lineage) => Ok(Some(lineage)),
                None if self.defect == Defect::ClearKeepsLineage => Ok(kept),
                None => Ok(None),
            }
        })
    }

    fn begin_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        mut begin: LineageBegin,
        ledger: DebtLedger,
    ) -> Fut<'a, ScopeGenerations> {
        Box::pin(async move {
            match self.defect {
                Defect::LineageBeginIgnoresGenerations => begin.expected_generations = None,
                Defect::LineageBeginIgnoresRow => begin.expected_change_row = None,
                _ => {}
            }
            let scope = begin.scope.clone();
            let lineage = begin.lineage.clone();
            let deletes = begin.delete_change_cursor;
            let generations = self
                .inner
                .begin_scope_lineage(account, self.fence(account, fence), begin, ledger)
                .await?;
            self.forget(account, &scope, PurgeLane::Backfill);
            if deletes {
                self.forget(account, &scope, PurgeLane::Change);
            }
            let mut overlay = self.overlay();
            overlay.raw_ledgers.remove(account);
            overlay
                .kept_lineages
                .insert((account.clone(), scope), lineage);
            Ok(generations)
        })
    }
}

/// A harness with every hook.
struct Hooked {
    store: Mutex<Arc<HookedStore>>,
    defect: Defect,
    /// Reopen onto empty state instead of the same state.
    forgetful_reopen: bool,
}

impl Hooked {
    fn new(defect: Defect) -> Self {
        Self {
            store: Mutex::new(Arc::new(HookedStore::new(defect))),
            defect,
            forgetful_reopen: false,
        }
    }

    fn current(&self) -> Arc<HookedStore> {
        Arc::clone(&self.store.lock().unwrap())
    }

    fn ready<'a>(edit: impl FnOnce() + Send + 'a) -> Option<BoxFuture<'a, Result<(), Error>>> {
        edit();
        Some(Box::pin(async { Ok(()) }))
    }
}

impl StoreHarness for Hooked {
    fn store(&self) -> Arc<dyn CheckpointStore> {
        self.current()
    }

    fn reopen(&self) -> Option<BoxFuture<'_, Result<Arc<dyn CheckpointStore>, Error>>> {
        let mut current = self.store.lock().unwrap();
        // Release the old handle and open a new one, as a restart would.
        *current = Arc::new(if self.forgetful_reopen {
            HookedStore::new(self.defect)
        } else {
            current.reopened()
        });
        let store: Arc<dyn CheckpointStore> = Arc::clone(&current) as Arc<dyn CheckpointStore>;
        drop(current);
        Some(Box::pin(async move { Ok(store) }))
    }

    fn write_raw_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        bytes: Vec<u8>,
    ) -> Option<BoxFuture<'a, Result<(), Error>>> {
        Self::ready(|| {
            self.current()
                .overlay()
                .raw_ledgers
                .insert(account.clone(), bytes);
        })
    }

    fn fail_next_ledger_read<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Option<BoxFuture<'a, Result<(), Error>>> {
        Self::ready(|| {
            self.current()
                .overlay()
                .failing_ledger_reads
                .insert(account.clone());
        })
    }

    fn corrupt_change_row<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
        bytes: Vec<u8>,
    ) -> Option<BoxFuture<'a, Result<(), Error>>> {
        Self::ready(|| {
            self.current()
                .overlay()
                .raw_change
                .insert((account.clone(), scope.clone()), bytes);
        })
    }

    fn corrupt_backfill_rows<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
        bytes: Vec<u8>,
    ) -> Option<BoxFuture<'a, Result<(), Error>>> {
        Self::ready(|| {
            self.current()
                .overlay()
                .raw_backfill
                .insert((account.clone(), scope.clone()), bytes);
        })
    }
}

/// The in-memory store alone: no hooks.
struct Plain(Arc<InMemoryCheckpointStore>);

impl StoreHarness for Plain {
    fn store(&self) -> Arc<dyn CheckpointStore> {
        Arc::clone(&self.0) as Arc<dyn CheckpointStore>
    }
}

#[tokio::test]
async fn the_in_memory_store_conforms_and_skips_only_hooked_checks() {
    let report = store_conformance::run(&Plain(Arc::new(InMemoryCheckpointStore::new()))).await;
    report.assert_conforms();
    let skipped: Vec<Hook> = report.skipped().into_iter().map(|(_, hook)| hook).collect();
    assert_eq!(
        skipped,
        [
            Hook::WriteRawLedger,
            Hook::WriteRawLedger,
            Hook::FailNextLedgerRead,
            Hook::CorruptChangeRow,
            Hook::CorruptBackfillRows,
            Hook::Reopen,
        ]
    );
}

#[tokio::test]
async fn a_store_with_every_hook_conforms_with_no_check_skipped() {
    let report = store_conformance::run(&Hooked::new(Defect::None)).await;
    report.assert_conforms();
    assert!(report.skipped().is_empty(), "{report}");
    assert_eq!(report.results.len(), store_conformance::CHECKS.len());
}

#[tokio::test]
async fn a_single_conformance_check_runs_by_id() {
    let outcome =
        store_conformance::run_check(&Hooked::new(Defect::None), "backfill.selection").await;
    assert!(matches!(outcome, Some(Outcome::Passed)), "{outcome:?}");
    assert!(
        store_conformance::run_check(&Hooked::new(Defect::None), "no.such.check")
            .await
            .is_none()
    );
}

/// Each broken store fails the check that names its defect.
#[tokio::test]
async fn every_defect_fails_its_conformance_check() {
    let cases = [
        (Defect::IgnoresFence, "fence.stale_writes_refused"),
        (Defect::SelectsByItemsDone, "backfill.selection"),
        (Defect::AccountWideOpHistory, "invalidate.op_history"),
        (Defect::DropsRowTag, "transition.change"),
        (Defect::LineageBeginIgnoresGenerations, "lineage.begin"),
        (Defect::LineageBeginIgnoresRow, "lineage.begin"),
        (
            Defect::RetrievalFaultIsUnreadable,
            "raw.ledger_retrieval_fault",
        ),
        (Defect::RetireDecodes, "raw.change_row_unreadable"),
        (Defect::ClearKeepsLineage, "clear.account"),
    ];
    for (defect, id) in cases {
        let report = store_conformance::run(&Hooked::new(defect)).await;
        assert!(
            matches!(report.outcome(id), Some(Outcome::Failed(_))),
            "{defect:?} should fail {id}:\n{report}"
        );
        assert!(!report.conforms());
    }
}

#[tokio::test]
async fn a_reopen_that_loses_state_fails_conformance() {
    let mut harness = Hooked::new(Defect::None);
    harness.forgetful_reopen = true;
    let outcome = store_conformance::run_check(&harness, "reopen.durability").await;
    assert!(matches!(outcome, Some(Outcome::Failed(_))), "{outcome:?}");
}

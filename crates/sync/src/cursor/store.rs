//! `CheckpointStore` trait and in-memory reference implementation.
//!
//! The engine's only persistence contract. Consumers wire their own backing
//! store; the engine never assumes sled / sqlite / rocksdb / anything specific.
//! The in-memory backend is for tests and for consumers happy to lose state on
//! process restart.
//!
//! Four kinds of stored object:
//! - `ChangeCursor` per `(account, scope)`.
//! - `BackfillCheckpoint` per `(account, scope, partition)`.
//! - One `DebtLedger` per account: what enumeration coverage was PROVED, what
//!   is still owed, and what an operator has decided about it.
//! - `ScopeLineage` per `(account, scope)` whose provider has identity
//!   generations: the generation the engine last began announcing, see
//!   [`crate::cursor::lineage`].
//!
//! Backfill partitions are addressed by their opaque `Partition` bytes so
//! resume can pick up inside a partition rather than at the start.
//!
//! # The atomicity contract
//!
//! A checkpoint and the ledger state it implies are ONE logical write. They
//! cannot be two store calls, and no ordering of two independent writes is
//! crash-safe:
//!
//! - checkpoint first loses the debt: the cursor advances past objects nothing
//!   recorded, and the changes stream only reports what happens NEXT, so those
//!   objects are permanently invisible;
//! - ledger first records debt for progress that never committed.
//!
//! That is why [`CheckpointStore::apply_transition`] is the only operation that
//! advances a checkpoint, and it takes the ledger with it. The account-wide
//! reset, [`CheckpointStore::clear_account_checkpoints`], is atomic in the same
//! way: the rows go and the ledger is written in one operation. A backend may
//! spread the state across several tables - the representation is
//! backend-owned, the atomicity is not.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bifrost_types::{
    AccountId, BackfillCheckpoint, ChangeCursor, Checkpoint, CursorScope, Partition,
};

use crate::cursor::ledger::DebtLedger;
use crate::cursor::lineage::ScopeLineage;
use crate::error::Error;

/// One durable checkpoint advance, together with the ledger state that becomes
/// true at the same instant.
///
/// The ledger is a whole-account snapshot rather than a delta. The single
/// writer owns the authoritative copy and hands down what it should now be, so
/// a backend never has to replay transitions or reason about ordering to
/// reconstruct it.
#[derive(Debug, Clone)]
pub struct CheckpointTransition {
    pub checkpoint: Checkpoint,
    pub ledger: DebtLedger,
}

/// Persistence contract.
///
/// All methods are async because real persistence backends are IO-bound. The
/// in-memory impl returns ready futures.
///
/// Scope indexes must use decoded scope identity. Historical calendar Event
/// tag 3 decodes to CalendarEvent (canonical tag 6); raw-byte indexes must
/// migrate those keys or admit both encodings on lookup. Preserve checkpoint
/// progress and ledger debt if historical rows exist under both tags.
///
/// Backfill resume selection MUST use [`backfill_checkpoint_is_later`].
/// Selecting the greatest `items_done` is a contract violation: item counts
/// are per-partition honest counts, so a completion can tie or fall below a
/// page row's count and a sparse later window below a dense earlier one. The
/// helper uses a count only to break a tie between rows at the same resume
/// position. Use it for maintained indexes as well as scans; do not reproduce
/// an ordering from item counts.
pub trait CheckpointStore: Send + Sync {
    /// Persist a checkpoint advance and the account's ledger, atomically.
    ///
    /// The whole transition lands or none of it does. Partial persistence is a
    /// contract violation, not a degraded mode.
    /// For a backfill transition, remove rows selected by
    /// [`backfill_checkpoint_compacts`] for this account in the same write.
    /// This bounds unfinished time-window history and retires partition rows
    /// when completion lands, without changing the supplied debt ledger.
    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        transition: CheckpointTransition,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

    /// Drop every change cursor and every backfill checkpoint stored for
    /// `account` - every scope, completion markers included - and persist
    /// `ledger` as the account's debt ledger, as ONE atomic operation.
    ///
    /// Used by the engine's `SchemaIncompatible` recovery and by attach when it
    /// meets a row it cannot read. A schema bump means the ids the consumer
    /// holds were minted under an encoding the protocol has disowned, and any
    /// surviving completion marker - including one of a scope the engine does
    /// not currently track - makes the next establishment of that scope skip
    /// the inventory walk that re-mints them. There is deliberately no default
    /// body: the trait has no enumeration, so any default would leave exactly
    /// those rows behind.
    ///
    /// Atomic, like `apply_transition`: either every row is gone and the
    /// ledger is written, or nothing changed. Rows of other accounts are
    /// untouched. The ledger passed in is the account's existing ledger with
    /// retired debt folded in, never an empty one: a reset proves no coverage.
    ///
    /// What an implementation needs: one transaction spanning the account's
    /// change cursors, its backfill rows and its ledger, plus a way to address
    /// every row of one account (a key prefix or an account column) without the
    /// engine naming the scopes.
    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

    /// Read the latest change cursor for `(account, scope)` if any.
    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>>;

    /// Read the latest backfill checkpoint for `(account, scope)`.
    /// Select using [`backfill_checkpoint_is_later`], the engine-owned resume
    /// policy. A proven completion wins independently of item counts; then a
    /// page row over any other row, page rows by their resume position (a
    /// closed window's end, an open window's start, 0 unmarked), and only then
    /// item count, page end and raw bytes. The order is total, so the winner
    /// does not depend on the order rows are scanned in.
    /// Implementations must call this helper, including when updating an index.
    /// [`Self::apply_transition`] also compacts redundant rows using
    /// [`backfill_checkpoint_compacts`].
    ///
    /// The default `InMemoryCheckpointStore` implementation scans every
    /// backfill entry per call (O(n) on total partitions per account).
    /// Production backends backing onto a real store should maintain a
    /// per-`(account, scope)` "latest" index for constant-time reads; the trait
    /// does not require it because the engine calls this infrequently (resume
    /// path, observability), not on the hot path.
    fn get_backfill<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<BackfillCheckpoint>, Error>> + Send + 'a>>;

    /// Persist the account's debt ledger with no checkpoint advance.
    ///
    /// For the two durable mutations that genuinely have no cursor to ride: a
    /// barrier incident (nothing advanced, by definition) and an operator
    /// decision. Everything that DOES advance a cursor must use
    /// [`Self::apply_transition`] instead, so the two land together.
    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

    /// Read the account's debt ledger.
    ///
    /// This is how open debt is ENUMERATED. `get_backfill` deliberately cannot
    /// serve that: it returns one selected row, so even with per-partition
    /// coverage stored correctly, nothing could list what a scope still owes
    /// across all its partitions.
    fn get_ledger<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn Future<Output = Result<DebtLedger, Error>> + Send + 'a>>;

    /// Convenience: persist a change cursor that makes no coverage claim.
    ///
    /// DO NOT OVERRIDE. It reads the ledger and writes it back unchanged, so
    /// "this write says nothing about coverage" means the debt survives - it
    /// emphatically does not mean coverage is complete. An earlier revision had
    /// a convenience of this shape that stamped `Complete` on every write, and
    /// that is precisely how a durable record ends up certifying coverage
    /// nothing proved.
    ///
    /// Not atomic in the strict sense - it is two store calls - but it does not
    /// need to be: the ledger it writes back is the one it just read, so a
    /// crash between them loses nothing. Anything that CHANGES the ledger must
    /// use [`Self::apply_transition`].
    fn put_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        cursor: ChangeCursor,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let ledger = self.get_ledger(account).await?;
            self.apply_transition(
                account,
                CheckpointTransition {
                    checkpoint: Checkpoint::Change(cursor),
                    ledger,
                },
            )
            .await
        })
    }

    /// Convenience: persist a backfill checkpoint that makes no coverage claim.
    ///
    /// DO NOT OVERRIDE. Same contract as [`Self::put_change_cursor`].
    fn put_backfill<'a>(
        &'a self,
        account: &'a AccountId,
        checkpoint: BackfillCheckpoint,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let ledger = self.get_ledger(account).await?;
            self.apply_transition(
                account,
                CheckpointTransition {
                    checkpoint: Checkpoint::Backfill(checkpoint),
                    ledger,
                },
            )
            .await
        })
    }

    /// Drop the change cursor for `(account, scope)`. Used by the engine's
    /// `EngineDirective::RestartScope` recovery path so the next attach / poll
    /// re-establishes via inventory. This is required because a no-op delete
    /// silently preserves the stale durable cursor and makes restart-scope
    /// recovery ineffective.
    ///
    /// Deliberately does NOT touch the ledger: a cursor invalidation is not
    /// proof that anything the scope owed was found.
    fn delete_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

    /// Drop every backfill checkpoint for `(account, scope)`, the durable
    /// completion marker included. Used by the engine's scope-deletion reset (a
    /// marker surviving into a folder recreated under the same id would skip
    /// its cold-start walk) and by the discard that follows a walk which lost
    /// pages, so a no-op here silently keeps rows the engine relies on being
    /// gone. Routine `RestartScope` and `DisableScope` recovery deliberately do
    /// NOT call this: re-walking a completed backfill after every cursor
    /// invalidation would re-hydrate the whole scope for no reason. Schema
    /// recovery uses [`CheckpointStore::clear_account_checkpoints`] instead.
    fn delete_backfill<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

    /// Read the scope's lineage: which identity generation the engine last
    /// began announcing for it, and that lineage's id. `None` when the scope
    /// never had one (every scope of a provider without identity generations).
    /// See [`crate::cursor::lineage`].
    fn get_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ScopeLineage>, Error>> + Send + 'a>>;

    /// Begin a new lineage for `begin.scope`, as ONE atomic operation: store
    /// `begin.lineage` as the scope's lineage (replacing any previous one),
    /// persist `ledger` as the account's debt ledger, delete every backfill
    /// checkpoint of the scope (the completion marker included) and, when
    /// `begin.delete_change_cursor`, delete the scope's change cursor.
    ///
    /// The engine calls this before the first publication that announces a
    /// generation the scope's lineage does not already name, so every row the
    /// store keeps for the scope belongs to the current lineage. Atomic like
    /// [`Self::apply_transition`]: a crash between the lineage write and the
    /// deletes would leave a cursor of the old generation beside a lineage of
    /// the new one, and a later return to the old generation would adopt it.
    /// Rows of other scopes and accounts are untouched; the engine assumes one
    /// attached engine per account and store.
    fn begin_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        begin: LineageBegin,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
}

/// Implement [`CheckpointStore::get_scope_lineage`] and
/// [`CheckpointStore::begin_scope_lineage`] by delegating to the store held in
/// field `$inner`, for a store that wraps another (instrumentation, fault
/// injection) without changing lineage behaviour. Use inside the `impl`.
#[macro_export]
macro_rules! delegate_scope_lineage {
    ($inner:ident) => {
        fn get_scope_lineage<'a>(
            &'a self,
            account: &'a ::bifrost_types::AccountId,
            scope: &'a ::bifrost_types::CursorScope,
        ) -> ::std::pin::Pin<
            Box<
                dyn ::std::future::Future<
                        Output = ::std::result::Result<
                            ::std::option::Option<$crate::cursor::ScopeLineage>,
                            $crate::error::Error,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            #[allow(unused_imports)]
            use $crate::cursor::CheckpointStore as _;
            self.$inner.get_scope_lineage(account, scope)
        }

        fn begin_scope_lineage<'a>(
            &'a self,
            account: &'a ::bifrost_types::AccountId,
            begin: $crate::cursor::LineageBegin,
            ledger: $crate::cursor::DebtLedger,
        ) -> ::std::pin::Pin<
            Box<
                dyn ::std::future::Future<Output = ::std::result::Result<(), $crate::error::Error>>
                    + Send
                    + 'a,
            >,
        > {
            #[allow(unused_imports)]
            use $crate::cursor::CheckpointStore as _;
            self.$inner.begin_scope_lineage(account, begin, ledger)
        }
    };
}

/// One lineage begin: see [`CheckpointStore::begin_scope_lineage`].
#[derive(Debug, Clone)]
pub struct LineageBegin {
    pub scope: CursorScope,
    pub lineage: ScopeLineage,
    pub delete_change_cursor: bool,
}

/// Engine-side erased handle type. The slot holds `Arc<dyn CheckpointStore>`
/// cloned across tasks.
pub type DynCheckpointStore = dyn CheckpointStore;

/// In-memory reference implementation. Keyed by `(AccountId, CursorScope)` for
/// change cursors and by `(AccountId, CursorScope, Partition)` for backfill
/// checkpoints.
#[derive(Debug, Default)]
pub struct InMemoryCheckpointStore {
    inner: Mutex<Inner>,
}

#[derive(Debug, Default)]
struct Inner {
    change: HashMap<(AccountId, CursorScope), ChangeCursor>,
    backfill: HashMap<(AccountId, CursorScope, Partition), BackfillCheckpoint>,
    ledgers: HashMap<AccountId, DebtLedger>,
    lineages: HashMap<(AccountId, CursorScope), ScopeLineage>,
}

impl InMemoryCheckpointStore {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Wrap in an `Arc` for the engine. Convenience over
    /// `Arc::new(InMemoryCheckpointStore::new())`.
    #[must_use]
    pub fn arc() -> Arc<dyn CheckpointStore> {
        Arc::new(Self::new())
    }
}

impl CheckpointStore for InMemoryCheckpointStore {
    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let mut guard = self.inner.lock().expect("poisoned");
            guard.change.retain(|(aid, _), _| aid != account);
            guard.backfill.retain(|(aid, _, _), _| aid != account);
            guard.lineages.retain(|(aid, _), _| aid != account);
            guard.ledgers.insert(account.clone(), ledger);
            Ok(())
        })
    }

    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        transition: CheckpointTransition,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        let account = account.clone();
        Box::pin(async move {
            // One lock, one critical section: checkpoint and ledger cannot land
            // apart. A backend spreading them over tables owes the same
            // guarantee through a transaction.
            let mut guard = self.inner.lock().expect("poisoned");
            match transition.checkpoint {
                Checkpoint::Change(cursor) => {
                    guard
                        .change
                        .insert((account.clone(), cursor.scope.clone()), cursor);
                }
                Checkpoint::Backfill(checkpoint) => {
                    guard.backfill.retain(|(aid, _, _), stored| {
                        aid != &account || !backfill_checkpoint_compacts(&checkpoint, stored)
                    });
                    let key = (
                        account.clone(),
                        checkpoint.scope.clone(),
                        checkpoint.partition.clone(),
                    );
                    guard.backfill.insert(key, checkpoint);
                }
                _ => {
                    return Err(Error::CheckpointStore(
                        "unknown checkpoint variant in transition".into(),
                    ));
                }
            }
            guard.ledgers.insert(account, transition.ledger);
            Ok(())
        })
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>> {
        let account = account.clone();
        let scope = scope.clone();
        Box::pin(async move {
            let guard = self.inner.lock().expect("poisoned");
            Ok(guard.change.get(&(account, scope)).cloned())
        })
    }

    fn get_backfill<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<BackfillCheckpoint>, Error>> + Send + 'a>> {
        let account = account.clone();
        let scope = scope.clone();
        Box::pin(async move {
            let guard = self.inner.lock().expect("poisoned");
            let mut latest: Option<BackfillCheckpoint> = None;
            for ((aid, s, _p), ck) in &guard.backfill {
                if aid == &account && s == &scope {
                    let beats_current = match &latest {
                        None => true,
                        Some(existing) => backfill_checkpoint_is_later(ck, existing),
                    };
                    if beats_current {
                        latest = Some(ck.clone());
                    }
                }
            }
            Ok(latest)
        })
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        let account = account.clone();
        Box::pin(async move {
            let mut guard = self.inner.lock().expect("poisoned");
            guard.ledgers.insert(account, ledger);
            Ok(())
        })
    }

    fn get_ledger<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn Future<Output = Result<DebtLedger, Error>> + Send + 'a>> {
        let account = account.clone();
        Box::pin(async move {
            let guard = self.inner.lock().expect("poisoned");
            Ok(guard.ledgers.get(&account).cloned().unwrap_or_default())
        })
    }

    fn delete_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        let account = account.clone();
        let scope = scope.clone();
        Box::pin(async move {
            let mut guard = self.inner.lock().expect("poisoned");
            guard.change.remove(&(account, scope));
            Ok(())
        })
    }

    fn delete_backfill<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        let account = account.clone();
        let scope = scope.clone();
        Box::pin(async move {
            let mut guard = self.inner.lock().expect("poisoned");
            guard
                .backfill
                .retain(|(aid, s, _), _| !(aid == &account && s == &scope));
            Ok(())
        })
    }

    fn get_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ScopeLineage>, Error>> + Send + 'a>> {
        Box::pin(async move {
            let guard = self.inner.lock().expect("poisoned");
            Ok(guard
                .lineages
                .get(&(account.clone(), scope.clone()))
                .cloned())
        })
    }

    fn begin_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        begin: LineageBegin,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            // One lock, one critical section, as `apply_transition`.
            let mut guard = self.inner.lock().expect("poisoned");
            guard
                .backfill
                .retain(|(aid, s, _), _| !(aid == account && s == &begin.scope));
            if begin.delete_change_cursor {
                guard.change.remove(&(account.clone(), begin.scope.clone()));
            }
            guard
                .lineages
                .insert((account.clone(), begin.scope), begin.lineage);
            guard.ledgers.insert(account.clone(), ledger);
            Ok(())
        })
    }
}

/// Whether writing `candidate` may remove `stored` from the SAME account.
/// Apply this compaction atomically with the checkpoint and ledger write.
///
/// A proven completion replaces every row of its scope. Time-window rows can
/// replace one another even before completion: fixed plans always replay every
/// partition on restart, so those rows carry no positional resume evidence.
/// Keeping one bounds storage across interrupted walks with fresh absolute
/// bounds. Enterprise users expect interrupted sync to retry without growing
/// its checkpoint history forever. This is row retention only: debt remains in
/// the supplied ledger, and a late time acknowledgement cannot erase completion
/// or a positional page checkpoint. Time compaction retains unknown key kinds.
#[must_use]
pub fn backfill_checkpoint_compacts(
    candidate: &BackfillCheckpoint,
    stored: &BackfillCheckpoint,
) -> bool {
    use crate::backfill::partitioner::BackfillKey;
    if candidate.scope != stored.scope {
        return false;
    }
    let candidate_key = BackfillKey::decode(&candidate.partition);
    candidate_key.proves_completion(candidate.progress.items_done)
        || matches!(candidate_key, BackfillKey::Time { .. })
            && matches!(
                BackfillKey::decode(&stored.partition),
                BackfillKey::Time { .. }
            )
}

/// Compare durable resume rows without duplicating engine key policy in stores.
#[must_use]
pub fn backfill_checkpoint_is_later(
    candidate: &BackfillCheckpoint,
    current: &BackfillCheckpoint,
) -> bool {
    // A completed walk must stay complete even if an older partition saw more
    // mail. Enterprise users expect completion to survive shrinking folders.
    // Because completion outranks every partition row, each path that must
    // re-walk a scope deletes its marker first: a provider-deleted scope
    // (`reset_scope_for_deletion` -> `delete_backfill`) and schema recovery
    // (`clear_account_checkpoints`). A routine restart or a disable keeps the
    // marker on purpose, so ordinary recovery does not re-walk history.
    //
    // After completion, a page row outranks every other partition row, and two
    // page rows are ordered by where an open-ended walk would RESUME from them
    // (`open_pages_resume`: a closed window at its end, an open one at its
    // start, an unmarked one at 0) before their item counts. `items_done` is the
    // runner's count for one partition, not a scope-wide position, so ordering
    // by it first kept a dense earlier window over a sparse later one and
    // re-walked the gap: rework, never a skip, but the furthest position the
    // consumer durably reached is the one an Outlook user expects sync to
    // continue from. Only an open-ended page walk reads a page row back; a fixed
    // plan reads only completion, and a non-page row resumes a page walk from 0
    // anyway, so promoting page rows loses nothing. Rows past a known hole do
    // not survive to be chosen: a walk that lost a page has its rows discarded.
    //
    // One sort key compared lexicographically, so the order is total and
    // transitive whatever mix of row kinds a store retains: a store reducing its
    // rows in any order picks the same winner.
    sort_key(candidate) > sort_key(current)
}

/// The resume-selection order [`backfill_checkpoint_is_later`] compares.
fn sort_key(ck: &BackfillCheckpoint) -> (bool, bool, u32, u64, u32, &[u8]) {
    use crate::backfill::partitioner::{BackfillKey, WindowMark};
    let complete = BackfillKey::decode(&ck.partition).proves_completion(ck.progress.items_done);
    let page = crate::backfill::partitioner::parse_page_partition(&ck.partition);
    let resume = page.map_or(0, |(from, to)| {
        match WindowMark::of(ck.progress_marker.as_ref()) {
            WindowMark::Closed => to,
            WindowMark::Open => from,
            WindowMark::Unmarked => 0,
        }
    });
    (
        complete,
        page.is_some(),
        resume,
        ck.progress.items_done,
        page.map_or(0, |(_, to)| to),
        &ck.partition.0,
    )
}

#[cfg(test)]
mod resume_tests {
    use super::*;
    use bifrost_types::BackfillProgress;

    fn row(key: &[u8], count: u64) -> BackfillCheckpoint {
        BackfillCheckpoint {
            scope: CursorScope::Account,
            partition: Partition(key.to_vec()),
            progress_marker: None,
            progress: BackfillProgress {
                items_done: count,
                items_estimated: None,
            },
            envelope_version: bifrost_types::TraitEnvelopeVersion::new(
                crate::cursor::ENGINE_VERSION,
            ),
        }
    }

    fn marked(key: &[u8], count: u64, closed: bool) -> BackfillCheckpoint {
        let mut ck = row(key, count);
        ck.progress_marker = Some(crate::backfill::partitioner::WindowMark::marker(closed));
        ck
    }

    /// A sparse later closed window resumes further than a dense earlier one;
    /// the per-partition count must not pull resume back to the earlier window.
    ///
    /// Ablation: ordering by `items_done` before the resume position selects
    /// `page:0:10` and the walk resumes at 10.
    #[test]
    fn a_sparse_later_window_outranks_a_dense_earlier_one() {
        let dense = marked(b"page:0:10", 10, true);
        let sparse = marked(b"page:10:20", 3, true);
        assert!(backfill_checkpoint_is_later(&sparse, &dense));
        assert!(!backfill_checkpoint_is_later(&dense, &sparse));
        // An open later window resumes at its start, 10: tied with the closed
        // earlier window's end, and the count breaks the tie.
        let open = marked(b"page:10:20", 3, false);
        assert!(backfill_checkpoint_is_later(&dense, &open));
        // An unmarked row resumes at 0, below any marked one.
        let unmarked = row(b"page:50:60", 100);
        assert!(backfill_checkpoint_is_later(&sparse, &unmarked));
    }

    /// Page rows and other partition rows of one scope order transitively, so
    /// a store reducing them in any order picks one winner.
    #[test]
    fn mixed_row_kinds_order_transitively() {
        let rows = [
            marked(b"page:0:10", 10, true),
            marked(b"page:10:20", 3, true),
            row(b"time:1:2", 6),
            row(b"uid:1:1:100", 50),
        ];
        for a in &rows {
            for b in &rows {
                for c in &rows {
                    if backfill_checkpoint_is_later(a, b) && backfill_checkpoint_is_later(b, c) {
                        assert!(backfill_checkpoint_is_later(a, c));
                    }
                }
            }
        }
        let winner = rows
            .iter()
            .reduce(|best, next| {
                if backfill_checkpoint_is_later(next, best) {
                    next
                } else {
                    best
                }
            })
            .unwrap();
        assert_eq!(winner.partition.0, b"page:10:20");
    }

    #[tokio::test]
    async fn unfinished_time_walks_compact_rows_across_planning_instants() {
        let store = InMemoryCheckpointStore::new();
        let account = AccountId("time-history".into());
        let other = AccountId("other-account".into());
        let mut sibling = row(b"time:1:2", 7);
        sibling.scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        store.put_backfill(&account, sibling.clone()).await.unwrap();
        store
            .put_backfill(&other, row(b"time:1:2", 9))
            .await
            .unwrap();

        // Each attach plans fresh absolute bounds, and each interrupted fixed
        // walk must replay every partition. None of these rows can resume it.
        for instant in 10..14 {
            for key in [
                format!("time::{}", instant - 1),
                format!("time:{}:{instant}", instant - 1),
            ] {
                store
                    .put_backfill(&account, row(key.as_bytes(), 1))
                    .await
                    .unwrap();
            }
            let guard = store.inner.lock().unwrap();
            assert_eq!(
                guard.backfill.len(),
                3,
                "one time row plus two isolated rows"
            );
        }
        assert_eq!(
            store.get_backfill(&account, &sibling.scope).await.unwrap(),
            Some(sibling)
        );
        assert_eq!(
            store
                .get_backfill(&other, &CursorScope::Account)
                .await
                .unwrap(),
            Some(row(b"time:1:2", 9))
        );

        // A later time acknowledgement must preserve durable completion.
        store
            .put_backfill(&account, row(b"complete:v2", 0))
            .await
            .unwrap();
        store
            .put_backfill(&account, row(b"time:20:30", 100))
            .await
            .unwrap();
        assert_eq!(
            store
                .get_backfill(&account, &CursorScope::Account)
                .await
                .unwrap(),
            Some(row(b"complete:v2", 0))
        );
        assert_eq!(store.inner.lock().unwrap().backfill.len(), 4);
    }

    /// A lineage begin replaces the lineage and removes the scope's backfill
    /// rows (and, when asked, its change cursor) in the same operation, and
    /// touches no other scope. G -> H -> G leaves no G-era row behind: the
    /// second G lineage is a new id over an empty scope.
    #[tokio::test]
    async fn a_lineage_begin_purges_the_scope_rows_and_nothing_else() {
        use crate::cursor::lineage::{LineageId, ScopeLineage};
        let store = InMemoryCheckpointStore::new();
        let account = AccountId("lineage".into());
        let scope = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
        let sibling = CursorScope::Folder(bifrost_types::FolderId("sent".into()));
        let cursor = |scope: &CursorScope| crate::test_common::cursor_for(scope, b"g100");
        let mut completion = row(b"complete:v2", 3);
        completion.scope = scope.clone();
        let mut sibling_row = row(b"complete:v2", 3);
        sibling_row.scope = sibling.clone();
        for checkpoint in [
            Checkpoint::Change(cursor(&scope)),
            Checkpoint::Change(cursor(&sibling)),
            Checkpoint::Backfill(completion),
            Checkpoint::Backfill(sibling_row.clone()),
        ] {
            store
                .apply_transition(
                    &account,
                    CheckpointTransition {
                        checkpoint,
                        ledger: DebtLedger::default(),
                    },
                )
                .await
                .unwrap();
        }
        let lineage = |n: u8| ScopeLineage {
            id: LineageId::mint(),
            generation: bifrost_types::IdentityGeneration(vec![n]),
        };
        let g = lineage(1);
        // Bootstrap keeps the cursor and purges the unprovable rows.
        store
            .begin_scope_lineage(
                &account,
                LineageBegin {
                    scope: scope.clone(),
                    lineage: g.clone(),
                    delete_change_cursor: false,
                },
                DebtLedger::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            store.get_scope_lineage(&account, &scope).await.unwrap(),
            Some(g.clone())
        );
        assert!(
            store
                .get_change_cursor(&account, &scope)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            store
                .get_backfill(&account, &scope)
                .await
                .unwrap()
                .is_none()
        );
        // G -> H -> G: each begin drops the cursor, and the returning G is a
        // different lineage.
        for next in [lineage(2), lineage(1)] {
            store
                .begin_scope_lineage(
                    &account,
                    LineageBegin {
                        scope: scope.clone(),
                        lineage: next.clone(),
                        delete_change_cursor: true,
                    },
                    DebtLedger::default(),
                )
                .await
                .unwrap();
            assert_eq!(
                store.get_scope_lineage(&account, &scope).await.unwrap(),
                Some(next)
            );
            assert!(
                store
                    .get_change_cursor(&account, &scope)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert_ne!(
            store.get_scope_lineage(&account, &scope).await.unwrap(),
            Some(g)
        );
        // The sibling is untouched.
        assert!(
            store
                .get_change_cursor(&account, &sibling)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            store.get_backfill(&account, &sibling).await.unwrap(),
            Some(sibling_row)
        );
        assert!(
            store
                .get_scope_lineage(&account, &sibling)
                .await
                .unwrap()
                .is_none()
        );
        // An account clear forgets every lineage.
        store
            .clear_account_checkpoints(&account, DebtLedger::default())
            .await
            .unwrap();
        assert!(
            store
                .get_scope_lineage(&account, &scope)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn compaction_preserves_positional_unknown_and_ambiguous_completion_rows() {
        let time = row(b"time::123", 1);
        for key in [
            b"page:0:10".as_slice(),
            b"uid:1:1:11",
            b"future:opaque",
            b"complete",
            b"complete:v2",
        ] {
            assert!(!backfill_checkpoint_compacts(&time, &row(key, 1)));
            assert_eq!(
                backfill_checkpoint_compacts(&row(key, 1), &time),
                key == b"complete:v2",
            );
        }
        assert!(backfill_checkpoint_compacts(&row(b"complete:v2", 0), &time));
        assert!(backfill_checkpoint_compacts(&row(b"complete", 2), &time));
        let mut sibling = time.clone();
        sibling.scope = CursorScope::Type(bifrost_types::ObjectType::Email);
        assert!(!backfill_checkpoint_compacts(&time, &sibling));
        assert!(!backfill_checkpoint_compacts(
            &row(b"complete:v2", 0),
            &sibling
        ));
    }

    #[test]
    fn completion_beats_stale_large_partitions() {
        let old = row(b"page:0:500", 500);
        let complete = row(b"complete:v2", 0);
        assert!(backfill_checkpoint_is_later(&complete, &old));
        assert!(!backfill_checkpoint_is_later(&old, &complete));
        assert!(backfill_checkpoint_is_later(&row(b"complete", 2), &old));
        assert!(!backfill_checkpoint_is_later(&row(b"complete", 1), &old));
        assert!(backfill_checkpoint_is_later(
            &row(b"page:500:1000", 500),
            &old
        ));
    }
}

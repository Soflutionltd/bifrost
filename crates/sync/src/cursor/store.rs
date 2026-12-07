//! `CheckpointStore` trait and in-memory reference implementation.
//!
//! The engine's only persistence contract. Consumers wire their own backing
//! store; the engine never assumes sled / sqlite / rocksdb / anything specific.
//! The in-memory backend is for tests and for consumers happy to lose state on
//! process restart. [`crate::store_conformance`] checks any implementation
//! against this contract.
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
//!
//! # The attachment fence
//!
//! Every mutating method takes an [`AttachmentFence`], and the store refuses
//! (with [`Error::AttachmentFenced`]) a fence older than the account's latest
//! [`CheckpointStore::claim_attachment`], checked atomically with the write's
//! effect. The engine claims once per attachment, before it reads the ledger
//! its proof order is seeded from, and its single writer carries the fence on
//! every write. Detach and failed attach join an aborted writer before the id
//! is released, but that only drops the engine's future: a store that hands
//! its write to work it does not await (`spawn_blocking`, a background queue)
//! could still land it after a successor attached, into the successor's state.
//! The check at the point of effect is the only place that can stop it, and it
//! also orders two engines sharing one store. The fence orders OWNERS; it does
//! not transfer work: what a displaced writer had not made durable is lost to
//! the successor exactly as at a crash.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use bifrost_types::{
    AccountId, BackfillCheckpoint, ChangeCursor, Checkpoint, CursorScope, Partition,
};

use crate::cursor::ledger::{DebtLedger, PurgeLane};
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
    /// Identity stored alongside a change row. None clears any previous tag.
    pub row_tag: Option<RowTag>,
    pub checkpoint: Checkpoint,
    /// The lane generation captured with the position this work extends.
    /// Unversioned engine paths still use the writer's local authority checks.
    pub expected_generation: Option<LaneGeneration>,
    pub ledger: DebtLedger,
}

/// Durable identity of one change write, retained when a lineage adopts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RowTag {
    pub epoch: u64,
    pub sequence: u64,
}

/// Identity a lane retirement must match at its point of effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RetireExpect {
    /// Retire the current lane regardless of its position or generation.
    Current,
    /// Retire only this generation of the lane.
    Generation(LaneGeneration),
    /// Retire the change row with this tag, including after lineage adoption.
    Row(RowTag),
}

/// Metadata available even when a change row's payload cannot be decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeRowMetadata {
    pub generation: LaneGeneration,
    pub present: bool,
    pub tag: Option<RowTag>,
}

/// The exact change row a retaining lineage begin classified.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ChangeRowIdentity {
    Absent,
    Tagged(RowTag),
    Legacy(ChangeCursor),
}

/// Durable identity of a lane, including when it has no checkpoint.
///
/// Compared for equality only. A pair never recurs for the same
/// `(account, scope, lane)`: a retirement gives the lane a generation unequal
/// to every one exposed for it before, and an account clear advances
/// `account_reset`, invalidating every generation the account exposed.
/// Backends may restart lane counters when the account reset advances.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LaneGeneration {
    pub account_reset: u64,
    pub lane: u64,
}

/// Both authorities installed by a scope lineage transition.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ScopeGenerations {
    pub change: LaneGeneration,
    pub backfill: LaneGeneration,
}

/// The lane generation and position from a single backend snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneRead<T> {
    pub generation: LaneGeneration,
    pub checkpoint: Option<T>,
}

/// A change position and its lineage-begin authority from one snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeLaneRead {
    pub generation: LaneGeneration,
    /// Read without decoding any backfill row.
    pub backfill_generation: LaneGeneration,
    pub checkpoint: Option<ChangeCursor>,
    pub row_tag: Option<RowTag>,
}

impl ChangeLaneRead {
    pub(crate) fn generations(&self) -> ScopeGenerations {
        ScopeGenerations {
            change: self.generation,
            backfill: self.backfill_generation,
        }
    }

    pub(crate) fn row_identity(&self) -> ChangeRowIdentity {
        match &self.checkpoint {
            Some(cursor) => self.row_tag.map_or_else(
                || ChangeRowIdentity::Legacy(cursor.clone()),
                ChangeRowIdentity::Tagged,
            ),
            None => ChangeRowIdentity::Absent,
        }
    }
}

/// Persistence contract.
///
/// All methods are async because real persistence backends are IO-bound. The
/// in-memory impl returns ready futures.
///
/// A mutating invocation is terminal when it returns, on success or error.
/// An error can mean the mutation committed and its reply was lost. No work
/// from that invocation, including internal retries, may take effect after
/// the reply. A dropped future need not cancel work already handed off.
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
    /// Durably advance `account`'s attachment epoch and return it as the
    /// fence its new owner writes under.
    ///
    /// From the moment this returns, every mutating method called with an
    /// older fence of the same account must fail with
    /// [`Error::AttachmentFenced`] and change nothing; the comparison happens
    /// atomically with the write's effect (in the same transaction or under
    /// the same lock), not before it, because the point is to refuse work
    /// that was handed off before the claim and lands after it. Epochs are
    /// per account, strictly increasing, and survive every other operation,
    /// [`Self::clear_account_checkpoints`] included. A store may refuse the
    /// claim itself; the engine then fails the attach.
    fn claim_attachment<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn Future<Output = Result<AttachmentFence, Error>> + Send + 'a>>;

    /// Persist a checkpoint advance and the account's ledger, atomically.
    ///
    /// Compare a supplied generation at the point of effect. A mismatch
    /// returns [`Error::Superseded`] and leaves both rows and ledger unchanged.
    /// Success leaves the generation unchanged. Write a change transition's
    /// tag alongside its row in the same transaction, including clearing the
    /// previous tag for an untagged write. Backfill writes ignore the row tag.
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
        fence: AttachmentFence,
        transition: CheckpointTransition,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

    /// Retire every listed scope and lane in one atomic write. This makes old
    /// rows unreadable and gives even empty lanes a new generation. Repeated
    /// inputs retire the lane once. Retirement leaves the ledger unchanged.
    ///
    /// `op` names the retirement, so one retirement submitted more than once
    /// (by provider ingress and by the writer resolving it, or by a successor
    /// attachment settling a durable mark) takes effect at most once per lane.
    /// The store keeps, per `(account, scope, lane)`, the highest op it has
    /// applied, durably and across [`Self::clear_account_checkpoints`]. A lane
    /// whose recorded op is equal to or above `op` is left untouched and the
    /// call still succeeds; every other listed lane is retired whatever
    /// generation is current and records `op`. The comparison is atomic with
    /// the retirement. Without it, a delayed submission that lands after the
    /// lane was retired and re-established would delete the replacement's
    /// progress. `fence` is the caller's authority and is admitted as for
    /// every mutator; `op` may have been born under an earlier attachment.
    fn invalidate_scope<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        op: RetirementOp,
        scopes: &'a [CursorScope],
        lanes: &'a [PurgeLane],
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

    /// Read the change position, row tag and both lane generations atomically.
    /// The backfill generation is independent of backfill payload decoding.
    fn read_change_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<ChangeLaneRead, Error>> + Send + 'a>>;

    /// Read the backfill lane's selected position and generation atomically.
    /// Select the row using [`backfill_checkpoint_is_later`].
    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<LaneRead<BackfillCheckpoint>, Error>> + Send + 'a>>;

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
    /// The one exception is attach meeting [`Error::LedgerUnreadable`]: there
    /// is no existing ledger to keep, so it writes an empty one over the
    /// unreadable row. The implementation must therefore replace the stored
    /// ledger without decoding it first.
    ///
    /// What an implementation needs: one transaction spanning the account's
    /// change cursors, its backfill rows and its ledger, plus a way to address
    /// every row of one account (a key prefix or an account column) without the
    /// engine naming the scopes.
    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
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
    /// does not require it because resume reads (through
    /// [`Self::read_backfill_lane`], which this wraps) are not on the hot path.
    fn get_backfill<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<BackfillCheckpoint>, Error>> + Send + 'a>> {
        Box::pin(async move { Ok(self.read_backfill_lane(account, scope).await?.checkpoint) })
    }

    /// Persist the account's debt ledger with no checkpoint advance.
    ///
    /// For the two durable mutations that genuinely have no cursor to ride: a
    /// barrier incident (nothing advanced, by definition) and an operator
    /// decision. Everything that DOES advance a cursor must use
    /// [`Self::apply_transition`] instead, so the two land together.
    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;

    /// Read the account's debt ledger.
    ///
    /// This is how open debt is ENUMERATED. `get_backfill` deliberately cannot
    /// serve that: it returns one selected row, so even with per-partition
    /// coverage stored correctly, nothing could list what a scope still owes
    /// across all its partitions.
    ///
    /// A row the store read completely but whose bytes
    /// [`crate::cursor::decode_ledger`] refuses is returned as that decoder's
    /// [`Error::LedgerUnreadable`], unchanged; attach answers it by discarding
    /// the row with every checkpoint of the account. Return it for nothing
    /// else: a failed retrieval, a decryption failure or a partial read is a
    /// store error, which leaves the row in place and fails the attach.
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
    /// crash between them loses nothing. A ledger write by someone else between
    /// the two calls is undone, though, so the caller must not race it with
    /// another write of the same account; the engine never calls it (its
    /// writer uses [`Self::apply_transition`]), it exists for seeding and
    /// tests. A stale fence is refused by that inner call, after the ledger
    /// read, so an unreadable ledger answers first. Anything that CHANGES the
    /// ledger must use [`Self::apply_transition`].
    fn put_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        cursor: ChangeCursor,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let ledger = self.get_ledger(account).await?;
            self.apply_transition(
                account,
                fence,
                CheckpointTransition {
                    row_tag: None,
                    expected_generation: None,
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
        fence: AttachmentFence,
        checkpoint: BackfillCheckpoint,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let ledger = self.get_ledger(account).await?;
            self.apply_transition(
                account,
                fence,
                CheckpointTransition {
                    row_tag: None,
                    expected_generation: None,
                    checkpoint: Checkpoint::Backfill(checkpoint),
                    ledger,
                },
            )
            .await
        })
    }

    /// Read change lane authority and row identity without decoding its payload.
    fn read_change_metadata<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<ChangeRowMetadata, Error>> + Send + 'a>>;

    /// Atomically compare the lane identity and retire all its rows on a
    /// match, without decoding their payloads or changing the ledger.
    /// Return false on a mismatch. Current also retires an empty lane.
    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        scope: &'a CursorScope,
        lane: PurgeLane,
        expect: RetireExpect,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Error>> + Send + 'a>>;

    /// Read the scope's lineage: which identity generation the engine last
    /// began announcing for it, and that lineage's id. `None` when the scope
    /// never had one (every scope of a provider without identity generations).
    /// See [`crate::cursor::lineage`].
    fn get_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ScopeLineage>, Error>> + Send + 'a>>;

    /// Compare both supplied generations atomically before making any change.
    /// On mismatch return [`Error::Superseded`]. On success return both new
    /// generations. A kept change cursor is adopted under the new generation.
    ///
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
        fence: AttachmentFence,
        begin: LineageBegin,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<ScopeGenerations, Error>> + Send + 'a>>;
}

/// Delegate generation bookkeeping to the wrapped store.
#[macro_export]
macro_rules! delegate_store_generations {
    ($inner:ident) => {
        $crate::delegate_store_generations!($inner, custom_change_read);
        $crate::delegate_store_generations!(@change_read $inner);
    };
    ($inner:ident, custom_change_read) => {
        $crate::delegate_store_generations!(@metadata $inner);
        $crate::delegate_store_generations!(@invalidate $inner);
    };
    (@metadata $inner:ident) => {
        fn read_change_metadata<'a>(
            &'a self,
            account: &'a ::bifrost_types::AccountId,
            scope: &'a ::bifrost_types::CursorScope,
        ) -> ::std::pin::Pin<
            Box<dyn ::std::future::Future<Output = Result<$crate::ChangeRowMetadata, $crate::Error>> + Send + 'a>,
        > {
            #[allow(unused_imports)]
            use $crate::CheckpointStore as _;
            self.$inner.read_change_metadata(account, scope)
        }
    };
    (@invalidate $inner:ident) => {
        fn invalidate_scope<'a>(
            &'a self,
            account: &'a ::bifrost_types::AccountId,
            fence: $crate::AttachmentFence,
            op: $crate::RetirementOp,
            scopes: &'a [::bifrost_types::CursorScope],
            lanes: &'a [$crate::PurgeLane],
        ) -> ::std::pin::Pin<
            Box<dyn ::std::future::Future<Output = Result<(), $crate::Error>> + Send + 'a>,
        > {
            #[allow(unused_imports)]
            use $crate::CheckpointStore as _;
            self.$inner
                .invalidate_scope(account, fence, op, scopes, lanes)
        }
    };
    (@change_read $inner:ident) => {
        fn read_change_lane<'a>(
            &'a self,
            account: &'a ::bifrost_types::AccountId,
            scope: &'a ::bifrost_types::CursorScope,
        ) -> ::std::pin::Pin<
            Box<
                dyn ::std::future::Future<
                        Output = Result<
                            $crate::ChangeLaneRead,
                            $crate::Error,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            #[allow(unused_imports)]
            use $crate::CheckpointStore as _;
            self.$inner.read_change_lane(account, scope)
        }
    };
}

/// Delegate attachment, invalidation, change-lane reads and lineage methods
/// to field `$inner`. A wrapper that alters reads must implement its own
/// versioned read so it returns the row and generation from one snapshot.
#[macro_export]
macro_rules! delegate_store_bookkeeping {
    ($inner:ident $(, $change_read:ident)?) => {
        $crate::delegate_store_generations!($inner $(, $change_read)?);

        $crate::delegate_store_bookkeeping!(@ownership $inner);
    };
    (@ownership $inner:ident) => {
        fn claim_attachment<'a>(
            &'a self,
            account: &'a ::bifrost_types::AccountId,
        ) -> ::std::pin::Pin<
            Box<
                dyn ::std::future::Future<
                        Output = ::std::result::Result<
                            $crate::cursor::AttachmentFence,
                            $crate::error::Error,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            #[allow(unused_imports)]
            use $crate::cursor::CheckpointStore as _;
            self.$inner.claim_attachment(account)
        }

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
            fence: $crate::cursor::AttachmentFence,
            begin: $crate::cursor::LineageBegin,
            ledger: $crate::cursor::DebtLedger,
        ) -> ::std::pin::Pin<
            Box<
                dyn ::std::future::Future<
                        Output = ::std::result::Result<
                            $crate::ScopeGenerations,
                            $crate::error::Error,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            #[allow(unused_imports)]
            use $crate::cursor::CheckpointStore as _;
            self.$inner
                .begin_scope_lineage(account, fence, begin, ledger)
        }
    };
}

/// One account's write authority in a [`CheckpointStore`], issued by
/// [`CheckpointStore::claim_attachment`]. See the module's "attachment fence".
///
/// A store implementation builds it from its durable per-account epoch with
/// [`Self::new`] and compares [`Self::epoch`] against the latest one it
/// issued.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AttachmentFence(u64);

impl AttachmentFence {
    /// A fence at `epoch`. For store implementations.
    #[must_use]
    pub const fn new(epoch: u64) -> Self {
        Self(epoch)
    }

    #[must_use]
    pub const fn epoch(self) -> u64 {
        self.0
    }
}

/// The identity of one lane retirement, see
/// [`CheckpointStore::invalidate_scope`]. Ordered by the attachment epoch the
/// retirement was registered under, then by that attachment's own sequence, so
/// ops are unique and totally ordered per account across attachments.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RetirementOp {
    epoch: u64,
    sequence: u64,
}

impl RetirementOp {
    /// The `sequence`-th retirement registered under `fence`.
    #[must_use]
    pub const fn new(fence: AttachmentFence, sequence: u64) -> Self {
        Self {
            epoch: fence.epoch(),
            sequence,
        }
    }

    #[must_use]
    pub const fn epoch(self) -> u64 {
        self.epoch
    }

    #[must_use]
    pub const fn sequence(self) -> u64 {
        self.sequence
    }
}

/// One lineage begin: see [`CheckpointStore::begin_scope_lineage`].
#[derive(Debug, Clone)]
pub struct LineageBegin {
    /// For a retaining begin, compare the classified row atomically before adoption.
    pub expected_change_row: Option<ChangeRowIdentity>,
    pub scope: CursorScope,
    pub lineage: ScopeLineage,
    pub delete_change_cursor: bool,
    /// Authority observed by the operation that decided to begin a lineage.
    pub expected_generations: Option<ScopeGenerations>,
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
    change: HashMap<(AccountId, CursorScope), (ChangeCursor, Option<RowTag>)>,
    backfill: HashMap<(AccountId, CursorScope, Partition), BackfillCheckpoint>,
    ledgers: HashMap<AccountId, DebtLedger>,
    lineages: HashMap<(AccountId, CursorScope), ScopeLineage>,
    /// The latest attachment epoch claimed per account. Never cleared.
    fences: HashMap<AccountId, u64>,
    resets: HashMap<AccountId, u64>,
    generations: HashMap<(AccountId, CursorScope, PurgeLane), u64>,
    /// The highest retirement op applied per lane. Never cleared.
    retirements: HashMap<(AccountId, CursorScope, PurgeLane), RetirementOp>,
}

impl Inner {
    fn generation(
        &self,
        account: &AccountId,
        scope: &CursorScope,
        lane: PurgeLane,
    ) -> LaneGeneration {
        LaneGeneration {
            account_reset: self.resets.get(account).copied().unwrap_or_default(),
            lane: self
                .generations
                .get(&(account.clone(), scope.clone(), lane))
                .copied()
                .unwrap_or_default(),
        }
    }

    fn retire(
        &mut self,
        account: &AccountId,
        scopes: &[CursorScope],
        lanes: &[PurgeLane],
    ) -> Result<(), Error> {
        // Stage all increments before changing any row, including on overflow.
        let mut next = HashMap::new();
        for scope in scopes {
            for &lane in lanes {
                next.insert(
                    (account.clone(), scope.clone(), lane),
                    next_generation(self.generation(account, scope, lane).lane)?,
                );
            }
        }
        self.generations.extend(next);
        if lanes.contains(&PurgeLane::Change) {
            self.change
                .retain(|(aid, scope), _| aid != account || !scopes.contains(scope));
        }
        if lanes.contains(&PurgeLane::Backfill) {
            self.backfill
                .retain(|(aid, scope, _), _| aid != account || !scopes.contains(scope));
        }
        Ok(())
    }

    fn compare(
        &self,
        account: &AccountId,
        scope: &CursorScope,
        lane: PurgeLane,
        expected: Option<LaneGeneration>,
    ) -> Result<(), Error> {
        if expected.is_some_and(|expected| expected != self.generation(account, scope, lane)) {
            return Err(Error::Superseded);
        }
        Ok(())
    }

    /// Refuse a write under a fence older than the account's latest claim.
    /// Called under the same lock as the write it guards.
    fn admit(&self, account: &AccountId, fence: AttachmentFence) -> Result<(), Error> {
        if self.fences.get(account).copied().unwrap_or(0) > fence.epoch() {
            return Err(Error::AttachmentFenced(account.clone()));
        }
        Ok(())
    }
}

fn next_generation(current: u64) -> Result<u64, Error> {
    current
        .checked_add(1)
        .ok_or_else(|| Error::CheckpointStore("checkpoint generation exhausted".into()))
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
    fn claim_attachment<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn Future<Output = Result<AttachmentFence, Error>> + Send + 'a>> {
        Box::pin(async move {
            let mut guard = self.inner.lock().expect("poisoned");
            let epoch = guard.fences.entry(account.clone()).or_insert(0);
            *epoch += 1;
            Ok(AttachmentFence(*epoch))
        })
    }

    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let mut guard = self.inner.lock().expect("poisoned");
            guard.admit(account, fence)?;
            let reset = guard.resets.entry(account.clone()).or_default();
            *reset = next_generation(*reset)?;
            guard.generations.retain(|(aid, _, _), _| aid != account);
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
        fence: AttachmentFence,
        transition: CheckpointTransition,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        let account = account.clone();
        Box::pin(async move {
            // One lock, one critical section: checkpoint and ledger cannot land
            // apart. A backend spreading them over tables owes the same
            // guarantee through a transaction.
            let mut guard = self.inner.lock().expect("poisoned");
            guard.admit(&account, fence)?;
            match transition.checkpoint {
                Checkpoint::Change(cursor) => {
                    guard.compare(
                        &account,
                        &cursor.scope,
                        PurgeLane::Change,
                        transition.expected_generation,
                    )?;
                    guard.change.insert(
                        (account.clone(), cursor.scope.clone()),
                        (cursor, transition.row_tag),
                    );
                }
                Checkpoint::Backfill(checkpoint) => {
                    guard.compare(
                        &account,
                        &checkpoint.scope,
                        PurgeLane::Backfill,
                        transition.expected_generation,
                    )?;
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

    fn invalidate_scope<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        op: RetirementOp,
        scopes: &'a [CursorScope],
        lanes: &'a [PurgeLane],
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        Box::pin(async move {
            let mut guard = self.inner.lock().expect("poisoned");
            guard.admit(account, fence)?;
            // Retire lane by lane: an op already applied to one lane may be
            // new to another listed with it.
            let mut fresh: Vec<(CursorScope, PurgeLane)> = Vec::new();
            for scope in scopes {
                for &lane in lanes {
                    let key = (account.clone(), scope.clone(), lane);
                    if guard
                        .retirements
                        .get(&key)
                        .is_none_or(|applied| *applied < op)
                        && !fresh.contains(&(scope.clone(), lane))
                    {
                        fresh.push((scope.clone(), lane));
                    }
                }
            }
            // Refuse an exhausted counter before changing any lane, so the
            // write stays all or nothing.
            for (scope, lane) in &fresh {
                next_generation(guard.generation(account, scope, *lane).lane)?;
            }
            for (scope, lane) in &fresh {
                guard.retire(account, std::slice::from_ref(scope), &[*lane])?;
            }
            for (scope, lane) in fresh {
                guard.retirements.insert((account.clone(), scope, lane), op);
            }
            Ok(())
        })
    }

    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>> {
        Box::pin(async move { Ok(self.read_change_lane(account, scope).await?.checkpoint) })
    }

    fn read_change_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<ChangeLaneRead, Error>> + Send + 'a>> {
        let account = account.clone();
        let scope = scope.clone();
        Box::pin(async move {
            let guard = self.inner.lock().expect("poisoned");
            let row = guard.change.get(&(account.clone(), scope.clone()));
            Ok(ChangeLaneRead {
                generation: guard.generation(&account, &scope, PurgeLane::Change),
                backfill_generation: guard.generation(&account, &scope, PurgeLane::Backfill),
                checkpoint: row.map(|(cursor, _)| cursor.clone()),
                row_tag: row.and_then(|(_, tag)| *tag),
            })
        })
    }

    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<LaneRead<BackfillCheckpoint>, Error>> + Send + 'a>>
    {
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
            Ok(LaneRead {
                generation: guard.generation(&account, &scope, PurgeLane::Backfill),
                checkpoint: latest,
            })
        })
    }

    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
        let account = account.clone();
        Box::pin(async move {
            let mut guard = self.inner.lock().expect("poisoned");
            guard.admit(&account, fence)?;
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

    fn read_change_metadata<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<ChangeRowMetadata, Error>> + Send + 'a>> {
        Box::pin(async move {
            let guard = self.inner.lock().expect("poisoned");
            let row = guard.change.get(&(account.clone(), scope.clone()));
            Ok(ChangeRowMetadata {
                generation: guard.generation(account, scope, PurgeLane::Change),
                present: row.is_some(),
                tag: row.and_then(|(_, tag)| *tag),
            })
        })
    }

    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        scope: &'a CursorScope,
        lane: PurgeLane,
        expect: RetireExpect,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Error>> + Send + 'a>> {
        Box::pin(async move {
            let mut guard = self.inner.lock().expect("poisoned");
            guard.admit(account, fence)?;
            let matches = match expect {
                RetireExpect::Current => true,
                RetireExpect::Generation(expected) => {
                    guard.generation(account, scope, lane) == expected
                }
                RetireExpect::Row(tag) => {
                    lane == PurgeLane::Change
                        && guard
                            .change
                            .get(&(account.clone(), scope.clone()))
                            .is_some_and(|(_, stored)| *stored == Some(tag))
                }
            };
            if matches {
                guard.retire(account, std::slice::from_ref(scope), &[lane])?;
            }
            Ok(matches)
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
        fence: AttachmentFence,
        begin: LineageBegin,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<ScopeGenerations, Error>> + Send + 'a>> {
        Box::pin(async move {
            // One lock, one critical section, as `apply_transition`.
            let mut guard = self.inner.lock().expect("poisoned");
            guard.admit(account, fence)?;
            if let Some(expected) = begin.expected_generations {
                guard.compare(
                    account,
                    &begin.scope,
                    PurgeLane::Change,
                    Some(expected.change),
                )?;
                guard.compare(
                    account,
                    &begin.scope,
                    PurgeLane::Backfill,
                    Some(expected.backfill),
                )?;
            }
            let key = (account.clone(), begin.scope.clone());
            if !begin.delete_change_cursor
                && let Some(expected) = begin.expected_change_row
            {
                let matches = match expected {
                    ChangeRowIdentity::Absent => !guard.change.contains_key(&key),
                    ChangeRowIdentity::Tagged(tag) => guard
                        .change
                        .get(&key)
                        .is_some_and(|(_, stored)| *stored == Some(tag)),
                    ChangeRowIdentity::Legacy(expected) => guard
                        .change
                        .get(&key)
                        .is_some_and(|(cursor, tag)| tag.is_none() && *cursor == expected),
                };
                if !matches {
                    return Err(Error::Superseded);
                }
            }
            let adopted = if begin.delete_change_cursor {
                None
            } else {
                guard.change.get(&key).cloned()
            };
            guard.retire(account, std::slice::from_ref(&begin.scope), &PurgeLane::ALL)?;
            // Bootstrap adopts the position under the new lineage, but its
            // previous lane generation no longer authorizes a write.
            if let Some(cursor) = adopted {
                guard.change.insert(key, cursor);
            }
            let generations = ScopeGenerations {
                change: guard.generation(account, &begin.scope, PurgeLane::Change),
                backfill: guard.generation(account, &begin.scope, PurgeLane::Backfill),
            };
            guard
                .lineages
                .insert((account.clone(), begin.scope), begin.lineage);
            guard.ledgers.insert(account.clone(), ledger);
            Ok(generations)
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
        let fence = store
            .claim_attachment(&account)
            .await
            .expect("claim seed ownership");
        store
            .put_backfill(&account, fence, sibling.clone())
            .await
            .unwrap();
        let other_fence = store
            .claim_attachment(&other)
            .await
            .expect("claim seed ownership");
        store
            .put_backfill(&other, other_fence, row(b"time:1:2", 9))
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
                    .put_backfill(&account, fence, row(key.as_bytes(), 1))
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
            .put_backfill(&account, fence, row(b"complete:v2", 0))
            .await
            .unwrap();
        store
            .put_backfill(&account, fence, row(b"time:20:30", 100))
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

    /// A retirement submitted twice (ingress and the writer resolving it) or
    /// delayed past the lane's re-establishment must not retire the
    /// replacement; a newer op still retires it, including across an account
    /// clear and from a successor attachment.
    #[tokio::test]
    async fn a_retirement_op_takes_effect_once_per_lane() {
        let store = InMemoryCheckpointStore::new();
        let account = AccountId("retirement-op".into());
        let first = store.claim_attachment(&account).await.unwrap();
        let inbox = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
        let deletion = RetirementOp::new(first, 1);
        let retire = |fence, op| {
            store.invalidate_scope(
                &account,
                fence,
                op,
                std::slice::from_ref(&inbox),
                &[PurgeLane::Change],
            )
        };
        retire(first, deletion).await.unwrap();
        let retired = store.read_change_lane(&account, &inbox).await.unwrap();
        let replacement = crate::test_common::cursor_for(&inbox, b"replacement");
        store
            .apply_transition(
                &account,
                first,
                CheckpointTransition {
                    row_tag: None,
                    checkpoint: Checkpoint::Change(replacement.clone()),
                    expected_generation: Some(retired.generation),
                    ledger: DebtLedger::default(),
                },
            )
            .await
            .unwrap();
        // The same op again, and an older one, change nothing.
        retire(first, deletion).await.unwrap();
        retire(first, RetirementOp::new(first, 0)).await.unwrap();
        assert_eq!(
            store.read_change_lane(&account, &inbox).await.unwrap(),
            ChangeLaneRead {
                backfill_generation: retired.backfill_generation,
                row_tag: None,
                generation: retired.generation,
                checkpoint: Some(replacement.clone()),
            }
        );
        // An account clear does not forget the applied op.
        store
            .clear_account_checkpoints(&account, first, DebtLedger::default())
            .await
            .unwrap();
        let cleared = store.read_change_lane(&account, &inbox).await.unwrap();
        retire(first, deletion).await.unwrap();
        assert_eq!(
            store
                .read_change_lane(&account, &inbox)
                .await
                .unwrap()
                .generation,
            cleared.generation
        );
        // A successor settles an op born under its predecessor exactly once,
        // and its own later op still retires the lane.
        let second = store.claim_attachment(&account).await.unwrap();
        assert!(matches!(
            retire(first, RetirementOp::new(first, 9)).await,
            Err(Error::AttachmentFenced(_))
        ));
        retire(second, RetirementOp::new(first, 9)).await.unwrap();
        let settled = store.read_change_lane(&account, &inbox).await.unwrap();
        assert_ne!(settled.generation, cleared.generation);
        retire(second, RetirementOp::new(first, 9)).await.unwrap();
        assert_eq!(
            store
                .read_change_lane(&account, &inbox)
                .await
                .unwrap()
                .generation,
            settled.generation
        );
        retire(second, RetirementOp::new(second, 0)).await.unwrap();
        assert_ne!(
            store
                .read_change_lane(&account, &inbox)
                .await
                .unwrap()
                .generation,
            settled.generation
        );
    }

    #[tokio::test]
    async fn ckpt_l2b_row_retirement_spares_an_equal_bytes_replacement() {
        let store = InMemoryCheckpointStore::new();
        let account = AccountId("row-retirement".into());
        let fence = store.claim_attachment(&account).await.unwrap();
        let scope = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
        let generation = store
            .read_change_metadata(&account, &scope)
            .await
            .unwrap()
            .generation;
        let cursor = crate::test_common::cursor_for(&scope, b"same-position");
        let birth = RowTag {
            epoch: fence.epoch(),
            sequence: 1,
        };
        let replacement = RowTag {
            epoch: fence.epoch(),
            sequence: 2,
        };
        for tag in [birth, replacement] {
            store
                .apply_transition(
                    &account,
                    fence,
                    CheckpointTransition {
                        row_tag: Some(tag),
                        checkpoint: Checkpoint::Change(cursor.clone()),
                        expected_generation: Some(generation),
                        ledger: DebtLedger::default(),
                    },
                )
                .await
                .unwrap();
        }

        let retire = |tag| {
            store.retire_lane(
                &account,
                fence,
                &scope,
                PurgeLane::Change,
                RetireExpect::Row(tag),
            )
        };
        assert!(!retire(birth).await.unwrap());
        assert_eq!(
            store.read_change_metadata(&account, &scope).await.unwrap(),
            ChangeRowMetadata {
                present: true,
                tag: Some(replacement),
                generation,
            }
        );
        assert!(retire(replacement).await.unwrap());
    }

    #[tokio::test]
    async fn retiring_empty_lanes_and_clearing_account_refuse_old_advances() {
        let store = InMemoryCheckpointStore::new();
        let account = AccountId("generations".into());
        let fence = store.claim_attachment(&account).await.unwrap();
        let inbox = CursorScope::Folder(bifrost_types::FolderId("inbox".into()));
        let sent = CursorScope::Folder(bifrost_types::FolderId("sent".into()));
        let original = store.read_change_lane(&account, &inbox).await.unwrap();
        let original_backfill = store.read_backfill_lane(&account, &sent).await.unwrap();
        assert!(original.checkpoint.is_none());
        assert!(original_backfill.checkpoint.is_none());
        store
            .invalidate_scope(
                &account,
                fence,
                RetirementOp::new(fence, 1),
                &[inbox.clone(), sent.clone(), inbox.clone()],
                &PurgeLane::ALL,
            )
            .await
            .unwrap();
        let current = store.read_change_lane(&account, &inbox).await.unwrap();
        assert_eq!(current.generation.lane, original.generation.lane + 1);
        assert!(current.checkpoint.is_none());
        let retired_backfill = store.read_backfill_lane(&account, &sent).await.unwrap();
        assert_ne!(retired_backfill.generation, original_backfill.generation);
        let checkpoint = crate::test_common::cursor_for(&inbox, b"position");
        let advance = |generation| {
            let mut ledger = DebtLedger::default();
            ledger.owe_purge(&sent, PurgeLane::Backfill);
            store.apply_transition(
                &account,
                fence,
                CheckpointTransition {
                    row_tag: None,
                    checkpoint: Checkpoint::Change(checkpoint.clone()),
                    expected_generation: Some(generation),
                    ledger,
                },
            )
        };
        assert!(matches!(
            advance(original.generation).await,
            Err(Error::Superseded)
        ));
        assert!(
            store
                .get_change_cursor(&account, &inbox)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !store
                .get_ledger(&account)
                .await
                .unwrap()
                .purge_owed(&sent, PurgeLane::Backfill)
        );

        advance(current.generation).await.unwrap();
        advance(current.generation).await.unwrap();
        assert_eq!(
            store.read_change_lane(&account, &inbox).await.unwrap(),
            ChangeLaneRead {
                backfill_generation: current.backfill_generation,
                row_tag: None,
                generation: current.generation,
                checkpoint: Some(checkpoint.clone())
            }
        );

        store
            .clear_account_checkpoints(&account, fence, DebtLedger::default())
            .await
            .unwrap();
        let cleared = store.read_change_lane(&account, &inbox).await.unwrap();
        assert_eq!(cleared.generation.lane, original.generation.lane);
        assert_ne!(
            cleared.generation.account_reset,
            original.generation.account_reset
        );
        assert!(matches!(
            advance(original.generation).await,
            Err(Error::Superseded)
        ));
        assert!(matches!(
            advance(current.generation).await,
            Err(Error::Superseded)
        ));
        assert!(
            store
                .get_change_cursor(&account, &inbox)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !store
                .get_ledger(&account)
                .await
                .unwrap()
                .purge_owed(&sent, PurgeLane::Backfill)
        );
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
        let fence = store
            .claim_attachment(&account)
            .await
            .expect("claim seed ownership");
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
                    fence,
                    CheckpointTransition {
                        row_tag: None,
                        expected_generation: None,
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
        let expected = ScopeGenerations {
            change: store
                .read_change_lane(&account, &scope)
                .await
                .unwrap()
                .generation,
            backfill: store
                .read_backfill_lane(&account, &scope)
                .await
                .unwrap()
                .generation,
        };
        // Bootstrap adopts the cursor under new authority and purges the
        // unprovable backfill rows.
        let adopted = store
            .begin_scope_lineage(
                &account,
                fence,
                LineageBegin {
                    expected_change_row: None,
                    expected_generations: Some(expected),
                    scope: scope.clone(),
                    lineage: g.clone(),
                    delete_change_cursor: false,
                },
                DebtLedger::default(),
            )
            .await
            .unwrap();
        assert_ne!(adopted.change, expected.change);
        assert_ne!(adopted.backfill, expected.backfill);
        assert!(matches!(
            store
                .begin_scope_lineage(
                    &account,
                    fence,
                    LineageBegin {
                        expected_change_row: None,
                        expected_generations: Some(expected),
                        scope: scope.clone(),
                        lineage: lineage(8),
                        delete_change_cursor: true,
                    },
                    DebtLedger::default(),
                )
                .await,
            Err(Error::Superseded)
        ));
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
                    fence,
                    LineageBegin {
                        expected_change_row: None,
                        expected_generations: None,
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
            .clear_account_checkpoints(&account, fence, DebtLedger::default())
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

# Storing checkpoints and reading durable state

The `CheckpointStore` contract, its conformance suite, backfill row selection,
authoritative reads, debt persistence disciplines, and writer availability.

## Checkpoint store

```rust
pub trait CheckpointStore: Send + Sync {
    fn claim_attachment<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn Future<Output = Result<AttachmentFence, Error>> + Send + 'a>>;
    fn apply_transition<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        transition: CheckpointTransition,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn clear_account_checkpoints<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn invalidate_scope<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        op: RetirementOp,
        scopes: &'a [CursorScope],
        lanes: &'a [PurgeLane],
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn read_change_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<ChangeLaneRead, Error>> + Send + 'a>>;
    fn read_backfill_lane<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<LaneRead<BackfillCheckpoint>, Error>> + Send + 'a>>;
    fn get_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ChangeCursor>, Error>> + Send + 'a>>;
    fn get_backfill<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<BackfillCheckpoint>, Error>> + Send + 'a>>;
    fn put_ledger<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn get_ledger<'a>(
        &'a self,
        account: &'a AccountId,
    ) -> Pin<Box<dyn Future<Output = Result<DebtLedger, Error>> + Send + 'a>>;
    fn put_change_cursor<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        cursor: ChangeCursor,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn put_backfill<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        checkpoint: BackfillCheckpoint,
    ) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>>;
    fn read_change_metadata<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<ChangeRowMetadata, Error>> + Send + 'a>>;
    fn retire_lane<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        scope: &'a CursorScope,
        lane: PurgeLane,
        expect: RetireExpect,
    ) -> Pin<Box<dyn Future<Output = Result<bool, Error>> + Send + 'a>>;
    fn get_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        scope: &'a CursorScope,
    ) -> Pin<Box<dyn Future<Output = Result<Option<ScopeLineage>, Error>> + Send + 'a>>;
    fn begin_scope_lineage<'a>(
        &'a self,
        account: &'a AccountId,
        fence: AttachmentFence,
        begin: LineageBegin,
        ledger: DebtLedger,
    ) -> Pin<Box<dyn Future<Output = Result<ScopeGenerations, Error>> + Send + 'a>>;
}
```

Each account has a durable, strictly increasing attachment epoch.
`claim_attachment` advances it atomically and returns an `AttachmentFence`.
Use `AttachmentFence::new` to wrap the persisted epoch and `epoch()` to
compare it at the backend. Every write checks ownership in the same
transaction or lock as its effect. A fence older than the latest claim for
that account returns `Error::AttachmentFenced` without changing any row.
Keep the epoch across `clear_account_checkpoints`. Reads are unfenced.

A mutation is terminal when its future returns. A backend may report an error
after commit if it lost the reply. It must ensure no part of that invocation,
including internal retries, can take effect after returning. A dropped future
can still leave work in progress under its original attachment fence. After an
ambiguous ledger write, the writer blocks further account-wide ledger
replacements until it reconciles with the store. When the durable ledger
encodes equal to the one submitted, and the submitted one differs from the
ledger last known durable (so the equality proves the write landed), that
ledger is the account's, with the
proof and discharges it carried: the writer adopts it and replays, in order,
the sticky mutations (debt admission and purge marks) it journaled since the
write went unanswered. Every such mutation of the writer's ledger goes through
`FencedStore::accrue`, which journals while a write is pending; anything else
reaches the ledger only by committing a staged copy after a successful write.
Otherwise it reconciles the changed purge and retirement marks. It also checks row tags for provisional ownership and the lineage id for
a failed lineage begin. An unresolved write blocks the detach flush too.

Attach claims before restoring proof order. An in-slot reattach keeps the
existing writer and its fence. A standalone writer claims before its first
request. When the store fences a writer, that writer permanently stops
serving requests and skips the drain and purge flush. Later callers receive
`Error::ShuttingDown`. Uncommitted work is left for the successor to rediscover,
as after a crash. Consumers should arrange one active owner per account and
store.

Within one process, claims of one account on one store allocation are
admitted one at a time, in admission order (`FencedStore::claim`): an admitted
claim runs in a detached task to the store's terminal reply even if its caller
is dropped, and the next claim waits for it. So a standalone writer aborted
mid-claim cannot land its claim after a successor's and fence the successor
out, and a caller dropped while still queued issues no claim. Not covered: two
handles reaching one backend through distinct store allocations, a runtime
shut down with a claim in flight, and claims from other processes; those stay
the one-active-owner rule above.

A lane's identity is the pair of account reset generation and scope lane
generation. Read both counters and the optional row in the same backend
snapshot. The engine compares generations for equality only, so the binding
rule is uniqueness, not arithmetic: a pair never recurs for the same
`(account, scope, lane)`. Every successful retirement gives each affected lane
a generation unequal to every one previously exposed for it, and an account
clear advances the reset identity so every generation the account exposed is
invalid; lane counters may restart under the new reset. A clear that deleted
generation records without advancing the reset, or advanced only lanes holding
rows, would let a writer holding the still-current fence write under a token
read before the clear. `invalidate_scope` advances each named lane once, even
when empty, and makes its old rows unreadable in a single transaction across
all named scopes. The in-memory store deletes those rows in that transaction.
Each call names its retirement with a `RetirementOp` (the attachment epoch it
was registered under, then a per-attachment sequence; totally ordered per
account). The store keeps the highest op applied per lane, durably and across
`clear_account_checkpoints`, and in the same transaction skips every lane whose
recorded op is equal or higher; the call still succeeds. One retirement can
then be submitted by more than one party, or land late, and take effect once:
a delayed submission never retires a lane re-established after it. The fence
is the caller's current authority; the op may have been born under an earlier
attachment, which is how a successor settles a durable mark.

Ingress reserves an invalidation attempt for each affected scope and lane
under the retirement lock before notifying the writer. One attempt can cover
the entire op. Timed retries and authority reads reuse the same op and join
any tracked attempt for their lane. The writer never awaits invalidation.
An attempt whose store call has not answered within two minutes is
abandoned by its own task, which frees its lanes for the next retry or
authority read to replay the same op: a store that committed and lost its
reply must not block the lane until detach. The abandoned attempt confirms
nothing, and replay is idempotent per the store contract above. Each attempt
clears only the entries that carry its own id.
Its drain retires publication boundaries, carries debt and revokes locally
earned authority. For a lane whose invalidation is unconfirmed, it durably
records the op before removing the pending registration. Reads and
acknowledgements still receive `LaneRetirementPending` while the mark awaits
confirmation, except a foreign change receipt, whose debt is imported with
its position withheld (see "Saved acknowledgements at attach" ([stream.md](stream.md))). After settlement a receipt of the retired generation follows
the ordinary generation check.

A successful attempt records the highest confirmed op per lane and wakes
the writer even if the pending registration is gone. The writer settles
confirmed marks in a ledger write. Pending registrations and ledger marks
(including marks loaded from a prior attachment) keep a retry timer armed
with backoff from one second to one minute. A lost ledger-write reply is
reconciled before further ledger writes. Account clear retains owed op
marks because an older op's first landing still needs to be fenced from
fresh rows.

At detach the writer seals attempt admission, drains confirmations already
available and persists owed marks for the rest. It awaits the ledger writes.
Writer exit or cancellation aborts tracked attempts. A stale attachment
fence received by an attempt also wakes the writer so it stands down.

Folding and replay watermarks use both publication stream and lane generation.
A ceilinged backfill discard also limits its retirement and fence to the
receipt's generation. A delayed marker can therefore release its old
boundaries without displacing a replacement that already published on the
same scope and partition.

`retire_lane` advances one lane and removes its rows without decoding them.
`RetireExpect::Current` retires the current lane, including an empty lane.
`Generation` compares lane authority and `Row` compares a change row's tag
across generations. A mismatch returns `Ok(false)` without changing the lane.
This operation preserves the ledger and carries no retirement op.
`clear_account_checkpoints` advances the reset generation and may drop the
individual counters. Legacy rows start at generation zero.

A transition with an expected generation compares it at the point of effect.
On mismatch the store returns `Error::Superseded` and leaves checkpoint and
ledger untouched. Success preserves the generation, so two ordered advances
from one walk can both commit. Consumer backfill writes carry this expectation.
A fresh live establishment also compares the generation from its original
change-lane read, including an empty read. Initial attach reads the new lane
generation after a schema clear and before asking the provider to establish.
A folder retired while the provider prepares a fresh cursor must establish again
under its replacement generation.

The writer has an attachment-local lane retirement gate. Lifecycle deletion
and classified restart register into it. A classified restart of a live drive
takes the registry write lock, checks the failed drive's fence and holds lane
admission across the coverage fence, registry deletion and retirement
registration. Announce the restart and start its ingress attempt only after
that cut. New classified restart ingress must raise the coverage fence before
posting the retirement and complete both before starting store work.
A classified change read needs both lane revisions
because it supplies both generations to a possible lineage begin. Backfill
reads and permits need only the backfill revision. The writer checks those
revisions again before adopting the result of a store call. Even a store
read that observes the replacement generation must be retried if the
operation began before retirement. The writer answers
`Error::LaneRetirementPending`. Classified change reads route a change-lane
refusal through the scope's purge retry path and a backfill-only refusal
through a non-condemning `BackfillDeferred` retry. A lineage begin,
a Ready bootstrap's non-deleting one or a fusion walk's deleting one,
answers any lane refusal as a stale read (`BeginFailure::reread`), retried
by a fresh classified read without condemning the row.

Deferred inventory keeps both lane generations from attach's classified read,
including when the row is absent. Scoped establishment passes the generations
from its own classified read into fusion. A deleting lineage begin compares
both before retiring either and hands the walk its replacement authority; a
mismatch defers the walk (`FusionOutcome::Deferred`) to a fresh read.
Fusion's page and terminal receipts carry that change generation, or the
original read's generation when no begin was needed. A deferred retry after
a deleting begin starts at the beginning under the returned generations.
The begin retired its old resume row. Replaying the prefix protects users
from skipping mail after an interrupted inventory.

Ready establishment and fusion install the cursor with its change lane
generation. Live drives carry that generation on their receipts and preserve
it as they advance the in-memory cursor. Reattach cutover copies the position
and its generation together. When cutover retains a live cursor over a staged
cursor, it retains the live cursor's generation as well. The store can
therefore refuse a live receipt after its lane is retired, even while the
attachment still owns the writer.

Every writer requires a position acknowledgement to carry its lane generation.
An unversioned receipt that otherwise passes admission persists admissible debt
and answers `Withheld(Unvouchable)`. It cannot advance a position, apply proof,
confirm an establishment, or reuse a persisted-position reply. Checkpoint-free
repair acknowledgements follow their existing rules.

Custom change producers read the cursor and generation together via
`SyncEngine::read_change_lane` or `WriterHandle::read_change_lane`. The writer
settles owed purges and checks retirement admission before returning authority,
including for an empty lane. Install that generation with
`CursorRegistry::put_with_generation`, `Multiplexer::register_cursor`, or
`Multiplexer::fuse_inventory_done` as appropriate. These doors, value-only
`CursorRegistry::put` and `publish_if_generation(Some(cursor), ..)` are public
replacements. They advance the per-scope drive fence and hold retirement
admission through the install. A pending or durably owed change retirement
refuses the install. The registry puts return false, the multiplexer returns
`LaneRetirementPending`, and `publish_if_generation` returns `None` before
calling its callback. A writer read can settle an owed mark before returning
new lane authority. Engine drive advancement and internal establishment
installs keep their drive fence.
There is no public one-shot
change driver (see "Identity generations" in [stream.md](stream.md) for why),
so a producer whose changes should flow through the
engine's delivery and checkpoint machinery does so as an `Account`, polled by
the engine or by a `Multiplexer` it runs. `CursorRegistry::with_drive` stays a
registry primitive for caller-managed work, with
`publish_if_drive_generation` for caller-managed publication; that install
writes no lane generation and no row ancestry.

Custom backfill producers obtain the resume row and permit through
`backfill_checkpoint_writer`. Stamp the permit's `lane_generation()` on the
`PagePublisher` with `with_lane_generation` and pass its `loss_baseline()` as
`undelivered_before` for the whole `BackfillRunner::run_partition` walk.
A custom producer must capture authority before starting the work that
creates the position. A later read can belong to a replacement lane.

A writer-minted `RowTag` identifies a change write by attachment epoch and
sequence. A live acknowledgement whose position has a place in its row
ancestry writes it under a chain tag instead (high bit of `epoch` set, chain id
and depth; see "Saved acknowledgements at attach" ([stream.md](stream.md))). A store treats every tag
as opaque identity. Store it atomically with the row and clear it on an
untagged write.
`read_change_metadata` reports presence, tag and generation without decoding
the cursor. A provisional rollback retires only the row with its birth tag.
This lets a live establishment keep its progress even when it writes the same
cursor bytes and its commit reply is lost.

The two lineage methods are required. `begin_scope_lineage` atomically compares
supplied authorities, installs the lineage and ledger, advances both lane
generations, and deletes the backfill rows. It deletes the change cursor when
requested, or adopts it under the returned change generation and preserves its
tag. When a retaining begin supplies a row identity, compare it before
adoption. For a legacy row the comparison is an absent tag and equal cursor.
A begin settles the scope's backfill purge mark in the same transaction
that retires the backfill lane. The next resume read keeps the generation
returned by the begin, so fresh backfill progress remains usable.
A crash between
the lineage write and the deletes would leave a cursor of the old generation
beside a lineage of the new one. `clear_account_checkpoints` deletes lineages
with the account's other rows. A wrapping store can delegate the claim,
invalidation, change-lane read and metadata, and lineage methods with
`bifrost_sync::delegate_store_bookkeeping!(field)`.

`get_backfill` implementations MUST select rows with
`backfill_checkpoint_is_later`, including when maintaining a latest-row index.
Selecting the greatest `items_done` violates the contract: those are honest
counts, and completion can tie or have fewer items than a partial row. A proven
completion outranks partial rows independently of counts. The writer remembers
completion rows it has read or successfully written in this attachment, keyed
by the lane generation. A later resume read within that generation that hides
its completion fails with `CheckpointStore`. A replacement generation can
start a fresh walk even when retirement has reached the store ahead of writer
cleanup. A completion acknowledgement supplies the generation captured by its
walk. Writer cleanup drops the evidence when it successfully retires the lane.
Rejected or withheld acknowledgements
that leave those rows intact, stale discard requests, and bounded discards that
protect a newer walk retain the evidence. A cold attachment cannot detect an unobserved
hidden row: the trait offers selection, not row enumeration.

`put_change_cursor` and `put_backfill` are provided convenience methods and
must not be overridden. They read the ledger and write it back with the row,
so a ledger write landing between the two calls is undone. The engine never
calls them (its single writer uses `apply_transition`); they exist for seeding
and tests, and a caller must not race them with another write of the same
account. Their stale-fence refusal comes from the `apply_transition` they
call, so an unreadable ledger can answer first. `apply_transition` atomically advances a checkpoint
with its ledger. Required `clear_account_checkpoints` atomically deletes all
change and backfill rows for one account and persists the supplied ledger;
backends need a transaction over all three row families and account-wide row
addressing. Other accounts remain untouched. A reset proves no coverage: old
repair target ids, operator decisions, retry history and audits survive. Later
coverage discharges debt only when generation and domain comparison allow it;
an incomparable re-walk can leave debt open and completion blocked. An unreadable
ledger, including nested barrier checkpoints, fails every reader rather than
becoming empty; the one exception is attach's bootstrap read, which clears the
account and writes a ledger containing only the account rebaseline demand.
The implementation replaces the stored ledger without decoding it.
A scope restart retires the change lane so the next establishment starts
fresh. Provider deletion retires both lanes. A backfill discard retires
the backfill lane, including any completion row. Ordinary restart and disable
preserve backfill state so a cursor invalidation does not rehydrate the scope. A store that no-ops
`clear_account_checkpoints` strands the account on rows it cannot read and
pins the consumer to ids the protocol has disowned.

A store that decodes durable bytes must surface a schema it cannot
read as `Error::SchemaIncompatible` from `read_change_lane`; that is
the signal both establish paths key on. A wrapping store that changes the
versioned read can use
`bifrost_sync::delegate_store_bookkeeping!(field, custom_change_read)` and
supply its own atomic change-lane read. Any other error is treated as a store
failure and propagates.

The same applies to the ledger. `get_ledger` returns a `DebtLedger` by value and
`apply_transition` / `put_ledger` take one, so a durable backend needs a
serialized form for it, and `encode_ledger` / `decode_ledger` are it - a backend
is not expected to invent one, and must not, because ledger state is
engine-owned. A backend that keeps ledgers only in memory is running a
DEGRADED store, not a simpler one: a restart forgets accepted debt, and a
degraded scope comes back looking clean until something re-enumerates it. That
is a legitimate choice for a test double, which is what
`InMemoryCheckpointStore` is, and not one for a persistent backend.

`InMemoryCheckpointStore` is the test backend (HashMap-backed). No
sled / sqlite default; storage is consumer-owned.

### Store conformance suite

`bifrost_sync::store_conformance` checks a consumer's store against this
contract through the trait. The consumer implements `StoreHarness`: `store()`
is required, and five optional hooks reach below the trait - `reopen` (a new
handle over the same durable state, after the harness released the old one),
`write_raw_ledger`, `fail_next_ledger_read`, `corrupt_change_row` and
`corrupt_backfill_rows` (replace payload bytes at the codec boundary, keeping
key, tag and generation). `run` executes every entry of `CHECKS` and returns a
`Report` of per-check `Outcome`s: `Passed`, `Failed` with every violation
observed, `Skipped` for a missing hook, or `Inconclusive` when a setup
operation failed (the trait permits a refused claim) or an operation under test
returned a plain `Error::CheckpointStore`, which the contract permits even
after a commit. Inconclusive is not a pass; a typed answer where success was
owed (`Superseded`, `AttachmentFenced`, a decode classification) is a failure. `run_check` runs one check by its
stable id. `Report::assert_conforms` accepts skips; a consumer wanting full
coverage also asserts `skipped()` is empty. Every check mints fresh
`bifrost-conformance-<uuid>` accounts and leaves its rows, epochs and op
history behind, so the suite belongs on a disposable namespace.

The checks cover attachment epochs and stale-fence refusal on every mutator
(including that a refused invalidation did not record its op), transition
round trips with opaque chain tags, generation authority as equality tokens
(stale tokens from before a retirement, a lineage begin or either of two
clears), backfill selection against a model of `backfill_checkpoint_is_later`
over the rows `backfill_checkpoint_compacts` and same-partition replacement
leave, written in every order, per-lane retirement-op history across
`retire_lane`, lineage begins, clears and attachments, `retire_lane`
semantics, lineage begin comparison and adoption, ledger round trips,
`LedgerUnreadable` faults that match `decode_ledger`, historical ledger rows
inside the readable window, retrieval faults that must be `CheckpointStore`
errors, decode-free metadata, retirement and clear over unreadable rows, and
durability across a reopen. What a green run cannot show is stated in the
module doc: crash atomicity, terminality after return, a raw-byte calendar
tag 3 versus 6 index, and compaction hidden behind a completion marker.

`crates/sync/tests/store_conformance.rs` runs the suite against the in-memory
store, against a wrapper implementing every hook, and against wrappers with
one defect each (fence ignored, selection by `items_done`, account-wide op
high-water, dropped row tags, a lineage begin ignoring its generations or its
row identity, retrieval fault
reported as unreadable, decoding before retirement, lineages kept across a
clear, a reopen that forgets), each asserting its check fails.

### Backfill row selection and compaction

`get_backfill` uses `cursor::store::backfill_checkpoint_is_later`, the public
engine-owned comparison helper. It compares one lexicographic sort key, so the
order is total and a store reducing its rows in any order picks the same row:
proven completion first; then a page row over any other row; then, between
page rows, the position an open-ended walk would resume from (a closed window's
end, an open window's start, 0 for an unmarked row, the mapping
`open_pages_resume` applies); then `items_done`, parsed page upper bound and raw
bytes. `items_done` is a per-partition count, so ordering by it first kept a
dense earlier window over a sparse later one and re-walked the gap. Only an
open-ended page walk reads a page row back, and a non-page row resumes it from
0, so promoting page rows loses nothing; rows past a known hole are discarded
with the walk that lost the page, so the furthest surviving position is the
consumer's furthest persisted one. `backfill::marker::BackfillKey` (re-exported by `partitioner`)
owns versioned and legacy completion keys and their proof rules. It delegates full, time, UID
and page key encoding and decoding to
`bifrost_types::wire::partition::InventoryKey`, retaining unknown bytes as
opaque keys. Existing `complete`, `complete:v2` and `page:F:T` rows remain readable; legacy empty-plan markers retain their one-time recheck.
`InventoryPartition::durable_key` in `bifrost-types` owns generation of partition
keys with an exhaustive match; the engine has no shared unknown-variant key.
Consumer stores must apply `cursor::store::backfill_checkpoint_compacts` within
the checkpoint-and-ledger transaction. Proven completion removes every older
row of the scope. A time-window checkpoint removes other time-window rows in
that scope, bounding unfinished absolute-time history to one row across
attaches. Fixed plans replay every partition after interruption, so those rows
cannot provide positional resume evidence. Time compaction preserves completion,
page, UID and unknown rows, other scopes and accounts, and the supplied ledger.
The in-memory backend implements both rules. The trait specifies these storage
semantics, just as it specifies atomicity; external backends remain responsible
for honoring them and the public resume comparison helper.
Because a proven completion outranks every partition row, every path that must
re-walk a scope deletes the marker first. A provider-deleted scope does this
through `reset_scope_for_deletion`, and schema recovery
through `clear_account_checkpoints`. A routine restart and a disable keep the
marker deliberately, so an ordinary cursor invalidation never costs a full
historical walk.

Page checkpoint
`items_done` counts entries and explicit removals observed before
`LiveSupersedes` filtering;
filtering therefore cannot make a full inventory window look short and
falsely signal exhaustion.

`Partition` is `Hash + Eq` (additive change to `bifrost-types`)
because the in-memory store keys on it.

## Authoritative reads and retained control state

While an account is attached, `SyncEngine::debt` and `repair_debt` read the
account writer's authoritative ledger through `WriterRequest::GetLedger`.
This includes obligations retained after a failed store write: an enterprise
mail user inspecting incomplete synchronization must see that debt immediately.
Detached debt inspection reads the durable store snapshot. Backfill resume reads
use `GetBackfill` on the same writer queue as resets and progress discards.
A ledger load failure refuses ledger reads rather than inventing empty debt.
These snapshots order with earlier writer requests; they do not reserve state
against subsequent requests.

### Staged and accrued debt

Ledger mutations in the account writer have two persistence disciplines.
`DebtLedger::accrue` exposes debt ingestion. Accrued debt remains in memory
after a failed store write so later requests cannot forget unresolved work.
`DebtLedger::stage` creates a `StagedLedger` for new barrier incidents, proof,
operator policy and repair outcomes; the writer commits it only after the
corresponding store operation succeeds. A failed acknowledgement therefore
retains its debt but cannot discharge debt through a later unrelated write.
Completion eligibility reads the candidate. A refusal that discards an
incomplete walk uses the live debt ledger, withholding the rejected walk's
proof throughout the discard's intermediate writes. Reset and discard fences
and their second debt collection passes remain in effect.

## Writer availability and receiver membership

A writer request that cannot be sent, or whose reply channel closes, returns
`Error::ShuttingDown` from checkpoint/publication acknowledgement, operator
choices, repair application, the attached backfill checkpoint helper and
`WriterHandle` operations. Store errors remain the inner reply and retain their
original classification. The account lookup can still return
`AccountNotAttached` before a request is sent. Channel loss after lookup is
attachment shutdown, rather than an opaque persistence failure.

Barrier eligibility fails closed when the writer disappears: a backfill walk
cannot cross debt whose policy it could not read. Barrier recording may still
quietly tolerate a departed writer, since there is no remaining persistence
owner; waived-barrier crossing refuses permission and discarded-progress
requests remain outstanding. Terminal inventory debt store refusals are logged;
writer departure during that diagnostic wait is ordinary teardown.

# IMAP UIDNOTSTICKY folders: design chain

Status: links 0, 1 and 2a (both halves) built, plus the admission guard
(below); the engine now emits `MembershipGeneration` under a durable scope
lineage ("Durable lineage ruling"). The access model is settled (retained
selection) but unbuilt: links 2b, 2c and 3 remain.
Owner of the item: BUG-048 in
`notes/bugs.md`.

## Problem

A mailbox the server marks UIDNOTSTICKY (RFC 4315 Section 3) gets a different
UIDVALIDITY on each selection. Bifrost object ids encode `(folder,
uidvalidity, uid)`, and `select_folder` always sends a fresh SELECT/EXAMINE, so:

- Every changes poll fails `UidValidityChanged` -> `CursorInvalid`, published
  to consumers as `SyncEvent::Terminated`, and `RestartScope` re-runs
  inventory. The restart succeeds, so no retry budget is spent: the folder
  re-inventories once per poll interval.
- That cycle does not retire the old generation. `reset_scope_for_restart`
  clears cursor rows only, and IMAP inventory emits no removals for ids it did
  not enumerate. Example: generation G holds A, generation H is empty; nothing
  tells the consumer A is gone.
- Hydration (`get.rs`, `message.rs`, `parts.rs`) and mutation (`mutate.rs`)
  compare the id's UIDVALIDITY against their own fresh selection, so on a
  server that rotates per selection no message in the folder can be read or
  changed. Pooled connection affinity does not help: the pool picks a
  connection but the SELECT is still issued.
- Refusing the folder (as `ImapPoller` does) is ruled out for the account
  path: hiding a folder's mail removes a capability.

Link 0 (landed with this document): the SELECT consumer now recognizes the
RFC-prescribed `* NO [UIDNOTSTICKY]` form. Before it only the OK form set
`uid_not_sticky`, so on a conforming server the flag was never seen - the
poller did not refuse, and inventory used bounded UID bands and advertised UID
partitions for the folder. With the flag recognized, inventory takes its
existing unbounded walk and partition planning stays `Full`.

Admission guard (landed 2026-12-03): `admits_earlier_handle` in
`crates/imap/src/account/mod.rs` refuses any caller-held id on a selection that
reports UIDNOTSTICKY, even at equal UIDVALIDITY, in batch and single-message
hydration, the raw read, mutation preflight and `draft_send` (which had no
generation check at all). Source evidence for the equal-value case: UW IMAP's
Tenex driver is `DR_NOSTICKY` and takes UIDVALIDITY from `time(0)` at each
`mail_open`, so two selections in one second reuse the value over a renumbered
mailbox. This closes wrong-message reads and writes while the new selection
reports UIDNOTSTICKY (a server that drops the marker and reuses the value is
still admitted); it does not make the folder usable. Still trusting equality alone: changes (`changes.rs`, a
collision can yield a bogus delta) and search resume (`search.rs`, UID floor).

## Rejected shapes

- **Session pinning** (route every op on a not-sticky folder to one pooled
  session, trusting RFC 3501 2.3.1.1's "UIDs MUST NOT change during the
  session"). RFC 4315 Section 3 and RFC 9051 Section 7.1 bind the UIDVALIDITY
  change to each selection, so reselecting on the pinned session still
  invalidates handles; Tenex does exactly that. Sparred and rejected
  2026-12-03.

- **Recurring inventory alone** (a new `CursorEstablishment` variant plus
  engine scheduling of repeated authoritative inventory). Removes the
  per-poll `Terminated`, but ships a cross-crate contract that still leaves
  the folder unreadable, and it may be the wrong scheduling contract: a
  retained-selection model (below) would want repeated enumeration within one
  generation, and a fresh authoritative inventory per poll destroys exactly
  the context being retained.
- **IMAP-local generation roll** (changes treats the UIDVALIDITY change as
  expected and emits Removed for every known old id plus Added for every new
  UID). Same unreadable-folder hole; its removals are only as complete as the
  cursor's baseline (legacy incomplete QRESYNC baselines exist); and retiring
  a generation before the new enumeration succeeds needs a partial-failure
  contract.
- **Identity bridge by Message-ID** (resolve a stale id with `UID SEARCH
  HEADER Message-ID`). Unsound: if A (Message-ID M) disappears and B carrying
  M arrives, the single new match is B, and a queued delete of A deletes B.
  Messages may lack a Message-ID or share one; SEARCH HEADER is substring
  matching; resolving on one selection and acting after another reintroduces
  the defect; after an uncertain COPY or move a single remaining match cannot
  say whether replay is safe. Uniqueness in the new generation does not prove
  continuity from the old one.

## Link plan

1. **Stickiness observation in the folder registry. Built (small).**
   The registry records unobserved / sticky-as-of-last-selection / not-sticky
   explicitly, separately from its optional partition ceiling. Successful
   selections publish both under one lock. Attempts are numbered on the held
   registry entry before awaiting SELECT/EXAMINE; an older completion cannot
   overwrite a newer successful observation. The same entry is retained across
   the await, so deletion/recreation cannot transfer observations to a new entry.
   Partition planning and live redemption checks retain their existing policy.
   Hermetic tests pin all three states, missing ceilings, both transitions and
   reversed completion order in both directions. No implementation work remains.
   Both new tests were ablated (not-sticky folded into unobserved, and the
   ordering guard removed) and each ablation fails them.
2a. **Engine generation retirement (general, not not-sticky-specific).** A
   sticky folder going from UIDVALIDITY G holding A to H empty has the same
   hole: `reset_scope_for_restart` deletes cursors, inventory emits no
   removal for A. Needs an explicit identity-replacement signal that works
   when H is empty and fences late G pages, hydration results and acks.
   The generation is opaque to the engine, so this does not depend on 2b and
   lands first. Ruled 2026-12-03 (see "Link 2a ruling"): a consumer-applied
   predicate announced by the establishment authority, no new trigger
   directive. Split into 2a-i (built) and 2a-ii (built 2026-12-03 under the
   durable lineage ruling; see "Link 2a-ii as built").
2b. **Retained-selection owner (settled shape, unbuilt).** Behind the
   `Account`: a budgeted set of held selections (SELECT read-write where
   granted), each owning a non-reused client generation carried in the ids and
   cursors it publishes; eviction, disconnect or deselection is expiry.
   Command leases are released between commands so an inventory producer
   cannot deadlock against a consumer hydrating through the same selection.
   Push (IDLE/NOTIFY) stays on its own session as a wake-up source and never
   feeds identity. Pool paths that retire or UNSELECT a member (push
   reservation, shared-budget reclaim, DELETE/RENAME) must expire the
   generation.
2c. **Route every lane through it**: inventory, changes (selected-state
   deltas inside the held selection), backfill, hydration, raw read,
   mutation (first dispatch, retry and read-back on one generation), search
   resume, native thread resolution. Activation is atomic per folder:
   publishing ids from a retained selection while any lane still opens a fresh
   one strands them. APPENDUID/COPYUID on such a folder name no usable
   destination id; draft create keeps succeeding without identity.
   Questions it must still answer:
   - Pool pressure: more not-sticky folders than sessions starves others if
     each holds a selection; eviction expires handles, so the model must say
     how a user reads an expired item and how queued mutations settle.
   - EXAMINE-then-SELECT for a mutation is itself a reselection; hold the
     selection read-write where mutation is expected, or handle the switch.
   - Routing: the selection outlives the inventory future, so ownership lives
     behind the `Account` interface, not inside one stream.
   - Generation retirement: use the contract from 2a for selection expiry;
     validate that every retained-selection producer uses the fence for its
     own generation, including backfill. Until this link lands, a folder
     that renumbers per selection begins a new scope lineage on every poll's
     restart: the consumer's copy is swept and re-delivered, and the purged
     backfill rows re-walk, each poll interval. A retained selection's
     client generation must stay stable across polls, or that churn stays.
   - Mutation campaigns: stale-generation failures become `BlockedByEngine`
     and a scope restart does not translate campaign ids; read-back and retry
     need the same treatment as first dispatch.
   This link may itself need engine/types changes. Remaining size: large.
3. **Engine/types scheduling contract**, only if 2c proves selected-state
   sync needs one beyond 2a. Repeated enumeration inside a live selection is
   allowed; a fresh authoritative inventory per poll is not the shape.

## Link 1 implementation decisions

- Order means attempt admission order on each registry entry, not wall-clock
  completion or UIDVALIDITY magnitude. Different pooled sessions have no shared
  server clock, and an epoch is an identity rather than a sortable version.
  A failed or cancelled newer attempt publishes nothing; the last successful
  observation remains usable. Numbering and publishing are short lock operations
  with no lock held over I/O.
- A successful selection without UIDNOTSTICKY records sticky even if UIDNEXT
  or UIDVALIDITY is absent; its partition hint remains absent. Stickiness is
  the server's selection observation, whereas a usable ceiling requires both
  numbers. Sticky promises no epoch continuity, and every partition redemption
  still validates its live epoch.
- The account retains the entry it numbered through completion rather than
  looking up the folder name again. A concurrently recreated folder starts
  unobserved; applying the old folder's result would violate that boundary.

## Link 2a ruling: consumer-applied generation predicate (2026-12-03)

Sparred to consensus with codex (session
01a23a07-8a75-7721-8766-e6dd85202779, eight exchanges). The binding consumer
contract is in `reference/sync.md` ("Identity generations"); this section
keeps the reasoning and the plan.

**Ruling.** Retirement is a predicate, not a list. Each object id classifies
purely, from its own spelling, to (membership, identity generation)
(`Account::identity_generation`; IMAP: folder + UIDVALIDITY). An authoritative
`Change::MembershipGeneration { membership, generation }` makes the consumer,
in the carrying batch's transaction and in commit order, delete every edge of
that membership classifying to another generation and store the predicate;
every later edge write (stream or hydration) is refused at commit on
mismatch, admitted while no predicate is stored. "Remove all but current", not
"remove exactly G": a consumer that skipped an intermediate generation or
holds rows older than any cursor still converges. No engine object index, no
row migration (legacy `imap1` and non-canonical ids classify), no new
recovery directive: a UIDVALIDITY mismatch stays `RestartScope`, and a
same-identity repair re-announces the same generation and sweeps nothing.
Product yardstick: an Outlook user whose folder was renumbered expects the
old messages gone and the folder to show what the server holds, and a message
opened from the old generation to be "no longer available", never a different
message.

**Authority = the scope's change-cursor lineage, and only the establishment
walk may change it.** The generation travels with the data that establishes
it, never as a separate record: a changes poll that observed G->H must not
commit "current = H", because the replacement walk can select I (G->H->I) and
an H record would contradict the data that follows. Inventory page stamps
(`InventoryBatch/InventoryCompletion::identity`) are evidence of which
selection supplied a page, not authority: a backfill partition selected under
I while fusion established H would otherwise sweep H.

Rejected on the way, each with a counterexample: an engine membership index
(duplicates the consumer store, still needs the write fence); an
event-only wipe followed by cursor deletion (missed delivery loses the
evidence; a late G hydration reinserts A); a changes-observed durable record
(G->H->I); per-page authority (H fusion vs I backfill); announcing only on
checkpoint batches without stamping fusion pages (page-1 H items refused
before the predicate arrives); ordering establishments by walk-attempt number
(allocated before SELECT, so attempt 10 can select after attempt 11).

**Split.** The sweep is destructive, so any announcement published without
exclusive establishment ownership can roll a consumer back and delete rows no
later announcement restores (deferred-attach fusion and reattach staged
fusion both establish a cursorless scope under one scope fence today). So:

- **2a-i (built 2026-12-03, emits nothing).** Types: `IdentityGeneration`,
  `MembershipGeneration`, `Change::MembershipGeneration`, the two `identity`
  stamps; `Account::identity_generation` / `cursor_identity` (exempt, pure,
  live after close); `SyncEngine::identity_generation`. IMAP: classifiers
  over every decodable id spelling and folder cursors; every inventory page
  and completion stamped from the walk's one selection, empty walks included.
  Tests: `ids_and_cursors_classify_to_their_folder_generation`, the stamp
  assertions in `scripted/inventory.rs`, and
  `an_identity_stamp_publishes_no_membership_generation` (engine boundary).
  All three ablated and bite.
- **2a-ii (built; the plan as written before the durable lineage ruling,
  kept for the reasoning; "Link 2a-ii as built" records where the build
  differs).**
  A. Per-scope establishment owner, shared by live and staged registries,
     taken before the provider inventory or resume stream opens and held
     through the last send and the cursor install, by run_establish (every
     caller: restart, establish-if-absent, reattach) and the deferred-attach
     worker. One lock order: owner before scheduler admission everywhere, no
     admission permit held while waiting, no permit reacquired while holding
     it. Released before any reopen-lock path or `EstablishIfAbsent`
     request; acquisition shutdown- and pause-aware, revalidating fence,
     lifecycle and whether establishment is still needed after the wait.
  B. Published-identity register per scope plus the active-owner bit, both
     under the coverage lock in the critical section that checks the scope
     fence and sends, checked before any progress claim is minted (today
     `publish_page` registers before its final send check). Never cleared by
     a fence raise, failed establishment or reattach cutover; bootstrap only
     for a genuinely uninitialized scope with no owner active.
  C. Fusion (owner) announces on every page and on its checkpoint-bearing
     completion (the separate `publish_page` Done path; terminal signal
     preserved; an empty folder gets one checkpoint-bearing publication),
     one identity per attempt, terminal cursor identity must equal the stamp,
     else scoped `AccountContract`. Live poll and push reconcile repeat the
     input cursor's `cursor_identity` on every batch and on checkpoint-bearing
     `Done`; an output cursor of another identity is `AccountContract`;
     `publish_if_drive_generation` must not install the output cursor when
     the send was refused. Backfill captures the lineage at walk entry from
     the registry cursor, requires every page and completion stamp (the
     engine-minted completion marker included) to equal it, repeats the
     announcement, and is refused with no progress otherwise.
  D. Refusal wakeups: a live drive refused while an owner is active yields and
     retries when the owner exits; with no owner, the installed cursor
     disagrees with the published identity and needs `RestartScope`.
     Backfill distinguishes a stale plan (replan now) from a registry cursor
     that disagrees (wait for re-establishment). Reattach cutover rejects a
     staged cursor disagreeing with the register and queues establishment. An
     owner that announced and then failed before installing leaves an owed
     establishment.
  E. Backfill completion rows bound to the identity they were proved under,
     through selection, compaction, the writer's cached completion and
     permits; or atomically discarded when establishment announces a
     different identity. Same-identity repair keeps them.
  Acceptance (hermetic): cache A under G, miss the first announcement, then
  only a later H progress publication for an empty folder with a G hydration
  write queued: A removed, write refused, no old producer restores G;
  allocate attempt 10, let 11 select G, then 10 select H: the consumer never
  sees H followed by G; single-permit deferred/reattach overlap (no
  deadlock); H published, then cutover or abort with a staged G cursor: G
  cannot send and H still reaches an installed cursor; H fusion with an I
  backfill under the same fence; same-identity repair sweeps nothing.

**Out of scope, agreed.** A checkpointless page lost to ring lag followed by a
later checkpoint is the pre-existing lag contract (reconcile from the last
acknowledged checkpoint), not something retirement creates. A replayed
prior-attachment receipt rewinding the durable cursor is independent of
generations (filed in `notes/todo.md`); it cannot regress the consumer
predicate because a G-lineage drive against an H server fails validation
before publishing.

### Durable lineage ruling (2026-12-03)

Sparred to consensus with codex (session
01a23a26-930d-7002-869a-00b00c340a94, four exchanges plus a drift check).
Answers the handback below.

**Ruling: persist establishment authority before the first destructive send,
as a lineage, and bind every durable write to it.**

- D1 Store. Per scope a `ScopeLineage { id, generation }`, where `id` is 128
  random bits minted per generation change (probabilistic non-reuse; never a
  counter, so an account clear cannot make an old id reappear). One new atomic
  store operation begins a lineage: write the lineage and the ledger, delete
  every backfill row of the scope, optionally delete the change cursor. A
  read returns it; `clear_account_checkpoints` clears it. Providers whose
  `cursor_identity` is `None` never get one.
- D2 The writer owns the lineage and mirrors it into the coverage ledger in
  three states (unknown, loaded-absent, present). Beginning validates the
  owner's expected fence, retires the scope's publications, raises the fence
  and marks the mirror unknown in one coverage critical section; after the
  store write it reconfirms currency before publishing the new lineage and
  hands the owner the fence it minted. A failed begin leaves the mirror
  unknown and persists the debt it retired. The account clear marks every
  mirror entry unknown. Unknown authorizes no send, no ack and no bootstrap.
- D3 Receipts carry the lineage id they were minted under (ack token wire
  version 4). The writer refuses a checkpoint whose receipt lineage differs
  from the scope's, before claim lookup or proof ingestion, live or replayed;
  a lineage-less receipt for a scope that has a lineage is refused (one-time
  reprocessing after upgrade). Direct cursor writes (established, reattach
  insert) and backfill permits carry it too.
- D4 Fusion's first stamp decides: a generation other than the lineage's (or
  no lineage) begins a new lineage, deleting the cursor; an equal one is
  same-identity repair and keeps every row. A resumed stream whose first stamp
  differs from its input cursor's identity is dropped without publishing and
  the walk restarts fresh. A fresh `Ready` cursor carrying an identity is an
  `AccountContract` failure (a head cursor cannot reconstruct the baseline the
  consumer may lack); a stored `Ready` cursor is accepted when its identity
  equals the lineage.
- D5 Bootstrap: a stored cursor with an identity and no lineage begins one
  at the cursor's generation without deleting the cursor, which purges legacy
  backfill rows (one history replay per such folder). The old engine never
  announced, so the cursor is continuous with the consumer's rows. A stored
  cursor disagreeing with its lineage is condemned (restart).
- D6 Live and backfill publications capture the lineage id and fence with
  their input position and are registered only when both still hold; a live
  refusal raises `RestartScope`, a backfill refusal waits for
  re-establishment.

Counterexamples that shaped it: G->H->G (a record holding only the last
generation adopts a swept G cursor; a lineage id per begin does not); a
prior-attachment G receipt replayed after the purge (refused by lineage id
rather than by removing cross-attachment replay, which is a capability); a
resumed G inventory cursor whose resume selects H (skips H's prefix).

Agreed out of scope: a same-lineage replay restoring a position a reset meant
to discard (the filed prior-attachment-replay item; no sweep follows from
it); the repair acknowledgement lane (IMAP obligations are keyed by the full
id, UIDVALIDITY included, and `discharge_repaired` rejects proof older than a
reopened entry).

### Link 2a-ii as built (2026-12-03)

Built under the durable lineage ruling above; the contract is in
`reference/sync.md` ("Identity generations", "Checkpoint store"). Where the
build differs from parts A-E as planned, and why:

- A (owner): `PendingCoverage::establishment_owner`, a per-scope async mutex
  shared by the live and staged registries (they share the ledger). Taken in
  `run_establish` (restart, establish-if-absent, reattach) before the store
  read and any admission, and in the deferred-attach worker before admission;
  released at loop end before `EstablishIfAbsent` or recovery dispatch. The
  deferred worker skips a scope another establishment installed while it
  waited. Attach's `establish_one` takes no owner: nothing publishes yet.
- B (register): the writer's lineage map mirrored into the coverage ledger
  (`LineageGate`), admitted in `register_stream_in` and `with_scope_fence`.
  The planned active-owner bit is subsumed: a begin marks the gate unknown,
  and a live drive cannot run on the cursorless scope an establishment owns;
  any drive that outlives a begin or reset is refused by its captured fence.
- C (emission): as planned, with live drives fenced (they captured no fence
  before) and the announcement on a checkpoint-bearing `Done` carried by an
  announcement-only page just before it. Fusion's own announcement-only page
  precedes its terminal checkpoint, so an empty folder announces.
- D (refusal wakeups): simplified. A refused live drive asks for
  `RestartScope` (quiet when its drive generation is gone). A refused
  backfill page fails the partition onto the rescan ramp; the begin's new
  incarnation replans. A staged reattach cursor carries its lineage into
  `ReattachInsert` and is refused if another establishment began a newer
  one, which aborts that reattach attempt for retry. An owner that announced
  and failed before installing leaves durable state (new lineage, no cursor)
  that the next establishment walks; within the attachment the existing
  retry budget applies.
- E (completion rows): no generation tag on rows. A begin deletes every
  backfill row atomically with the lineage write, so every surviving row
  belongs to the current lineage; legacy rows are purged by the upgrade
  bootstrap (one history replay per folder that had a stored cursor).

A cold review (codex session 01a23a46-6d2b-7422-9a65-fd49d9aa1b0c) found
five P1 and three P2 issues in the first build. Fixed: an account clear marked
non-announcing scopes unknown and stalled them (now the mirror is dropped); a
begin's fence move made the owner's own retry read as superseded and stranded
the scope (now the minted fence is handed back, failed store write included);
a reattach skipped a scope the deferred worker installed and cutover dropped
it (now the live cursor is staged); a standalone drive announced without
authority (now only a drive with a control announces); an empty backfill
completion of another generation could conclude the walk; a fusion page
checkpoint of another generation could become durable. Filed in
`notes/todo.md`: reattach persisting a staged cursor before the consumer
commits its walk (predates lineages) and a control snapshot naming rows a
begin deleted. Accepted with an inline comment: a staged cursor retired by a
begin after its insert still cuts over and heals through the gate's restart.

A second cold review (codex session 01a23a51-6988-75a1-9fec-403fbf2955fe)
found four P1 and two P2 issues, all fixed: the reattach read the staged
cursor's lineage after releasing the owner (now `run_establish` returns it,
read under the owner); a deferred walk's engine error dropped the scope (now
it restarts through scoped recovery); a wedged deferred walk held the owner
that recovery paths wait for under the reopen lock (now the deferred worker
holds it preemptibly and every `run_establish` preempts it); a provider batch
could carry its own retirement past the gate (now a contract violation); a
failed begin kept completion evidence for rows it may have purged; folder-less
scopes gained a lineage read on every first acknowledgement. Its P3 - making
`PagePublisher::publish_page` crate-private removed a public door - was
reverted: it stays public and announces nothing. Not pinned by a hermetic
test: the round-1 reattach staging of a scope another establishment
installed, the round-2 owner-held lineage read, the deferred worker's restart
dispatch, the failed begin's evidence drop and the folder-only ack read; each
is a short, reviewed branch.

A third cold review (codex session 01a23a5a-3345-7fd0-b3d5-fd3bd2eec2b6)
found four P1 and two P2 issues. Fixed: a reattach released each scope's owner
before its cutover, so a deferred walk could begin a lineage under a staged
cursor (now the reattach holds every owner it took until the attempt ends,
which closes the G->H->G staged-cursor case too); a preemptible acquirer
could take the owner after a preemptor sampled the holder slot, and the
deferred worker held the owner through admission and a throttle sleep (now a
pending-preemption count cancels late holders, admission races preemption,
and the owner is released before sleeping); the public page door forwarded a
caller-built retirement (now refused). Documented rather than fixed: a
receiver joining between the announcement page and the terminal checkpoint
(the pre-existing prefix gap across receiver replacement; the repeated live
announcement closes it). Filed: a fusion page checkpoint naming another scope
(predates lineages).

A fourth cold review (codex session 01a23a63-b3d1-7233-b297-cb8fa1b7e31a)
found two P1 and three P2 issues. Fixed: a scope discovered twice made a
reattach wait on an owner it already held (now each scope is established
once); a resumed walk began a lineage over a present lineage of another
generation (now it restarts the scope; only a pre-lineage resume may begin);
a condemned cursor's reset moved the fence without handing it to the retry;
`publish_unacked` forwarded a caller-built retirement. Accepted: a pre-v4
receipt replayed between a legacy cursor's read and its bootstrap can leave
another cursor paired with the bootstrapped lineage; the next attach condemns
that pairing and walks the scope fresh. Filed with its fusion twin: a live
batch whose checkpoint names another scope.

A fifth cold review (codex session 01a23a69-fe71-75c1-8b30-267115bc8fa6)
found three P1 and three P2 issues. Fixed: a condemned stored resume position
failed every reattach attempt until the account paused (now `run_establish`
deletes the row it resumed when the walk asks for a restart); a reattach
superseded by a deferred begin skipped a scope nothing else would establish
(now it retries once under the moved fence); a drive handed a retained cursor
could mint a current-lineage receipt for a retired position (now only a drive
with a registry generation announces); a condemned reset's fence was lost when
the reset itself failed; `publish_acknowledgeable` and `publish_backfill`
forwarded a caller-built retirement. Filed: concurrent standalone fusions of
one scope (predates lineages).

A sixth cold review (codex session 01a23a70-dfe9-7ec3-b290-24ceb9829ad2)
found two P1 and three P2 issues. Fixed: a public caller pairing a current
drive generation with a kept cursor could mint a current-lineage receipt (now
the drive checks its input is the registry's cursor); a folder `Ready` cursor
naming no generation bypassed a present lineage (now condemned). Accepted with
reasons in `reference/sync.md`: an aborted reattach leaving its retirement in
force (server truth, scope back where it was), a deferred cursor laid over a
newer staged one (refused at first publication, restarts), a pre-v4 receipt
replayed after an account clear (provider generation check restarts the
scope). The findings by this round were public-API misuse and self-healing
interleavings rather than defects of the engine's own paths.

A seventh cold review (codex session 01a23a77-ce5c-70c3-962b-e3169d6fe1ec)
found three P1 and one P2, and the review loop stopped there. All three P1
are low-level public doors through which a caller hands the engine a position
from outside its lineage bookkeeping (a kept resume cursor into standalone
fusion, a control-less drive over a gated delivery, the direct-store backfill
writer); none is reachable from the engine's own paths, and guarding versus
narrowing them is a public-surface ruling outside this link (narrowing removes
capability). The P2 (reattach inserting after a deletion fence) predates
lineages. All four are filed in `notes/todo.md` with their evidence. Also
noted, not filed: a folder `Ready` cursor naming no generation now costs one
lineage read, which a failing store turns into an establishment failure.

Tests (hermetic, each ablated and biting): the `multiplexer::fusion`
`lineage_tests` module (empty renumbered folder; same-identity repair;
G->H->G replay and staged insert; resume mismatch; live drive announcement
and refusal after a begin; writer mirror), `ready_lineage_tests` in
`engine/establish.rs` (fresh-Ready contract, upgrade bootstrap, condemnation),
`an_establishment_waits_for_the_scope_owner_before_it_reads_or_walks`, and
`a_lineage_begin_purges_the_scope_rows_and_nothing_else`.

The handback that asked for the ruling, kept for its evidence:

- An authoritative checkpoint-free H page can commit the consumer's H
  predicate while the engine's durable cursor still names G. Process exit
  loses the coverage register. On attach a stored change cursor takes the
  `Establishment::Ready` path and can drive changes without going through
  fusion. To the new register this looks the same as a clean attachment at
  G. Treating the empty register as proof that no generation was published
  lets a provider that can produce progress under G reannounce G and sweep
  H. IMAP's UIDVALIDITY check normally catches this while the server is at
  H. The shared `cursor_identity` contract only classifies cursor bytes, and
  comparing equal input and output identities says nothing about the last
  consumer commit. Refusing all stored-cursor bootstrap needs a path that
  actually re-establishes authority, since a normal attach would otherwise
  keep driving its stored cursor.
- Existing completion rows have the same evidence gap. The sentinel in
  `backfill::marker` stores scope and progress with no generation.
  `CheckpointStore::get_backfill` selects one winner, completion outranks
  partial rows, and compaction can already have removed all the partitions
  that might have supplied evidence. `reset_scope_for_restart` preserves the
  sentinel. A completion proved at G and retained across a repair to H is
  indistinguishable from one proved at H once the durable change cursor
  names H. Adopting it as H can suppress a needed walk. Forcing one replay
  for untagged participating scopes would also replay valid completions.
  The writer's cached completion and issued permits must follow the same
  adoption rule as the store.

The ruling chose the first: persist authority before the first destructive
send.

### Pre-ruling notes (kept for the evidence)

- The engine has no object index. `InventoryBatch::removed` and
  `Change::ScopeChange` each require an object id. A cursor's known UID set
  cannot stand in for the consumer cache, which can contain objects omitted
  from legacy baselines and objects materialized before a page's ack. Empty
  replacement inventory supplies no ids to remove.
- The existing scope fences guard inventory, backfill and acknowledgement
  paths. They cannot retract a batch a subscriber already read. The
  `get_stream` and `message_hydrate` passthroughs take opaque ids and do not
  return a scope generation for the consumer's write. A successful G result
  can also have left the engine before replacement while its consumer write
  is still pending. Even rejecting every in-flight G ack leaves that write
  possible. Account incarnation checks are too coarse for a folder change.
- A candidate contract is an idempotent consumer-applied scoped retirement
  with an opaque retired identity, plus a generation check at the consumer's
  materialization transaction. For a folder, remove old folder memberships
  while preserving sibling memberships. Decide how existing untagged cache
  rows adopt this contract, how scope-aliasing producers and hydration
  identify the retired generation, and how consumers learn of a missed
  retirement after lag, resubscribe or process restart. A plain broadcast
  followed by deleting the old cursor loses the evidence needed for replay
  if the consumer misses the broadcast. Keeping a durable engine membership
  index is another option; it would still need a consumer write fence and
  a source for pre-existing rows.
- The replacement signal needs expected-old identity evidence, so a delayed
  G-to-H observation cannot clear H after recovery has started. IMAP can
  supply expected and observed UIDVALIDITY from changes validation; ordinary
  cursor repair still uses `RestartScope`. Decide how the retirement
  obligation survives reset failure and pause, and when backfill completion
  is cleared. Restart currently preserves backfill rows, so an old completion
  can otherwise suppress the walk that would establish H.

The original acceptance cases (G with cached A to empty H, same-identity
repair, old backfill and fusion pages, a late G ack, hydration after
retirement, repeated or stale observations, missed delivery) are folded into
the 2a-ii acceptance list above.

## Product decision (yardstick)

What a user sees on opening a message whose handle expired: an enterprise
Outlook user who opens a message that moved out from under them sees the
cached copy if one is held, and otherwise a "no longer available" item while
the folder refreshes, never a different message and never a password prompt.
So an expired handle yields the stale-generation result (`CursorInvalid`,
`RestartScope`, which already triggers the immediate folder refresh
`reference/sync.md` describes for direct reads), and a queued mutation on it
fails rather than being rebound by guess. The admission guard delivers only
the error part: no cached-body fallback exists, and the refresh is the
engine supervisor's best-effort reaction to `RestartScope` on direct calls,
not a guarantee. 2b/2c must keep the error and own the rest. Record at the
code when 2b lands.

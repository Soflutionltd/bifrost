# IMAP UIDNOTSTICKY folders: design chain

Status: links 0 and 1 built, plus the admission guard (below); the access
model is settled (retained selection) but unbuilt. Link 2a's retirement
contract is ruled (below, "Link 2a ruling"); its evidence half (2a-i) is
built, and its engine emission half (2a-ii) is next.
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
   directive. Split into 2a-i (built) and 2a-ii (next link).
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
     own generation, including backfill.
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
- **2a-ii (next link, must land whole).**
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

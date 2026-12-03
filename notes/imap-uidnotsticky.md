# IMAP UIDNOTSTICKY folders: design chain

Status: links 0, 1, 2a (both halves), 2b, 2c and 3a built, plus the
admission guard (below). The engine emits `MembershipGeneration` under a
durable scope lineage ("Durable lineage ruling"); a not-sticky folder is
served from a retained selection whose generation is stable across polls
("Link 2b/2c ruling"), and slots rotate fairly when such folders outnumber
them ("Link 3 ruling"). Both halves of link 3b and links 3c-i, 3c-ii, and 3c-iii-a
through 3c-iii-c are built. Both halves of link 3d are built. Smaller gaps
are listed under "Not built".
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
2b. **Retained-selection owner. Built 2026-12-03 together with 2c; see
   "Link 2b/2c ruling" for where the build refines this text.** Behind the
   `Account`: a budgeted set of held selections (SELECT read-write where
   granted), each owning a non-reused client generation carried in the ids and
   cursors it publishes; eviction, disconnect or deselection is expiry.
   Command leases are released between commands so an inventory producer
   cannot deadlock against a consumer hydrating through the same selection.
   Push (IDLE/NOTIFY) stays on its own session as a wake-up source and never
   feeds identity. Pool paths that retire or UNSELECT a member (push
   reservation, shared-budget reclaim, DELETE/RENAME) must expire the
   generation.
2c. **Route every lane through it. Built 2026-12-03 (the questions below are
   answered in "Link 2b/2c ruling")**: inventory, changes (selected-state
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
   2c found that steady-state sync needs none: a Held cursor is an ordinary
   change cursor. What remains for this link is capacity: fair rotation when
   more folders renumber than there are retained slots needs a
   park-and-requeue outcome outside scoped recovery (the 300 s cumulative
   repair wait budget defeats a timed retry; see "Link 2b/2c ruling").
   Handed back for a capacity and visibility ruling (see "Link 3
   handback"), then ruled and split (see "Link 3 ruling"): fair rotation
   needs no engine outcome, because a folder without a slot falls back
   rather than being refused.
   3a. **Fair rotation inside `RetainedSelections`. Built 2026-12-03.**
   3b. **Provider-raised wake for a granted waiter.** Latency only. Split
       at the account boundary because publishing slot readiness and
       consuming it across engine attachment and scope lifecycles can be
       built and verified independently.
       - **3b-i, built.** `Account::scope_wakes` exposes an optional,
         bounded, future-only stream of advisory scope hints. IMAP sends
         one when a queued folder that missed a slot has a claimable
         grant, after any prior selection's teardown returns its session.
         The provider does no work for a subscriber and polling is still
         the fallback. The hermetic transcript
         `a_granted_waiter_wakes_once_its_slot_can_be_claimed` covers
         silence during the old lease, oldest waiter delivery, and claim.
         Removing the send failed the transcript at wake receipt, and
         restoring it passed.
       - **3b-ii, built.** The multiplexer subscribes on initial attachment
         and switches to the installed account's stream after cutover. One
         pending hint per poll task brings forward the usual admitted drive.
         Account generation, drive generation and lifecycle epoch fence it
         through admission. A one-shot cursor still requests establishment
         through ordinary recovery. A due poll absorbs a pending hint, and
         scopes without live poll tasks fall back to the usual scan and
         polling. Hints name only a scope, so the lifecycle stamp is taken
         when the engine receives one. This is sufficient for an advisory
         poll through the current cursor. The paused-clock test
         `scope_wakes_resume_deferred_changes_and_follow_account_cutover`
         covers establishment before scheduled polling on both incarnations
         and retirement of the old stream. Removing wake delivery failed
         the initial establishment deadline. Keeping the old subscription
         at cutover failed the retired-stream assertion.
   3c. **Park a waiting folder that already had a turn.** A churn
       optimization: instead of a one-shot re-walk (new lineage, consumer
       sweep and redelivery) every poll while it waits, keep its last
       committed rows and skip the walk until its grant. Needs the engine
       park-and-requeue outcome and every requirement the handback lists
       (lifecycle and incarnation checks, no owner or admission held while
       parked, wakes for grants and pool pressure). Split at the provider
       boundary and at cursor ownership:
       - **3c-i, engine outcome for installed cursors. Built.** A default
         `Account::defer_changes` check at the admitted live drive boundary
         leaves the installed cursor as the retry obligation. No recovery,
         reset, publication or resource owner persists across the wait.
         Polling and grant hints use the existing lifecycle and incarnation
         checks. The poll cadence bounds rechecks when a physical session
         returns without a hint. Push skips that scope and serves siblings.
         The paused-clock scope-wake test now also covers an initial miss,
         a scheduled miss with the same cursor, and resumption by a grant
         hint before the next poll. Bypassing the deferral for a waiting
         provider opened its changes stream and failed the test; restoring
         it passed.
       - **3c-ii, IMAP waiter policy on live drives. Built.** A completed
         retained inventory records eligibility on the registry entry after
         its terminal send, so a one-shot walk or a replaced incarnation
         cannot inherit it. The owner queues or renews a waiting folder
         and defers its installed cursor only while capacity is missing.
         A live selection drives normally and readiness lets an expired
         cursor take the ordinary restart and lineage path. Readiness
         requires a claimable logical grant and two available data sessions
         before checkout, matching establishment's requirement for a spare
         after checkout. The snapshot reserves nothing. The same physical
         check gates grant hints, and a scheduled recheck sees an ordinary
         session return without a hint. First visibility and zero slots keep
         the fallback. The scripted tests cover first listing, a live
         cursor, draining and busy sessions, later establishment, and
         replacement of a folder incarnation. Removing the pool readiness
         check failed the busy-session assertion. Bypassing the completed
         walk requirement failed the replacement test's first-visit
         assertion. Both changes were restored.
       - **3c-iii-a, scoped recovery. Built.** A scope-based provider check
         shares IMAP's existing retained-capacity policy. RestartScope
         (including a foreground read's stale-generation recovery) and
         establish-if-absent check before reset. With an installed cursor
         the ordinary poll remains the retry obligation. Without one the
         existing parked-scope lane re-offers establishment every 30 s
         while running, stamped with lifecycle epoch and account
         incarnation. A timer also covers physical session returns that
         produce no wake. Checks spend no repair budget and the wait
         holds no reopen lock, activity or establishment owner.
         The paused-clock regression drives a cursorless read recovery
         past the repair budget, then verifies a deleted scope stays
         absent and account replacement discards the old retry.
         Removing the restart capacity check opened establishment on
         the first miss. Removing the incarnation check established on
         the replacement. Both ablations failed and were restored.
       - **3c-iii-b, deferred attach. Built.** The deferred inventory
         queue keeps the Start/Resume item and its scope fence, stamps a
         capacity miss with the current incarnation, and moves the item
         behind runnable siblings until a 30 s recheck. Using the worker's
         queue preserves the numbered-subscriber gate and leaves no scope
         owner or admission held during the delay. A completed schema clear
         parks capacity misses in the supervisor's existing scope lane
         with an establishment-only obligation, since the clear already
         paid the reset cost. The paused-clock tests cover continued
         sibling progress, the saved Resume cursor and a schema retry
         under the fence the clear left. Bypassing each capacity check
         opened establishment on its first miss and failed its test.
         Both checks were restored. An unrelated queued attach item
         invalidated by a schema clear still takes the existing
         supersession path. The redundant scope reset on that path is
         filed in `notes/todo.md`.
       - **3c-iii-c, reattach. Built.** Reattach consults the replacement's
         capacity check for discovered scopes without an installed cursor.
         It stages misses with the topology, holding their establishment
         owners through the swap so the old deferred worker cannot install a
         cursor that cutover would discard. If the worker finished first,
         its live cursor carries over. The misses never claim provisional
         rows. After cutover they recheck on the existing 30 s parked lane,
         bound to the installed account generation and scope lifecycle epoch.
         They resume through normal establishment without an initial reset,
         because a saved position has not been condemned. The existing
         schema recovery still applies if establishment finds an unreadable
         row. Abort drops the staged obligations. Deletion and later
         cutovers invalidate the retry. First visits and zero slots remain
         under the replacement's IMAP capacity policy. The tests cover
         sibling progress, live and stored cursor preservation, deletion,
         later cutover and abort. Bypassing the replacement capacity check
         made both new tests fail at the premature-establishment assertions.
         The check was restored. The shared supervisor's bounded
         undelivered inventory retries are filed separately in `notes/todo.md`.
   3d. **Foreground priority.** Ruled (see "Link 3d ruling"): the rotation
       ruling is amended with a bounded bypass. Split at the account
       boundary:
       - **3d-i, provider policy. Built.** `Account::set_viewed_scopes`
         (default no-op, admission exempt, records only). IMAP binds each
         folder to its registry incarnation; the next grant goes to the
         oldest viewed ungranted waiter unless an older ungranted waiter it
         would jump was already jumped; the grant commits the marks and
         moves the grantee in front, so claims and wakes follow grant
         order. A failed claim's requeue now ends its reservation under the
         same lock. Tests (each ablated and biting):
         `a_viewed_folder_jumps_each_older_waiter_at_most_once` (bypass
         mark ignored),
         `a_view_cleared_before_a_vacancy_leaves_the_oldest_waiter_first`
         (grant committed when no slot was free),
         `a_viewed_folder_claims_the_first_slot_that_comes_back` (grantee
         not moved). Not pinned by a test: the atomic requeue.
       - **3d-ii, engine door. Built.** `SyncEngine::set_viewed_scopes`
         synchronously replaces the installed account's view set. An empty
         slice clears it. A short slot lock orders updates with each other
         and with the account and topology swap. Updates during staging go
         only to the installed provider. Cutover forgets the previous set,
         and the consumer asserts the view again against the replacement
         topology. Mailbox names alone cannot prove folder continuity, so
         staged establishments run without replaying views. Newly viewed
         scopes use the existing coalesced poll wake with account, drive
         and lifecycle stamps. This lets an open folder check capacity
         before its next scheduled poll through ordinary admission and
         deferral. Cursorless scopes keep their existing inventory or
         recovery obligation. The engine uses the lifecycle epoch to
         recognize a fresh assertion for a recreated scope.
         `viewed_scopes_wake_only_newly_viewed_live_polls` failed without
         enqueueing the wake. `viewed_scopes_stay_on_the_installed_account_during_reattach`
         failed without forgetting the old set at cutover, because the
         replacement saw no early poll on the first fresh assertion.
         Both changes were restored. No further implementation link is
         needed for the view signal. The lack of a general consumer
         notification for automatic replacement is filed separately in
         `notes/todo.md`.

## Link 3 ruling (2026-12-03)

Sparred to consensus with codex (session
01a23b2c-7a01-7943-a447-7b5a2df2d9f6, four exchanges with a drift check).
Binding description: `reference/imap.md` "Retained selections" (Capacity,
Rotation); the reasons are here.

**Shapes considered.** (A) the handback's engine park-and-requeue: a
capacity miss parks a scope obligation outside recovery and wakes it. (B,
chosen) rotation inside `RetainedSelections` with today's fallback: a folder
without a slot is never refused, so no repair budget is spent and the 2b/2c
reason for rejecting timed rotation (losers refused with a throttle exhaust
the 300 s budget) does not apply; the residency floor answers the other
reason (LRU ping-pong). (C) B plus later engine parking, as a churn
optimization: written back as 3c.

**Rulings.**
- First visibility: keep the one-shot listing, at zero slots and at positive
  capacity. Parking before the first walk shows a populated folder empty and,
  at zero slots, forever. An Outlook user expects the folder to list its
  mail; an item that opens as no longer available until the folder's turn
  beats an empty folder. Zero slots is unchanged.
- The readable turn counts from delivery, not SELECT: 10 minutes after the
  first completed inventory walk on the generation (never reset by later
  walks, which could hold the slot indefinitely), or 30 minutes after
  establishment for an entry no walk completed on. An entry with a minting
  lease (any lease not naming a generation: inventory, search, thread
  expansion) is never a victim, registered under the lock that pins it, so
  a walk is never cut off mid-publication (its ids would be unredeemable
  while it still sends them).
- Rotation is decided by the owner on every lookup and sweep, never timed by
  the claimant: claimant-timed eviction starved a waiter whose polls kept
  colliding with the holder's short leases. A vacancy becomes a grant for the
  oldest ungranted waiter, held until that waiter claims it, so the
  opportunity cannot be taken by another folder. A grant whose waiter's
  establishment is under way counts once.
- Unserviceable heads cannot block the queue: a failed claim SELECT sends
  the waiter to the back; sticky removes it; 60 minutes without asking,
  incarnation replacement, or barrier coverage removes it. A physical miss
  (no spare session) keeps place and grant; fairness is promised only when
  the pool admits a retained session (the filed busy-session dependency).
- Teardowns are findable by folder name until their session is back, and a
  barrier covering one waits for it unless a lane still holds it (codex found
  that rotation, like the existing idle sweep, otherwise lets a rename go out
  while the evicted session is still selected on the name). This also closes
  the idle-sweep interleaving.
- `IDLE_RELEASE` raised from 30 to 60 minutes: it equalled the engine's
  default `poll_max`, so a quiet held folder backed off to 30 minutes could
  be released between its polls, contrary to the comment claiming "longer
  than any poll interval".
- A missing wake costs latency, bounded by the waiter's poll interval.
  Direct-call `RestartScope` is best effort, so a click on a one-shot row
  is not a reliable wake either. Link 3b-i sends only claimable-grant
  hints: sending at reservation would race a draining session and could
  spend the wake on another fallback walk. A bounded advisory stream lets
  slow or absent subscribers leave retention and teardown independent.

**Built.** `retained.rs`: `Clock` (test skew), waiter queue with grants,
`rotate` in `sweep_idle`, `admits`, minting pins, `walk_completed` (called by
the retained inventory walk after its terminal send), teardown registry and
the barrier wait. Sweeper tick 5 minutes. Tests (hermetic, each ablated and
biting): `a_waiting_folder_gets_the_slot_once_the_holder_has_had_its_turn`
(residency floor removed fails it),
`rotation_never_expires_a_selection_a_minting_lane_is_using` (minting guard
removed), `a_rotated_slot_goes_to_the_oldest_waiter` (grants not reserved),
`a_barrier_takes_the_folders_it_covers_out_of_the_queue` (barrier dequeue
removed). Not pinned by a test (filed): the barrier's wait for an earlier
teardown, the waiter TTL and requeue-on-failure paths.

**Cold review** (codex session 01a23b3a-5d10-7fa2-94f8-8741560aeea9), one
round, stopping rule set up front (P1 and P2 fixed if verified, the rest
filed, loop ends). One P1 and three P2, all fixed: a barrier judged a
teardown busy by pins, but a lane can be pinned without holding the gate (it
is still acquiring, or has dropped its guard), so a rename could go out over
a session still selected on the name; granted leases are now counted under
the state lock at the grant and the barrier waits unless one is counted. A
walk on a replaced incarnation overwrote the current waiter's incarnation
(losing its place or inheriting the old one's), and a lapsed waiter renewed
its place before the prune: a stale asker now records nothing, and another
incarnation's or a lapsed place is not inherited. A folder found sticky on
the ordinary path kept its grant: waiters whose incarnation was last
observed sticky are pruned. A refused edit's barrier left covered waiters
queued: the barrier dequeues them at once. Two P3 test gaps are filed.

## Link 3d ruling (2026-12-03)

Sparred to consensus with codex (session
01a23b7b-9be1-7b92-9080-1df6ff30edcd). Binding description:
`reference/imap.md` "Retained selections" (Viewed folders).

**Shapes considered.** (A) strict FIFO, 3d narrowed to claim latency:
rejected, because the 3b wakes already deliver claim latency, so 3d would
deliver nothing and drop the property it exists for. (B, chosen) a bounded
bypass in the provider behind a declarative account hook. (C) an engine
door that stores the view and reapplies it: needed for engine-only
consumers, written back as 3d-ii.

**Rulings.**
- The Link 3 rotation ruling is amended, not overturned: a vacancy goes to
  the oldest ungranted waiter, except that a viewed waiter goes first,
  jumping each older ungranted waiter at most once while it keeps its
  place. Product yardstick: an Outlook user expects the folder in front of
  them to become readable first, and every other folder still to get a turn
  however often the view changes. The guarantee is "at most one younger
  grant ahead of a continuously ungranted place"; an unclaimed grant, a
  draining lease, pool starvation or a holder still in its turn can still
  cost more elapsed time, as before.
- A jump is spent only when a grant is assigned (codex's counterexample: a
  sweep that marks B and finds no slot, then the view clears, would let C
  win a grant decided after the view ended).
- Claims follow grant order. Codex found that `admits` and
  `wake_claimable` enumerate grants in queue order, so with two grants and
  one returned session the jumped waiter would claim first. Granted
  waiters always form a prefix of the queue, so moving the jumping grantee
  in front of the waiters it jumped keeps queue order equal to grant order
  with no separate sequence.
- The setter records only, no sweep: a sweep can retire a holder, and
  `retire` spawns the release only on a Tokio runtime, which a synchronous
  UI caller need not be on. Rotation already runs on every lookup.
- Views bind to the registry incarnation at the call; an unknown folder
  makes no pending name-based view. Grants are never revoked; residency,
  minting pins, pool readiness, first visibility and zero slots are
  unchanged.
- A failed claim SELECT requeued the waiter, then ended its reservation
  separately; in between a sweep could grant it again while its grant was
  uncounted (it was still "establishing"). Both now happen under one lock.
  The requeued place starts without a bypass mark (codex, in the review of
  the build): the old place's protection does not move to the tail.

## Link 3d handback (2026-12-03, answered by the ruling above)

Decide whether viewing a folder should change who gets the next unassigned
slot, or only how quickly the viewed folder claims a slot it already owns.
Link 3d calls out the lack of an earlier grant. The Link 3 ruling explicitly
assigns every vacancy to the oldest ungranted waiter. With one slot, a holder
A whose turn has ended, and B queued before viewed folder C, granting C
first changes that ruling. Waking C alone cannot change it:
`RetainedSelections::rotate` assigns the slot to B and `admits` protects
B's grant. The existing provider wake is emitted after a grant becomes
claimable. Engine foreground priority applies to whole-account work admission
and provides no signal that C is being viewed. A stale-handle read can ask
for recovery but does not indicate whether or how long the consumer is
viewing that folder.

Suggested ruling for spar: allow the viewed folder to bypass older
ungranted waiters at most once per older waiter. Spend that allowance on
assignment, so repeated focus changes and a failed foreground SELECT cannot
repeatedly postpone the same older waiter. Keep existing grants, the
resident's turn, minting pins and actual pool readiness. If strict FIFO is
required, narrow 3d to claim latency and state explicitly that viewing a
folder cannot advance its place in line. An enterprise Outlook user expects
the folder they are viewing to become readable promptly, and other folders
still need a readable turn if the user repeatedly changes views.

For a grant-order change, settle the consumer signal's lifetime before
choosing the API: when leaving a folder clears the signal, whether
simultaneous views are represented, and whether committed account
replacement reapplies focus to a still-current folder. A signal attached to
an old folder incarnation must not promote a replacement that reuses the
same name. Scope-control and retention changes can be separate links if
needed once the contract is settled. Verify B and C on a single slot with
repeated focus changes, an existing grant, a draining lease, and deletion or
reattach before a queued signal can take effect. Keep first visibility and
the zero-slot fallback.

## Link 3 handback (2026-12-03, answered by the ruling above)

Decide when sync may delay first inventory for a folder waiting for a slot,
and what it should do when the account has no possible slot.

- The retained owner uses the session cap minus push capacity minus one
  ordinary session. Zero is a supported configuration. A slot-availability
  wait there has no producer. Parking all discovered not-sticky folders
  would hide their mail on first attach, contrary to the settled visibility
  ruling. Keeping the documented one-shot walk at zero preserves visibility
  but leaves its current per-poll re-walk and unredeemable ids. Making even
  zero-slot folders readable would require revisiting the session reservation
  and the ordinary-work dependency documented under "Retained selections" in
  `reference/imap.md`.
- At positive capacity, on a first attach with one slot and folders A and B,
  holding A for a useful reading interval means B could initially have no
  rows. Publishing B's existing one-shot baseline before parking preserves
  immediate visibility, but publishes handles the user can never redeem
  and requires a second lineage and baseline when B gets its turn. Parking
  before the walk avoids publishing those handles but delays B's first
  rows. After a folder has had a turn, the existing lineage can leave its
  last committed rows visible while it waits. Reads of retired handles
  still get the settled stale-generation error.
- A capacity miss can also happen with a nominally free slot:
  `RetainedSelections::establish` checks actual spare sessions before
  publishing. Busy ordinary sessions and another instance sharing the
  budget can prevent publication. An engine wait keyed only to release of
  a retained entry can miss all progress in that case. The existing busy
  session finding in `notes/todo.md` already records that dependency.

Suggested ruling for spar: keep the existing zero-slot fallback and scope
rotation to positive capacity. Decide explicitly whether the first queued
turn may delay visibility or owes a one-shot baseline, and what residency
condition gives each folder a meaningful readable turn under sustained
contention. Require a wake for physical pool pressure as well as retained
slot turnover, or a bounded readiness recheck outside the recovery budget.
Keep direct read and mutation failure semantics for expired ids.

Implementation constraints for the next attempt:

- The existing deferred-inventory worker has scope-local requeue machinery,
  but runs from the initial attach set and can finish. A rotated-out scope
  can first need a turn from changes, paused or running recovery, or
  reattach. Waiting inside those establishment calls can hold the reopen
  lock or a scope owner and stall sibling scopes or account replacement.
  Park a scope obligation with lifecycle and account-incarnation checks,
  release ownership and admission before waiting, and reuse the ordinary
  establishment and lineage path when it wakes.
- Test A and B on a single slot with repeated A polls and foreground
  requests, a lease still draining at turnover, a free logical slot with
  busy physical sessions, a parked scope deleted or superseded before it
  wakes, and zero slots. Check the first-visibility choice as well as
  readable turns and the absence of recovery exhaustion under contention.

## Link 2b/2c ruling (2026-12-03)

Sparred to consensus with codex (session
01a23ac4-8ef9-74f2-b946-76fad4cd68d8, four exchanges with drift checks). The
binding description is `reference/imap.md` "Retained selections"; this keeps
the choices and the reasons.

**Shapes considered.** (A) retention on a pool member, reused by affinity with
exclusive checkout per lane: an inventory walk holding the member across a
consumer send deadlocks against a hydration of the same folder, any other
folder's checkout silently expires it, and the waiter queue cannot wait for a
generation. (B, chosen) a dedicated owner of detached sessions, shared by
concurrent lanes under per-generation read leases. (C) session pinning:
already rejected above.

**Rulings.**
- Lease soundness rests on the driver's FIFO command order: a command
  submitted under a lease runs before the owner's UNSELECT even if its caller
  is cancelled; one not submitted never runs. Codex first asked for driver
  tokens per command and withdrew it: no standards path switches a live
  session to another mailbox without a client SELECT/EXAMINE/CLOSE/UNSELECT
  (BYE ends the session), and only the owner can send those on a held
  session. No driver change.
- Capacity is first come with no eviction for capacity. Timed rotation
  (evict the oldest establishment after a minimum hold, refuse others with a
  retryable throttle) was rejected: the engine's cumulative repair wait budget
  is 300 s, so a folder waiting out a 10 minute hold exhausts its retry budget
  and is left cursorless, and LRU-by-use eviction makes two folders invalidate
  each other's handles on every poll. A folder without a slot is served as
  before 2b. Idle release after 30 minutes without a lease frees slots held by
  folders that left sync. Fair rotation is link 3.
- Expiry is the stale-generation error (`CursorInvalid`, `RestartScope`), per
  the product decision below; the error is recorded at the code
  (`retained.rs` module docs) and in `reference/imap.md`.
- Changes inside a retained selection are a reconciliation scan (UID SEARCH
  ALL, then UID FETCH FLAGS) diffed against exact canonical flag sets stored in
  the Held cursor, not a 64-bit hash (a collision would suppress a change
  forever) and not an in-memory map (a cursor the consumer never acknowledged
  must replay against its own baseline). A UID whose FLAGS inventory never
  delivered owes an `Added`, since the consumer may hold no edge for it.
- A wire-epoch cursor meeting a live retained selection, and every
  wire-epoch strategy whose fresh selection reports UIDNOTSTICKY at an equal
  UIDVALIDITY, restart rather than compute a delta. This also closes the
  equal-value collision the admission guard left open in changes and search
  resume.
- A minting lane that discovers UIDNOTSTICKY on an ordinary selection releases
  it before establishing (holding it could wait on itself at a small cap).
- Hierarchy barriers are taken before the wire write and carried into the
  detached commit task; an establishment whose SELECT straddled any barrier
  publishes nothing.
- The retained walk sends pages only between FETCHes, so a shared session is
  never held mid-FETCH while the walk waits on the consumer.
- The poller's `ImapMessageRef` parses and redeems `imap3` refs through the
  owner (narrowing `parse` would remove a spelling the account accepts);
  `observe` and `list_uids` stay sticky-only.

**Built.** `account/retained.rs` (owner, leases, establishment, expiry,
barriers, slots); `imap3` ids, `imapthread3` handles and `FolderCursor::Held`
(tag 4) in `envelope.rs`; `PooledConn` leased and detached modes; routing
through `ImapAccount::checkout_walk` / `open_walk` / `open_minting` in
inventory, changes, get, message, blob (and the poller), message_targets,
mutate, search, compose; barriers in containers; close withdraws every entry.
Tests (hermetic, each ablated and biting): `scripted/retained.rs` (walk, poll
and read in one selection with no reselection; expiry restarts and refuses;
no eviction for capacity) and
`held_ids_threads_and_cursors_round_trip_under_their_generation`.

**Cold reviews.** Round 1 (codex session
01a23ae1-9382-7693-a9e2-772189ad0ef3) found five P1 and six P2, fixed: a
lease dropped on a session with an abandoned command now expires it (it kept
a stalled session and permit); a hierarchy barrier no longer waits on a busy
lease (a rename awaited by the consumer of a walk blocked on that consumer
deadlocked, and an overlapping barrier skipped its drain), following the
pool's rule for checked-out members; the retained walk takes only requested
rows; the Held poll takes membership from the SEARCH, so an unattributed
FETCH row is never a removal; establishment takes its read guard before
publishing, never evicts a live entry from an obsolete walk, waits for an
in-flight establishment of the same folder, and hands a failed read-write
SELECT back to the ordinary path; a mixed batch is redeemed in the live
generation. Filed: the million-UID ESEARCH cap. Round 2 (codex session
01a23ae8-3fe8-7b90-91df-22c90559b3b6) found three P1 and five P2. Fixed: a
retiring entry counts against the slots until its session is back (else a new
establishment could take the last ordinary session while a hydration waited
for it); every lookup sweeps stale incarnations and idle entries (a folder
LIST dropped kept its session); single-flight waits however late it finds the
reservation; the retained walk enumerates UIDs by SEARCH and fetches them in
groups merged per UID (a sparse UID space cost millions of empty bands, and a
repeated row became a second record); the poller reports an expired held ref
as `GenerationChanged`. Not fixed, with reasons: a concurrent `\Deleted`
between a destroy's SEARCH DELETED and its plain EXPUNGE on the shared session
is the same window two pooled sessions on one folder already have, documented
for every removal path; a batch mixing a live retained id with a valid wire id
after a folder turned sticky is filed. Byte metering of overlapping leases
(P3) is accepted. Round 3 (codex session
01a23af2-9b32-7a71-bbce-d0d84b7ab3b0) found two P1 and four P2, fixed: an entry
is counted as retiring under the lock that removes it (the count taken after
unlocking left a window for a new establishment); a deferred destroy record
carries the generation with the UIDVALIDITY, so a stale and a live id sharing
both UIDVALIDITY and UID are not both reported `MarkedDeleted`; an
establishment discarded after its SELECT closes the session instead of
parking it selected (a barrier on an ancestor may be renaming it); the
incarnation check happens under the publishing lock; the poller's `observe`
and `list_uids` answer a retained folder without a fresh EXAMINE; the Held
poll fetches FLAGS in groups like the walk; and (P3) canonical flags are
case-folded. Round 4 (codex session 01a23af7-fb99-70b1-a799-42d4516f7fcc) found
four P1 and four P2. Fixed: a selection is published only while another
session would serve ordinary work (two instances of one account share a
session budget, each counting its own slots); mutations on one retained
selection take turns, closing the SEARCH-DELETED-to-EXPUNGE window between
lanes sharing the session (mutation of not-sticky folders was refused before
this change, so the window was new there); a background sweeper releases idle
entries without any retention-aware call; search and minting lanes wait for an
establishment under way instead of racing it with an EXAMINE; a barrier waits
for establishments under its root, and every barrier is taken before the
edit's own checkout (delete included, which therefore ends the selection even
when refused as non-empty), since the establishment may be waiting for that
session; inventory again maps a checkout failure as account-level, not as a
share revocation. Not fixed, with reasons: an unsolicited `[UIDVALIDITY n]`
mid-selection is the server breaking the premise the spar converged on (UIDs
are stable within a selection; no driver-side UIDVALIDITY tracking); push
keeps its own session and SELECT by design, and its MODSEQ observations are
never read by a retained selection. Round 5 (codex session
01a23aff-18f2-7f31-8bd5-e664c2fd4470) found one P1 and five P2. Fixed: a
barrier closes an idle entry's gate synchronously (a barrier dropped before
its release future ran handed the gate back open to a pending lease); search
re-checks for a retained selection after its ordinary checkout, before it
sends an EXAMINE. Not fixed, with reasons: the P1 (two instances of one
account plus their push lanes exhausting a shared budget while a walk waits
on a consumer that waits on hydration) is the pre-existing shape of any
ordinary walk, which also holds its pooled session across consumer sends; a
rename racing an UNSELECT already in flight for a descendant is the pool's
precedent for sessions out of reach; the ESEARCH cap is filed; an expired id
whose fallback SELECT fails surfacing the SELECT error rather than the stale
generation is filed. Round 6 (codex session
01a23b04-6c7e-7010-a8b7-2a8f775fd571) found three P1, two P2 and a P3. Fixed:
search's re-check after its ordinary checkout no longer waits for an
establishment under way (it held a session that establishment could be
waiting for; the round-5 fix had introduced the wait); a lease re-checks that
its entry is still published after taking the read guard; and an ordinary
selection that reports UIDNOTSTICKY (no slot free) mints under a one-shot
generation no selection ever owns, so its ids and cursors are stale everywhere
instead of wire ids a later sticky selection with an equal UIDVALIDITY would
admit (this also closes, for minted ids, the "server drops the marker and
reuses the value" gap the admission guard left). Not fixed, with reasons: the
shared-budget exhaustion across instances is the round-5 class (push
carve-outs are per instance on a shared budget too), filed; the rename racing
a descendant's in-flight UNSELECT is the pool precedent again; a barrier
aborting an establishment of an unrelated folder (one epoch for all
barriers, P3) costs that folder one fallback walk and is accepted. Round 7
(codex session 01a23b0b-55b3-76a0-ac15-92731c77d14d) found one P1 and seven
P2. Fixed: an establishment returning an ordinary selection (folder now
sticky, or no spare session) checks the barrier epoch first and closes the
session if a barrier began; a folder that refuses SELECT but allows EXAMINE
is retained read-only; a mutation whose turn comes after another lane
abandoned a command on the shared session sends nothing. Not fixed, with
reasons: the P1 is the filed shared-budget class; the descendant-release race
and the expired-id SELECT error are repeats (precedent, filed); a fallback
search continuation that cannot resume matches the behaviour before this
change (a not-sticky resume was voided then too); the ESEARCH cap filing now
notes the fallback walk. Round 8 (codex session
01a23b11-5c9d-7c13-be3b-1dde1b6c63c2) found one P1 and four P2. Fixed: a
discarded establishment closes its session before its reservation ends and
wakes a waiting barrier; a lease re-checks the registry incarnation after its
read guard; inventory and native thread expansion re-check for a published
retained selection after their ordinary checkout (without waiting), as search
does. Not fixed, with reasons: the P1 (a retained folder leaving one ordinary
session that a sticky walk holds while its consumer awaits a hydration) is
the capacity trade of retention, the same wait as at `pool_cap = 1` today,
and is documented in `reference/imap.md`; a mutation sending after another
lane abandoned a command once its own check passed is a running lease
finishing on its granted selection, FIFO behind the abandoned exchange.
Round 9 (codex session 01a23b17-1d2c-7742-a5a5-cd333068e76a) found one P1 and
four P2. Fixed: a UID the SEARCH lists but whose FETCH row never comes is owed
(obligation, kept in the baseline) instead of certified absent by a complete
walk; the Held cursor tracks undelivered membership separately from flag
state, so membership is delivered once (a UID announced before its FLAGS is
updated, not re-added, when they arrive); barrier coverage compares wire
identity. Not fixed, with reasons: a minting lane sending EXAMINE when a
retained selection is published between its re-check and its SELECT is the
residual of a check that cannot hold a lock across I/O (one re-check already
narrows it); a read-write establishing SELECT consuming `\Recent` on a folder
that turned sticky follows from the read-write ruling (`\Recent` is gone in
IMAP4rev2 and is not an Outlook concept).

Stopping rule for the review loop, set after round 9: one more round; a P1 in
it is fixed if verified, its P2 findings are filed, and the loop ends. The
final round (codex session 01a23b20-ea41-7d33-bb16-ff71eba5dd4f; an earlier
launch was refused by the provider's content filter and produced nothing)
found no P1 and three P2. One deviation from the rule, with its reason: a move
from a folder retained on its EXAMINE could COPY and then fail its source
STORE, leaving a duplicate, a regression the round-7 read-only retention
introduced; a retained read-only selection now refuses every write before its
first command (one guard, pinned by the read-only transcript). The other two
are filed in `notes/todo.md` (wire ids of a retained folder still opening an
ordinary selection before failing; busy sessions keeping a folder from being
retained while a slot is free).

**Not built (later links or filed).**
- Fair rotation across more not-sticky folders than slots: built as link
  3a, with engine wake consumption in 3b and live drive deferral in 3c-i
  and 3c-ii. Cursorless scoped recovery is in 3c-iii-a and deferred attach
  and post-clear waits are in 3c-iii-b. Reattach is in 3c-iii-c.
  Foreground priority is in 3d-i and 3d-ii.
- Part handles carry no generation; when a per-part reader is wired, minting
  them on a not-sticky folder needs a held spelling (comment at `parts.rs`).
- UID-watermark polling (`observe`, `list_uids`) of a retained selection.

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
not a guarantee. 2b/2c keep the error, recorded at `retained.rs` and in
`reference/imap.md`; the cached-body fallback is the consumer's, and the
refresh stays best effort.

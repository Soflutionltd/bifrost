# Audit: sync work planning (scheduler, multiplexer, backfill, inventory walk)

Scope: `crates/sync/src/scheduler/`, `multiplexer/`, `backfill/`, `inventory_walk.rs`,
followed where needed into `engine/backfill.rs` (the actual backfill orchestrator),
`engine/backfill_bound.rs`, `engine/drive_start.rs`, `engine/attach.rs` (the deferred
inventory worker), `delivery/mod.rs` (page publication), the `Account` trait in
`crates/types`, and `crates/net` (priority, rate governor). Plans read:
`original-bifrost-sync.md`, `original-sync-engine.md`, `original-sync.md`,
`original-account-trait.md`. `reference/`, `docs/`, other notes and git history were
not read.

## Headline findings

1. **The inventory primitive the plans were built around is discarded at the engine
   boundary.** Both inventory front ends (backfill runner and fusion) publish an
   `InventoryBatch` to consumers as a synthetic `Batch<Change>` of
   `ObjectChange::Created { id }` plus removals (`delivery::publish_inventory` ->
   `inventory_walk::created`). `InventoryEntry.memberships`, `fingerprint`, `size`,
   `blob_id`, `thread_id`, `message_id`, `references`, `in_reply_to` never reach the
   consumer. The plan's whole argument for inventory ("20-hour cold start" avoided,
   "2-3 orders of magnitude cheaper than full-object fetch", "threading headers at
   inventory cost", "`memberships` is a Vec, not an Option... without this the engine
   cannot show folder listings") is lost: a consumer must hydrate every id through the
   `SyncEngine` passthrough to learn anything, which is exactly the cold start the plan
   set out to avoid. The passthrough comment (`engine/passthrough.rs`) even says "an
   inventory entry carries a fingerprint" - true of the trait type, false of what the
   engine delivers. This is the largest plan-versus-code gap in my scope and the one an
   enterprise user would feel (a 300 GB mailbox showing nothing usable until per-id
   hydration finishes, and every re-walk re-emitting `Created` for everything with no
   fingerprint to short-circuit on).

2. **Newest-first backfill, the plan's headline policy, is dead code in production.**
   `backfill/plan.rs` maps `Account::inventory_partitioning` to a plan. No production
   account advertises `TimeWindowed` or `PageCount`: JMAP, CalDAV, CardDAV, Gmail and
   Graph all return `Full` (Gmail/Graph via the trait default); IMAP returns `UidRange`
   for QRESYNC folders only. `time_windows`, `default_time_boundaries`, `page_windows`,
   `BackfillPlan::OpenPages`, `open_pages_resume`, `WindowMark` and the legacy page-row
   handling serve test stubs only. JMAP's own comment explains why it refuses
   positional partitions (deletion shifts make them lossy) - which means the plan's
   `PageCount` "JMAP optimization" was abandoned by the one protocol it was designed for,
   but its engine-side machinery was kept and grew.

3. **Resume inside a partition, as planned, does not exist.** The plan: "the
   partitioner reads the latest checkpoint per scope and resumes inside the partition
   that contains the checkpoint's `progress_marker`". The code: a `Fixed` plan's resume
   is binary (completion marker present: skip; otherwise re-walk every partition from
   the first). Every production plan is `Fixed` (`Full` or `UidRange`). So for every
   protocol, an interrupted backfill restarts from zero on the next attach, and a failed
   partition ends the walk and the 5s-to-5min retry restarts it from partition zero as
   well. The durable per-page backfill rows that the ack writer persists for fixed plans
   are, apart from the completion marker, never read by any production resume decision.
   For the plan's target (5M messages, "multi-hour campaign") this is a regression the
   plan explicitly designed against.

4. **The multiplexer the plans describe was not built; a different one was.** No
   most-active scope, no activity score, no hysteresis, no Inbox preference, no single
   IDLE holder, no single round-robin poller. Instead: one tokio task per cursor scope,
   each with an independent adaptive cadence (`spawn_scope_poll_inner`), a 1s registry
   scan that respawns missing tasks, and a provider-supplied advisory `scope_wakes()`
   stream (implemented by IMAP only) that pulls a scope's next poll forward. Scope order
   everywhere is provider discovery order; nothing in sync prefers Inbox.

5. **Graph cold start is serial across folders, in discovery order.** Every Graph scope
   is `EstablishViaInventory`, so all of them go through
   `run_deferred_inventory_establishment`, a single worker draining a `VecDeque` one walk
   at a time. A folder's live change tracking starts only when its own full initial delta
   finishes, so Inbox goes live only after every folder discovered before it has fully
   synced. An Outlook user on a large tenant mailbox would see no new mail in Inbox while
   "Archive" walks. The plan only required per-scope establishment; it did not ask for
   seriality, and nothing argues for it.

6. **Priority does not reach the network rate governor.** `Control` priority flows to
   `Account::set_priority` -> `Net::set_priority`, which stores it; the only reader in
   `bifrost-net` copies it into a child handle. The per-host token bucket (`net/rate.rs`)
   is strict FIFO. Where the bucket binds (Gmail quota), a Foreground request queues
   behind Bulk ones and the scheduler's ordering is undone one layer down. It is also the
   wrong granularity to fix by reading it: net holds one priority per account, while the
   scheduler deliberately runs one account's backfill a lane below its live work.

7. **Scale.** The sync crate is about 91k lines of `src` (inline tests included) plus 27k
   lines under `tests/`. My four directories alone are about 10k lines of production
   code against a plan that sketched perhaps 1.5k. Most of the growth is not features a
   user would see; it is delivery-loss, fence, generation and lineage bookkeeping added
   one race at a time (20 distinct generation/fence/epoch/revision/mark/stamp token types
   in the crate). Section 6 has the breakdown.

## 1. Kept, changed, or lost

| Plan decision | Status | Where |
|---|---|---|
| Scheduler is a gate, not an executor | Kept | `scheduler/mod.rs` |
| Four lanes Foreground > Normal > Background > Bulk, FIFO within | Kept | `scheduler/priority.rs` |
| Starvation floor, default 64, diverts one pull to lower lanes | Kept (relief serves Bulk then Background; Normal gets no relief against Foreground, as planned) | `PriorityLanes::visit_order` |
| Every worker loops `lane.pull -> budget.acquire -> run` | Changed: workers call `Scheduler::admit(account, priority, kind)` and get a permit; the `submit/pull` work-item path exists but nothing in the engine uses it | `scheduler/mod.rs`, `engine/drive_start.rs` |
| Preemption unit is the protocol batch | Changed: the unit is a whole drive (a changes drive, or a whole backfill partition, which for `Full` is a whole scope). A backfill pass gives its permit back only while parked on the backfill bound | `engine/backfill.rs`, `engine/backfill_bound.rs` |
| Backfill lane derived from account priority (Foreground caps at Background, Bulk at Bulk) | Kept, slightly generalized: Foreground/Normal -> Background, Background/Bulk -> Bulk | `WorkKind::priority` |
| Push reconcile always Normal | Changed: push reconcile runs at the account priority (`WorkKind::Sync`). No reason given against the plan's "bounded latency" concern | `scheduler/lanes.rs`, `push/reconciler.rs` |
| Budget: two-layer semaphore, per-account 8, global 64, mutation share 1/4 | Kept, with acquisition order reversed (per-account first, then global) so an account-local waiter never holds a global permit. Better than the plan | `scheduler/budget.rs` |
| Semaphore not token bucket; rate shaping lives in net | Kept and consistent across crates | `budget.rs`, `net/rate.rs` |
| `concurrency_hint` capability clamps per-account | Lost; nothing like it exists | - |
| Multiplexer: most-active scope holds IDLE, EWMA score, 25% hysteresis, Inbox tiebreak | Lost | - |
| Round-robin poller over non-active scopes, 5-minute full cycle | Changed to one task per scope, 60s initial, 30s floor, 30min ceiling | `multiplexer/mod.rs`, `types.rs` |
| Cadence: halve after two Advanced in a row, double after five no-change | Changed to halve on any single change; double after five kept | `Multiplexer::updated_cadence` |
| Per-scope cadence map on the multiplexer | Changed: local variable per task. `poll.rs` doc still claims the map; `PollSchedule` is dead | `multiplexer/poll.rs` |
| Fusion for `EstablishViaInventory`, cursor from terminal `Done` | Kept | `multiplexer/fusion.rs` |
| `Ready` scopes: changes and inventory in parallel | Kept (backfill orchestrator walks Ready scopes; fusion owns the others) | `engine/backfill.rs` |
| Per-scope, not per-account, establishment | Kept | `engine/attach.rs` |
| Output funnel: one broadcast per account, multiplexer sole producer | Changed: a `ChangeDelivery` gate with numbered receivers, observers, per-page publication registration, backfill flow control on reads. Multiple producers (poll tasks, reconciler, backfill, fusion, repair) | `delivery/` (another auditor's), used throughout |
| Partition policy configurable per account through `BackfillPolicy` / `BackfillStrategy` | Changed: no consumer policy; the `Account` advertises `InventoryPartitioning`. Arguably better (see 3) | `backfill/plan.rs` |
| Default time windows 7d/30d/90d/180d/365d then yearly | Kept as code, unused in production | `partitioner.rs` |
| `UidRange` chunk 5000 | Kept, used by IMAP QRESYNC folders | `plan.rs` |
| `PageCount` for JMAP | Kept as code, unused; JMAP refuses it | `plan.rs`, `jmap/src/sync/account.rs` |
| Clock skew measured once per session, partitions offset, `Warning::ClockSkew` | Lost. `BackfillConfig::clock_skew_warn` is documented in place as read by nothing | `types.rs` |
| Live/backfill interleave via `LiveSupersedes` | Changed: the type exists, the runner filters through it, nothing ever populates it, deliberately | `backfill/runner.rs` |
| Checkpoint at every partition boundary, resume inside the partition | Changed: a checkpoint per page (consumer-acked); resume only for the open-pages plan nobody uses; fixed plans re-walk | `runner.rs`, `plan.rs` |
| Inventory entries carry memberships, fingerprint, threading headers to the consumer | Lost at the engine boundary (headline 1) | `delivery/mod.rs`, `inventory_walk.rs` |
| `bifrost-sync` does not depend on `bifrost-net` | Changed: it does, for `BandwidthBudget` / `BandwidthMeter` / `BandwidthRegistry` | `Cargo.toml`, `control.rs`, `engine/` |
| `Priority` lives in sync's `control.rs` | Changed: lives in `bifrost-types`, re-exported by sync and used by net | `types`, `lib.rs` |

## 2. Argued or drifted

**Argued, and the argument answers the plan's own concern:**

- **Budget acquisition order** (per-account before global). Answers the plan's own
  "two big accounts should not starve each other" better than the plan's sketch, which
  held a global permit while waiting on a per-account one. Pinned by
  `account_waiter_does_not_hold_a_global_permit`.
- **Admission through a single dispatcher, never parking on the semaphore.** The module
  doc states the invariant ("nothing may park on the BudgetGate semaphore except the
  dispatcher") and why: parked semaphore waiters were outside the bounded lanes and
  restored arrival order in place of priority. That is a real improvement on the plan's
  `pull; acquire` loop, which has exactly the defect described (a pulled Foreground item
  waits on the semaphore behind an earlier Background one).
- **`LiveSupersedes` left unpopulated.** The type doc's argument is sound and directly
  overturns the plan: recording an id on broadcast records ids no consumer received, and
  suppressing the inventory copy of such an id is permanent loss. The plan's design
  would have dropped mail. The argument is good; keeping the unpopulated filter is not
  (section 3).
- **Account-advertised partitioning instead of a consumer `BackfillPolicy`.** The
  partitioner doc argues that only the account knows which dimension its inventory can
  be cut along. JMAP's comment shows why that matters: positional windows are lossy under
  deletion. This answers the plan's concern (pick a good partitioning) better than a
  consumer knob would.
- **Backfill flow control on consumer reads** (`engine/backfill_bound.rs`). The plan's
  "Slow consumers see backpressure as `Warning::LaggedBroadcast`" turned out to mean
  routine lag on every large cold start; the module doc records two designs and why the
  first failed. This answers the plan's own "Backpressure: stated bounded-buffering must
  be actually bounded" section.

**Drifted, with no point where anyone weighed it against the plan:**

- **The multiplexer topology.** Nothing in code or comments discusses most-active
  selection, hysteresis, or why per-scope tasks replaced a round-robin poller. The
  per-scope task model looks like the simplest thing that worked, and then accreted
  `ScopeToken` generations, `retire_stale_scope_token`, `ScopeWake` with three
  generations, park state, and a 1s respawn scan, each fixing a race the topology
  created (the `ScopeToken` doc describes one: duplicate poll tasks for one scope).
- **Serial deferred inventory.** The queue-of-one worker is not argued anywhere; its only
  ordering comment is about throttle waits.
- **Resume semantics.** The runner module doc states "A fixed plan restarts from its
  first partition" as a fact and moves on. The plan's resume-inside-partition goal is not
  mentioned. The justification offered elsewhere ("re-emitting acknowledged pages is
  idempotent, so the cost is re-work") is true for correctness and ignores the plan's
  reason for wanting resume: the re-work is hours.
- **Inventory content dropped.** No comment in sync acknowledges that `InventoryEntry`
  fields are thrown away; the one comment that touches it is wrong.
- **Push reconcile priority**, **cadence halving rule**, **clock skew**: each changed or
  vanished with no recorded reason.
- **Open-pages and time-window machinery kept and grown after no provider used it.**
  `WindowMark`, legacy marker rules (`LegacyComplete`, "legacy empty marker rechecks"),
  and the `Unmarked` legacy page row path were added for a plan shape no production
  account selects.

## 3. Is the drift fine?

**Scheduler: better than planned in the admission path, worse in its surface.** The
dispatcher design is the right answer to the plan's own concern and is the best-argued
code in my scope. Against it:

- The `submit` / `pull` / `try_pull` / `pull_next` work-item path, `WorkItem`
  (a boxed sync `FnOnce`), `LaneQueue` and `LaneShedPolicy` are unused by the engine.
  `LaneQueue` is a second, independent bounded-lane implementation beside
  `PriorityLanes`, with its own shed counter and a policy enum that only maps onto
  `OverflowPolicy`. A comment on `pull` says changing its signature was "tried and
  reverted" because it would remove a capability. A priority queue of synchronous
  closures with no tie to the budget is not a scheduling capability a consumer needs from
  a sync engine; it is the plan's original `WorkItem` shape kept alive by the deletion
  rule. This is the owner's call under the standing rule, but my verdict is that it
  should go, and the `pull` comment is an example of the rule protecting an artifact
  rather than a capability.
- Priority's effect is narrower than the API suggests. Each `(account, kind)` class races
  its own acquire, so priority orders requests only within one account's pool (plus the
  "better lane" re-plan). Across accounts the outcome is "whose budget frees first", and
  at the global semaphore, tokio FIFO. That is a defensible policy (per-account
  isolation was the plan's stated goal) but it means `Priority` is per-account ordering,
  not engine-wide ordering, and nothing documents that.
- `BudgetGate::acquire` is `pub`. A consumer that calls it breaks the scheduler's one
  stated invariant. It should be `pub(crate)`.

**Multiplexer: worse than planned on cost and user-visible latency, better on
simplicity of each task.** Per-scope tasks are easy to reason about individually, and the
`scope_wakes` hook is a reasonable generalization of "hold IDLE on the active folder"
(the provider knows what changed). But:

- With hundreds of folders, 60s initial cadence means a cold attach polls every folder
  every minute until each backs off (five no-change ticks to double). The plan's 5-minute
  full cycle was a deliberate cost bound for large enterprise filing trees. The cost
  lands on the IMAP connection pool and on Graph/JMAP request budgets.
- Without an Inbox or most-active preference, nothing ties poll frequency to where the
  user looks, except IMAP's wake hints. For Graph and JMAP the push path covers this
  (another auditor's scope), so the practical impact is IMAP without NOTIFY and accounts
  whose push is down.
- The per-scope task model is the source of a family of ownership races (tokens,
  generations, respawn scan). A single per-account poll loop owning a schedule, as the
  plan drew, would make most of `ScopeToken`/`retire_*` unnecessary.

Verdict: rewrite toward the plan's shape (one owner per account holding a schedule
keyed by scope, with an explicit "hot set" fed by push hints, provider wakes and user
focus), keeping `scope_wakes` as one input.

**Backfill planning: the pivot to account-advertised partitioning is right; what
happened after is wrong.**

- Making the account the authority on partitioning is better than the plan.
- Keeping `TimeWindowed` and `PageCount` planners, open-pages resume and the window-mark
  and legacy-marker machinery for shapes no account uses is worse: it is the most
  intricate resume logic in the crate and it guards nothing in production.
- The fixed-plan resume regression (headline 3) is the real defect. The plan was right.
  `UidRange` windows are computed downward from the current `max_uid`, so window
  boundaries shift whenever new mail arrives; aligning windows at UID 1 (or keying the
  durable row by a stable lower bound) would make a "resume after the last closed window"
  rule possible for IMAP, the one protocol that partitions.
- Newest-first is now a provider property. For IMAP QRESYNC it holds (UID descending).
  For `Full` it depends on each provider's enumeration order, which sync neither asks for
  nor documents. The plan's user promise ("near-complete recent state inside the first
  sync run") is therefore unowned.

**Inventory delivery: worse, plainly.** The plan was right that inventory must carry
memberships, fingerprints and threading headers to the consumer. The code built an
elaborate coverage/proof system around inventory pages and then delivered ids only. The
fix is to give the consumer the entries: a `Change` variant (or a parallel event) that
carries `InventoryEntry`, with the checkpoint still riding the same batch.

**`LiveSupersedes`: the argument is better than the plan; the artifact is worse than
either.** About 300 lines and seven tests exercise a ring buffer that production never
writes to, through a filter called on every page. The doc lays out what a correct
version needs (promote on ack). Either build that (the consumer already tolerates
duplicates, so the doc's own cost analysis says it is not worth it) or ask the owner to
remove it. Today it is a capability in name only.

**Deferred fusion worker seriality: worse.** Run fusions concurrently under the
scheduler (the admission path already exists and is per-account bounded), and order the
queue by a user-facing preference (Inbox / special-use first).

## 4. Plan contradictions: which way did the code go?

- **Does bifrost-sync depend on bifrost-net?** `original-bifrost-sync.md` says
  explicitly not. The code depends on it, settled once, for bandwidth types only
  (`BandwidthBudget`, `BandwidthMeter`, `BandwidthRegistry`). Consistent. The reason
  (the plan's `Control::bandwidth_cap` needs an enforcement point that lives in net) is
  sound; the plan contradicted itself by putting `bandwidth_cap` on `Control` while
  forbidding the dependency.
- **Where `Priority`, `Control`, `AccountId` live.** `Priority` and `AccountId` are in
  `bifrost-types` (sync re-exports `Priority`); `Control` is sync's (`consumer.rs`,
  `control.rs`). Settled once and consistent.
- **How priority reaches the net rate governor.** Through `Account::set_priority` to
  `Net::set_priority`, where it is stored and never consulted (headline 6). Settled in
  shape, unimplemented in effect.
- **In-flight concurrency: semaphore or token bucket.** Semaphore in sync for
  concurrency, token bucket in net for rate. Settled once, consistent, matches
  `original-bifrost-sync.md`. The one wrinkle: a parked backfill partition drops its
  permit while keeping its provider stream open (`wait_for_capacity_holding_admission`),
  so "permits = open provider operations" stops being true during parks. For IMAP that
  can mean more open streams than `per_account`.
- **Newer-engine cursor envelope classification.** Outside my directories (cursor is
  another auditor's). In my scope, both changes and fusion route fresh cursors through
  `engine_errors::classify_envelope(.., CursorOrigin::Fresh, ..)`, i.e. one classifier
  with an origin flag, which is the shape `original-sync.md` asked for (account-provided
  versus store-provided distinguished at the boundary).
- **Tenant-wide throttle scope: engine behaviour or observability?** In my scope it drives
  behaviour: `DriveStart::check_holds` refuses admission while an account-wide or
  scope-keyed hold is live, and both the poll loop and the backfill orchestrator park on
  it (`StartRefused::Held`). `original-sync.md` said "observability only in this phase";
  the code went to engine behaviour, consistently across poll, backfill, fusion and
  lifecycle in what I read.
- **Do net's internal retries and the engine's retries stack?** Not resolvable from my
  directories. In the poll loop a `Retry` recovery sleeps `retry_delay(advice, ..)` and
  re-polls with no attempt cap; if net has already retried internally, they stack. I did
  not trace net's retry policy.

## 5. Built without a plan

- **Read-driven backfill flow control** (`engine/backfill_bound.rs`, the receipt
  tracking in delivery). Needed; a user would notice its absence as repeated re-walks on
  every large cold start.
- **Subscriber gating**: backfill and deferred fusion park until a numbered receiver
  exists (`wait_for_real_subscriber`), and re-gate per scope. Needed given a broadcast
  ring that silently drops pre-subscription sends; a consumer would notice its absence
  as an empty mailbox.
- **Coverage/obligation ledger, barriers, operator waivers** (`inventory_walk.rs`,
  runner's barrier paths, `BackfillState::OperatorBlocked`). A provider can report a
  region it cannot represent; the engine refuses to certify progress past it until an
  operator waives it. This is an enterprise feature in principle (no silent holes), but
  its consumer surface (an operator decision API) is a product decision nobody recorded
  in the plans, and an Outlook user would experience it as a folder that never finishes
  with a warning they cannot act on.
- **Lost-page detection and whole-walk restart** (`UndeliveredMark`, `scan.rs`
  `lost_pages`, `discard_backfill_progress`). Exists because the broadcast can lose pages
  for departed receivers. It is machinery serving the delivery design, not the user.
- **Lineage / identity generations** (fusion `decide_lineage`, `MembershipGeneration`
  announcements). Handles a folder renumbered under the engine (UIDVALIDITY change)
  by telling the consumer to retire the old generation's rows. A user would notice
  its absence as duplicate or stale messages after a UIDVALIDITY reset. Needed in
  some form; the plan handled it only as `ScopeInvalidated`.
- **Scope deletion bookkeeping** (`multiplexer/deletions.rs`). Counts, revisions and
  owed revalidations so a queued create cannot resurrect a deleted folder. Serves the
  asynchronous split between the lifecycle reader and the reopen listener.
- **`BackfillRegistry` projection and `BackfillState`** (Pending, Retrying, Throttled,
  OperatorBlocked, RestartingAfterLoss, Running, Completed). Useful to a UI ("syncing
  folder X"); a consumer would notice its absence.
- **`BackfillCheckpointWriter` with a `direct` store route.** A published door for a
  caller that drives backfill without an attached engine. Its `direct` route re-implements
  retirement settlement, purge and completion-permission checks that the ack writer
  also implements: a local restatement of writer rules, the shape the project's own
  standing lessons warn about. Its module doc is also stale (it claims the runner uses it).
- **`defer_changes` / `defer_establishment` / `scope_wakes` trait hooks.** IMAP-only
  capacity and hint signals. Reasonable, small.

## 6. Scale: where the growth went

Production lines in my directories, roughly (inline tests excluded where separable):
scheduler 1.0k, backfill 2.5k, multiplexer 3.3k, inventory walk 0.4k. Plus the parts of
`engine/` that are really backfill and multiplexer orchestration: `engine/backfill.rs`
0.7k, `engine/backfill_bound.rs` 0.7k, the deferred-inventory half of `engine/attach.rs`
and `engine/establish.rs`. The plan's equivalent sections describe perhaps 1.5k lines.

Where it went:

- **About a third is contract validation of provider output** (`validate_boundary`,
  foreign-scope checkpoints, backfill checkpoints on a changes stream, envelope
  classification of fresh cursors, completion extent judging in `backfill/extent.rs`).
  Each check is cheap and defensible; collectively they turn every walk loop into a
  gauntlet of six or seven early returns, each of which must also flush a held page,
  publish a `Terminated`, and record refused debt. Worth keeping, but they belong in one
  validating adapter around the provider stream, not inline in every front end.
- **About a third is fence/generation/watermark choreography**: `walk_fence`,
  `backfill_floor`, `undelivered_before`, `lane_generation`, `WalkGeneration`,
  `ScopeIncarnation`, `LifecycleEpoch`, `DriveGeneration`, `ScopeTokenGeneration`,
  `ScopeWake` (three generations), `DeletionRevision`. `run_partition` takes eleven
  arguments, five of them fences or generations. This buys correctness under concurrent
  reset, detach, reattach and consumer departure; it is real, but it is the cost of the
  architecture (many independent producers, a lossy broadcast, consumer-acked
  durability, asynchronous recovery listener) rather than of any feature.
- **About a third is plan features**, mostly done well (partition walking, fusion,
  cadence, admission).
- **Dead or production-unused code**: the work-item scheduler path and `LaneQueue`,
  `LiveSupersedes`, time-window and page-count planning with open-pages resume, window
  marks and legacy markers, `PollSchedule`, `Multiplexer::fuse_inventory_done`,
  `Multiplexer::register_cursor`, `clock_skew_warn`. On the order of 1.5k lines plus
  their tests.

Does the growth buy something a user notices? The flow control and subscriber gating:
yes. Contract validation: yes, as "a broken provider shows an error instead of
corrupting state". The fence choreography: indirectly, as "no ghost folders or skipped
mail after resets", but much of it exists because of the delivery design, which is the
thing to change. The dead code: no.

## 7. The current code, on its own terms

**Good.**

- Comments explain why, often with the failure that motivated a rule. The
  `LiveSupersedes`, `backfill_bound`, `scope_walk` and scheduler module docs are
  genuinely useful design records.
- `ScopeWalkDriver` is a good abstraction: a barrier stops the scope because the driver
  has no next partition, not because a loop remembers a flag.
- The admission dispatcher is careful and correct as far as I could check, and its
  invariant is stated where a future simplifier will see it.
- Errors stay structured (`AccountError` carried through `Terminated`, recovery dispatched
  through one plan function), as `original-sync.md` demanded.

**Bad.**

- **Comprehensibility.** Following one backfill page from provider to durable row crosses
  the orchestrator, the scan state machine, the runner, `HeldPage`, `PagePublisher`,
  `ChangeDelivery`, `PendingCoverage`, the backfill bound, the ack writer and the ledger,
  with five fences/generations threaded through. Comments are long enough that the code
  is hard to find inside them: `engine/backfill.rs` is roughly half comment, many of them
  narrating earlier revisions ("an earlier revision returned the same `false`..."). That
  history belongs in commit messages; in the code it obscures the current rule.
- **Two inventory front ends.** Backfill (`runner.rs`) and fusion (`fusion.rs`) still each
  carry their own walk loop, held-page logic, contract checks and publish/refuse/flush
  handling. `inventory_walk.rs` exists because their divergence was a defect; it shares
  only barrier judgment. The remaining duplication is the same risk one layer up.
- **Public surface that should not be public.** `Multiplexer` with all-`pub` fields,
  `BackfillRunner::run_partition` with crate-internal fence types, `BudgetGate::acquire`,
  `drive_changes_stream`, `InventoryFusion`. These expose internal choreography as API;
  a consumer who uses them can break invariants the engine relies on.
- **Stale claims in comments**: `poll.rs` (the cadence map), `backfill/checkpoint.rs`
  (the runner uses the writer; partial checkpoints at partition boundary),
  `engine/passthrough.rs` (inventory carries a fingerprint), `engine/backfill.rs` doc
  ("The runner uses the slot's shared `LiveSupersedes` set so live `Created` events from
  the multiplexer skip over inventory entries" - nothing populates it, as the runner's own
  doc says).
- **`&mut self` on `BackfillScan` methods** whose state is `Arc<Mutex<..>>`: the
  signatures promise exclusivity the type does not need, and the registry projection
  reads the same state concurrently. Harmless, but it misleads.

Would I want to maintain it? The scheduler, yes. The backfill and multiplexer code, not
in this shape: every change requires knowing which of a dozen generations it must check
and in what order, and the comments show that each previous fix opened the next hole
(the project's own standing lesson, visible in the code itself).

## Bugs and smells

1. **Inventory content discarded** (headline 1). Defect against the plan's core contract.
2. **No partition-level resume for any production plan** (headline 3). Every interrupted
   or failed backfill restarts from zero.
3. **Serial cold start for `EstablishViaInventory` scopes** (headline 5). User-visible on
   Graph.
4. **Priority is write-only in net** (headline 6), and the net token bucket is FIFO.
5. **Backfill park releases the scheduler permit while the provider stream stays open**
   (`BackfillAdmission::wait_for_capacity`). The concurrency budget stops counting a live
   provider operation. If the re-acquire is refused, the partition fails and, being a
   fixed plan, the scope re-walks from zero.
6. **`UidRange` windows are anchored at the current `max_uid`**, so their durable keys
   shift with every arrival; any future positional resume for IMAP cannot work on these
   keys.
7. **Retry in the poll loop has no attempt cap or escalation**: a persistent `Retry`
   class re-polls at `retry_delay` forever, broadcasting a `Terminated` each time (the
   driver publishes the terminating event before returning). Terminal and contract cases
   are parked correctly; retryable ones are not bounded.
8. **Fixed plans persist one durable backfill row per page that no production resume
   reads** (only the completion marker is consulted). Write amplification on the
   consumer's store and the ack writer for no recovery benefit.
9. **Dead public items**: `PollSchedule`, `Multiplexer::fuse_inventory_done`,
   `Multiplexer::register_cursor`, `BackfillConfig::clock_skew_warn`, the work-item
   scheduler path, `LaneQueue`, `LaneShedPolicy`, `LiveSupersedes::add`.
10. **`BudgetGate::acquire` is public** while the scheduler's correctness depends on
    nobody but the dispatcher parking on it.
11. **Push reconcile at Bulk priority** for a Bulk-priority account, contrary to the
    plan's bounded-latency rule for invalidation wake-ups, with no stated reason.

## What I would do

- **Deliver inventory entries.** Add an inventory-carrying event (or a `Change` variant
  holding `InventoryEntry`) and publish it from both front ends. This is the single
  change with the most user-visible payoff.
- **Collapse the two inventory front ends into one walker** that takes a "terminal
  handling" policy (install a cursor versus write a completion marker). Put all provider
  contract validation in a stream adapter in front of it.
- **Make backfill resume real for the protocol that partitions.** Anchor UID windows at
  a stable origin, key rows by window, and resume after the last closed window. Delete
  the time-window and open-pages planners, window marks and legacy marker rules until a
  provider needs them (asking the owner, per the standing rule, for anything published).
- **Replace per-scope poll tasks with one per-account schedule owner** holding a
  priority-ordered set of scopes (hot set from push hints, provider wakes, consumer
  focus, Inbox/special-use first; cold set on a long cycle). This also removes most of the
  `ScopeToken` generation machinery.
- **Run deferred fusions concurrently under admission**, Inbox first.
- **Either make priority mean something in net** (a priority-aware token bucket queue
  fed per request, not per account) **or remove `set_priority` from the trait.**
- **Revisit the delivery design that most of the fence choreography serves.** A
  per-receiver bounded queue with explicit consumer acknowledgement (instead of a shared
  lossy broadcast plus loss detection, watermarks and whole-walk restarts) would remove
  `UndeliveredMark`, lost-page discards, subscriber re-gating and much of the backfill
  bound. That is outside my directories, but it is where most of my directories' size
  comes from.

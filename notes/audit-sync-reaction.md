# Audit: bifrost-sync reaction and control

Scope: `crates/sync/src/{push/, mutation/, recovery/, cancel/, throttle.rs, backoff.rs,
repair.rs, error.rs, engine_errors.rs, control.rs, consumer.rs, lib.rs}`, read against
`notes/original-bifrost-sync.md`, `notes/original-sync-engine.md`, `notes/original-sync.md`
(with `original-account-trait.md` and the net plan for the tensions). Where a question led
into `engine/`, `scheduler/`, `bifrost-net` or `bifrost-types`, I followed it and say so.
I did not read `reference/`, `docs/`, other notes, or git history.

Size of what I own: about 16,700 lines across the files listed above (production plus their
co-located tests), of which roughly 6,000 are tests; `tests/readback_guard.rs` alone is
4,100 lines. The plan for the same area is perhaps 600 lines of prose and sketch.

---

## 0. Summary verdict

- **The error-model plan (`original-sync.md`) was kept closely and is the best-preserved
  plan in this area.** `plan_recovery` and its four-way split, `AccountError` carried
  whole, `retry_delay`, terminal results through `Fatal::try_from`, `Uncertain` routed to
  read-back, and the deletion of `FatalAction`/`map_recovery_to_fatal` all landed. The
  engine dispatches and does not classify, with one protocol-specific exception called
  out in 3.4.
- **The architectural plan (`original-bifrost-sync.md`) kept its shape but its
  promises changed.** The modules are where the plan put them. Several decisions were
  dropped quietly, never weighed against the plan: the no-`bifrost-net` dependency rule,
  priority reaching the net governor, streaming and cross-account mutation input, all
  observability (no metrics, no spans), engine-persisted `run_id`, and the
  `checkpoint_now` emits-`Done`-and-exits semantics.
- **Most of the growth is in three things the plans never asked for:** (a) a durable
  ledger of acks, debt and publications that turns "pause returns a checkpoint" into a
  correctness proof system; (b) an engine-owned push-session supervisor with
  subscription-debt bookkeeping; (c) a throttle-hold system keyed on provider budgets.
  (b) and (c) buy behaviour an enterprise user would notice. (a) is mostly the other
  auditors' ground, but it shows up in `control.rs` as about 900 lines of
  generation, quiescence and publication handling around what the plan sketched as a
  `watch<BoundaryRequest>`.
- **Settled tensions (detail in section 4):** sync depends on `bifrost-net`, though only
  for bandwidth plumbing. Priority does not reach the net governor; `AccountNet` stores it
  and nothing reads it. Concurrency is capped by a semaphore in sync, while net runs a
  priority-blind FIFO token bucket per host. Tenant throttle scope was replaced by
  provider-stamped "budget" keys that do drive engine behaviour, and a dead
  `PauseReason::TenantThrottle` remains. Net's internal retries and the engine's retries
  stack in production, and the engine's scheduler permit is held across net's
  `Retry-After` sleeps.
- **What I would do:** keep the recovery dispatch and the throttle-hold model. Collapse
  the three throttle-state stores into one. Make priority real end to end or delete it
  from net. Give mutation campaigns streaming progress again. Rewrite `Control` around a
  smaller contract. Consider whether the debt, ledger and repair subsystem earns its
  weight (other auditors own most of it, but `repair.rs` is mine, and its region lane
  has no producer).

---

## 1. Kept, changed, or lost: decision by decision

### 1.1 Crate dependency policy

| Plan decision | Code | Verdict |
|---|---|---|
| sync depends only on `bifrost-types`, never on `bifrost-net` ("the engine never opens a socket") | `crates/sync/Cargo.toml` depends on `bifrost-net`. Production uses: `BandwidthBudget` (`control.rs` `apply_to`, `apply_bandwidth_budget`), `BandwidthMeter` and `BandwidthRegistry` (`engine/mod.rs` builder, `engine/attach.rs` 1 Hz feed task, `engine/context.rs`). Tests also use `bifrost_net::into_account_error_with_throttle_scope`. | **Changed, drifted.** `lib.rs`'s own doc comment still says "Compile-time clean: the engine depends only on `bifrost-types`", which is false. Nothing in the code weighs this against the plan. |
| Protocol crates are dev-dependencies only | Kept (`dev-dependencies` hold imap, jmap, google and graph for a conformance test). | Kept. |
| `metrics` (feature-gated), `bincode`, `chrono` | None present. `jiff` replaces chrono; the envelope codec moved into `bifrost-types::wire`; no metrics at all. | Lost (metrics), changed (codec, discussed by the cursor auditor). |
| `sha2` | Added, for a "debt ledger discharge audit root". | Built without a plan. |

**Is the net dependency fine?** It is used narrowly, and both of its uses can move
behind `bifrost-types`:

- The bandwidth cap is applied **twice**: `SyncControl::apply_to` calls
  `budget.set_cap(..)` on a `bifrost_net::BandwidthBudget` the engine holds, and also
  `account.set_bandwidth_cap(..)`, which every HTTP account forwards to its own
  `AccountNet` budget. The engine-held budget exists only so a consumer-supplied
  `BandwidthRegistry` can be shared. A `bifrost-types` trait (or the existing `Account`
  method) would do.
- `bandwidth_observed` is fed by a per-account task that polls
  `BandwidthMeter::account(id).observed_bps()` every second into an atomic. Without
  `with_bandwidth_meter`, `Control::bandwidth_observed()` silently returns 0 forever.
  That is a consumer footgun: the plan made it a pure read with no wiring step. An
  `Account::bandwidth_observed()` read through `ArcSwap<Incarnation>` would remove the
  task, the builder knob, and the dependency.

**Judgement:** worse than the plan, but not by much. The dependency is a shortcut, not a
design. The plan's reason ("any protocol crate can be added without recompiling the
engine; the engine can be tested with a fake Account") still holds, and the code breaks it
for very little.

### 1.2 Control handle

| Plan | Code | Verdict |
|---|---|---|
| `pause() -> Result<Checkpoint>`, `checkpoint_now() -> Result<Checkpoint>` | `-> Result<DurableCheckpointSet, AccountError>` (`consumer.rs`) | **Changed, argued.** One account has many scopes and partitions, so a single `Checkpoint` was never coherent. Better than the plan. |
| `Control` drop triggers `checkpoint_now` semantics | `SyncControl` is `Clone` over an `Arc`; dropping it does nothing. | **Lost, silently.** The plan promised "release the handle without losing the account". The account is still not lost (detach is explicit), so the outcome matches, but the graceful-flush-on-drop is gone. Fine: drop-triggered async work is a bad idea anyway. |
| `CheckpointNow`: tasks persist at next boundary, **emit `Done` and exit** ("graceful shutdown") | `CheckpointNow` is a latch that holds new work out until the account is quiescent, then restores the previous request (`cancel/boundary.rs` `CheckpointLatch`). Nothing exits and no `Done` is emitted. | **Changed.** `checkpoint_now` became "flush and report" rather than "flush and stop". Better as a primitive, but the plan's graceful shutdown (`checkpoint_now().await + Drop`) now needs `checkpoint_now` then `detach`. Nothing in the code says this. |
| `Pause`: persist next checkpoint, park | `pause` installs `Pause`, then waits for **quiescence**: zero registered activity and zero outstanding unacked publications (`is_quiescent`). | **Changed substantially.** Under the plan the engine persisted. Here the consumer acks and the engine's writer persists, so `pause` must wait for consumer acks. A consumer that never acks hangs `pause`. The code mitigates this (lag abandonment, receiver-drop sweep, Stop arm), and those mitigations are where much of `control.rs`'s complexity comes from. |
| Priority is a `watch` the multiplexer and backfill read | `watch::Sender<Priority>` in `SyncControl`. Read once per admission (`priority_snapshot()` in `drive_start.rs`) and pushed to the account via `account.set_priority`. | Kept in shape. See section 4 for where it goes. |
| Not planned | `engine_state()` watch (`Running`/`Paused(reason)`/`Stopping`), `AccountControl` broadcast (`CapabilitiesChanged`, `Pause`, `Resume`), `PauseReason` | **Built without a plan, and good.** "Why did my corporate mailbox stop syncing" needs a retained reason. An Outlook user would notice its absence. |

`control.rs` is 1,536 lines, about 1,000 of them production. The plan sketched it in
twenty. The extra is the publication ledger interface (`publish_checkpoint_if_fence`,
`publish_walk_marker_if_fence`, `publish_live_checkpoint`, `retire_publication`,
`abandon_pending_checkpoints`, `forget_*_durable`, `retire_at_ingress`), the
generation-and-quiescence handshake, and the `admitted_by` nested-activity bypass. Every
one of these exists because a review found a hang or an over-report. The comments are
honest about it ("the order is the whole point", "documented foot-gun, kept on purpose").
The result is correct-looking but **not comprehensible as a unit**: `SyncControl` is at
once the consumer handle, the activity counter, the publication ledger facade, the
durable-snapshot cache, the lane retirement registry, the engine-state publisher, and the
control-event bus. See 7.2.

### 1.3 Push reconciler and InvalidationSink

| Plan | Code | Verdict |
|---|---|---|
| Per-account bounded `mpsc<WatchEvent>`; on `Full`, drop and count (`bifrost_sync_push_dropped_total`) | `PushIngress` (`push/ingress.rs`): a mutex-guarded **set** of hinted scopes and memberships that collapses to `Full` past capacity, plus a latched `Notify`. Lossless by construction; the counter counts coarsenings. | **Changed, argued, better.** The plan's own reasoning ("one queued wake covers N") is implemented properly. Dropping a *specific* hint while an `Unknown` was queued is no longer possible. Works from non-runtime threads, which matters for webhook receivers. |
| `InvalidationSink::push(&self, AccountId, WatchEvent)` returns `()` | Returns `SinkPush::{Accepted, Refused(WatchEvent), NotAttached}`. | **Changed, argued.** Refusal exists only for engine directives when paused or when the reopen queue is full, and the event is handed back. Better: a fire-and-forget sink could not express "you injected a RestartAccount while paused". |
| `WatchEvent::{Invalidated, Disconnected, Reconnected}` | Adds `Terminated(AccountError)` and `Warning(Warning)`. | **Changed, argued.** An out-of-process Graph webhook receiver needs to report "subscription removed by server". The sink routes `Terminated` through `dispatch_stream_failure`, so the *consumer's* watch failure gets the same recovery treatment. Good. |
| Reconciler: for each scope, `changes_stream`, drive to completion; Retry sleeps per advice (error plan) | `push/reconciler.rs`: retains a work set across pauses, resolves hints at dispatch, claims the scope's **drive lease** (`with_drive`) before scheduler admission, so poll and push never both drive one cursor. On `Retry`/`Reconcile`, records the hold and **defers** the scope instead of sleeping. On an account-wide `Engine` directive, sends the reopen and holds the remainder until the generation changes or 30s pass. On `Terminal`, parks the scope. | **Changed, argued, better.** The comment that explains why inline sleep froze every other scope is a real argument against the error plan's "sleep per RetryAdvice, then continue". The error plan's "Reconcile: rerun once" became "defer if a hold covers it, otherwise drop to poll cadence". That is weaker but loop-safe, and argued in `defer_if_held`. |
| Push reconcile always runs at `Normal` | Reconcile admits at `WorkKind::Sync`, which is the **account's** consumer priority. | **Changed, unargued.** A `Bulk` account's push wakes now queue in the Bulk lane behind deep history from every other account. The plan's "Invalidated wake-ups need bounded latency" was not answered. Minor, but it is exactly the kind of user-visible latency the plan worried about. |
| `scopes_for_hint` via membership index | Kept. The comment says honestly that `SpecificMembership` has no production producer. | Kept. |
| In-process push: a forwarder reads `Account::push_stream` into the sink | Replaced by `push/supervisor.rs`: the **engine** owns push *sessions*. `Account::push_stream(lane, SessionStop, PushGate)` yields `PushSessionEvent::{Invalidated, Established, Healthy, Warning, UnitFailed, Failed, Ended}`. The engine owns reconnect backoff, per-lane health (`PushHealth` watch), parking on terminal, throttle gating via an injected `PushGate`, generation draining on reattach, and the "owe a full reconcile after a reconnect gap" rule. | **Built without a plan; better.** Under the plan every protocol would reimplement reconnect, and the "Reconnected -> full reconcile" contract would rest on each protocol remembering to emit it. Now one owner does it. This is the strongest structural improvement in my scope. |

### 1.4 Push subscriptions

The plan said `detach` does not tear down server-side subscriptions; the consumer calls
`engine.unsubscribe_push(account_id)`, which forwards to `push_unsubscribe`.

The code keeps `unsubscribe_push` and adds `subscribe_push` (so the engine knows the
handles), `detach_with_teardown` and `remove_account`, a `SubscriptionRegistry` holding
handles, **intent** (every scope the consumer asked for, accepted or not) and **owed**
coverage, a five-state row machine (`Live`, `LiveTeardownDeferred`, `LiveTeardownFailed`,
`TornDownAwaitingRecreate`, `Orphan`), `PushDebt { pending, stranded, asks, lost }`, an
orphan retrier task, never-cancelled push "asks" with per-account-id admission, and a
third throttle-hold store (`PushAskAdmission::refused_until`).

The reason for all this is that the engine now recreates subscriptions across a reopen
(reattach). Once you promise "the push the user had comes back after a reconnect", you
own handles across incarnations, and every failure mode of a remote create or delete
(timeout, panic, refusal, detach mid-flight) becomes a leak to account for. The comments
show this was built one leak at a time: "a dropped call may have created a subscription
it never returned", "a provider that never answers would leave one pending task per
cycle", "a refusal that lands after its attachment retired cannot write account holds".

**Judgement:** what it buys is real: an enterprise user's push survives token refresh
and reconnect without the consumer re-subscribing. The plan's simpler shape (the consumer
owns subscriptions) pushes exactly that bookkeeping onto every consumer, which the
sync-engine plan explicitly argued against ("reimplementing them per-consumer drifts").
So the direction is better. The *implementation* is not: about 800 lines of registry plus
`engine/reattach/ask.rs`, `guard.rs`, `transaction.rs` and `orphan_teardown.rs` (other
auditor), with four debt counters and three error variants whose doc comments run to 40
lines. See 7.3 for a simpler model.

### 1.5 Mutation pipeline

| Plan | Code | Verdict |
|---|---|---|
| `IdempotencyKey` vended per campaign; `run_id` loaded from `CheckpointStore` and persisted before the first mutation | `IdempotencyVendor` mints keys per **cohort** (throttle-key grouping). `run_id` is consumer-supplied (`with_run_id`) or fresh. **The engine persists nothing.** | **Changed.** The idempotency module doc states the change, but nothing explains why engine persistence was dropped. Since the key never reaches the wire (the plan's own finding) and the engine does not resume campaigns across restarts, persisting `run_id` would buy nothing. The plan's motivation evaporated once "all four protocols declare `ReplaySafety::None`". Fine. |
| `ProtocolSalt` from a factory | Kept as `ProtocolSalt { protocol, payload }` plus `SaltPayloadFactory`. Nothing reads the payload. `bulk_*` takes an explicit `protocol: ProtocolKind` argument solely to stamp this salt. | **Kept, vestigial.** Machinery with no consumer, and it puts a meaningless parameter on every bulk entry point. The doc comment on `bulk_set_flags` ("`protocol` selects the consumer's idempotency salt namespace") admits it is bookkeeping. **Delete the salt and the `protocol` parameter**; keep `run_id + sequence` as the cohort label in `MutationReport`. No consumer capability is lost: they can tag with their own data. |
| Input is a `Stream<ObjectId>` with backpressure ("mark 200K read is a streaming problem") | `targets: Vec<ObjectId>`; output is one `MutationReport` at the end. | **Lost, unargued.** The consumer gets no progress for a 200K campaign: no batches, no counts until it finishes, no way to show "12,000 of 200,000". This is the plan's flagship mutation scenario, and an Outlook user marking a large folder read *would* notice a frozen spinner. The per-target report (good) and incremental progress are not in conflict; the engine could stream `MutationTargetReport` rows as cohorts settle. |
| Cross-account fanout: `bulk_set_flags(AccountStream<(AccountId, ObjectId)>)` merged with `select_all` | `mutation::fanout::partition_by_account` exists as a free helper. **No engine entry point uses it.** `types.rs` has an "advisory" config knob for its buffer. | **Lost.** A public helper with no caller in the engine is a leftover, not a feature. A consumer selecting messages across two accounts gets nothing from the engine. Rebuild it on top of a streaming per-account campaign, or delete it. (Per AGENTS.md, deletion needs an owner ruling.) |
| Partial-success counters `applied/skipped/failed_terminal/pending_retry` | `MutationReport` with **one row per target** (`TargetOutcome::{Applied, Moved, Downgraded, Skipped, FailedTerminal, BlockedByEngine, Unsent, ObservedUnsatisfied, Unconfirmed}`); counts derived from rows; `partial_commit_observations`. | **Changed, argued, better.** "Tell me which three failed" is an enterprise expectation, and the comment says so. `Unconfirmed` versus `Unsent` is the honest distinction the plan's `pending_retry` blurred. |
| Retry: sleep `after`, resubmit same key; read-back after retry | Retry per cohort with `RetryAdvice` deadlines through the shared throttle bucket. `AfterStateRefresh` and `Reconcile` go to read-back. `Uncertain` always goes to read-back. One retry budget per campaign. **New:** "desired-state reassertion" re-applies declared unversioned flag and destroy targets observed unsatisfied, within the same budget. | Kept as the error plan specified, plus reassertion. Reassertion is a policy the plans never discussed (it is a form of replay), but it is gated by an `Account`-declared capability (`MutationReassertion`) and excludes moves. Argued. |
| Read-back marks "already applied" items skipped | `run_readback_guard`/`run_move_readback_guard`/`run_destroy_readback_guard` with per-object `Satisfied`/`Unsatisfied`/`Unresolved`; flags judged through `Account::flag_target`; destroy treats only an unqualified `NotFound(Message)` as landed. | Kept, generalized, careful. Good. |
| Engine directive on a mutation: stop the campaign and route the directive | Kept (`DirectiveForwarder`, `should_forward_engine_recovery` dedupes by directive identity). | Kept. |

### 1.6 Recovery dispatch (`recovery/plan.rs`)

| Error-plan decision | Code | Verdict |
|---|---|---|
| `RecoveryPlan::{Retry, Reconcile, Engine, SurfaceTerminal}` from `plan_recovery(AccountError)` | `RecoveryPlan::{Retry, Reconcile, Engine, Terminal}` | Kept. |
| Wildcard arm `.expect("terminal recovery must convert to Fatal")` | On `Fatal::try_from` failure, returns `Engine(OperatorOverrideRequired { UnsupportedRecoveryClassification })` instead of panicking. | **Changed, argued, better.** A non-exhaustive upstream enum should not panic a worker. |
| `retry_delay(advice, now, fallback)` using `not_before` and `min_delay` | `retry_delay` and `reconcile_delay` use `advice.retry_hint.map_or(fallback, ..min_delay(now))`. `RetryHint` replaced the two fields. | Kept, adapted. The two functions are textually identical; merge them. |
| `throttle_scope` is observability only "in this phase" | The engine has a production throttle bucket and every lane honours it. | **Changed, intentionally.** The plan's own wording ("in this phase") anticipated this. |
| Engine never classifies | True everywhere I looked except one spot in `mutation/campaign.rs` (3.4). | Mostly kept. |

`dispatch_stream_failure` records throttles, logs, then `plan_recovery`. Its doc comment
is a 25-line policy essay covering several lanes' behaviour. The policy it describes lives
in the lanes, not in this function, so that comment is a claim about callers that nothing
here can enforce. Treat it as documentation that will rot.

### 1.7 Engine `Error`

The error plan proposed 10 variants with `InvalidConfig(String)`. The code has about 30,
including `AttachmentFenced`, `AckRejected`, `AckToken(AckTokenFault::{KeyUnknown,
Corrupt})`, `AckStore`, `InventoryUndelivered`, `DeliveryLedgerMismatch`,
`LaneRetirementPending`, `Superseded`, `PushTeardownUnconfirmed`, `PushSubscribeStalled`
and `TeardownPanicked`, plus `AckOutcome`/`CompletionRefusal` result types.
`InvalidConfig` does not exist: `ConcurrencyBudget::validate` returns `Error::Other(..)`,
and `unsubscribe_push` maps a join error to `Error::Other(format!(..))`. Both are things
the error plan said not to do. The error plan also said engine-local errors stay in
`crate::Error`. Yet `Control::pause` returns `AccountError` built from
`StateCause::ControlWaitEnded`, a sync-internal condition dressed as an account error
(`engine_errors::control_wait_ended`). **Drifted.** The `AccountError` vocabulary is being
used as the engine's own error type where convenient.

### 1.8 Cancellation

The token tree (`engine.cancel -> slot.shutdown -> workers`) is kept. `BoundaryRequest
{Run, Pause, CheckpointNow, Stop}` is kept by name, but the semantics changed (1.2).
`Stop` is terminal and enforced via `set_unless_stopped`. The `CheckpointLatch`
(join-overlapping-callers, last holder restores) is not in the plan and exists because
overlapping `checkpoint_now` calls released each other's latch. It is correct and
well-commented, and it is the kind of component that exists only because `CheckpointNow`
is a *value* in a watch shared with `Pause`. A separate checkpoint-request counter
(`checkpoint_now` never touches the boundary value at all; workers refuse new work while
the counter is non-zero) would remove the latch, the "displaced previous value", and the
"a plain write steals the latch" rule.

### 1.9 Observability

The plan said "these are settled, not phase-2 TODO. They are part of the engine's public
surface." Root spans per stream (`bifrost.sync.{changes,inventory,backfill,reconcile,
mutation}`), ten counters and five histograms.

Code: **no `metrics` dependency, no spans anywhere in the crate** (grepped every file in
`crates/sync/src` for `span!`/`info_span`: none). There are `tracing::warn!`/`debug!`
events with structured fields and targets (`bifrost.sync.reconcile`,
`bifrost.sync.recovery`, `bifrost.sync.push`). `InvalidationSinkInner::dropped()` has a
doc comment claiming it "is exposed as `bifrost_sync_push_dropped_total`". **That metric
does not exist**; the comment is false. **Lost, silently.** An operator running ratatoskr
for a fleet has no rate of pushes, retries, reopens or mutation outcomes. Of everything in
this audit, this is the loss a corporate deployment would notice soonest.

---

## 2. Argued or drifted: the pattern

The departures fall into two groups.

**Argued, and answering the plan's own concern:** the lossless ingress (the plan's
coalescing reason, made exact), reconciler defer-instead-of-sleep (the plan's bounded
latency concern), `DurableCheckpointSet` (the plan's single-checkpoint type could not
describe a multi-scope account), the per-target mutation report (the plan's partial
success concern), the engine-owned push sessions (the plan's "do not reimplement per
consumer" concern), and the non-panicking `plan_recovery`. These were weighed, and the
comments carry the argument.

**Drifted, with no point where anyone weighed it against the plan:** the `bifrost-net`
dependency (with a stale self-description in `lib.rs`), priority never reaching the net
governor, Vec-input mutations, unused cross-account fanout, no metrics or spans, the
`checkpoint_now` semantics change, the vestigial salt, `AccountError` used for
engine-local failures, and push reconcile priority. All of these are absences or
convenient shortcuts. Nothing in code or comments acknowledges the plan.

The giveaway pattern: **argued changes are corrections inside a subsystem someone was
working on; drifted ones sit at a seam between subsystems** (sync to net, sync to
consumer, sync to operator). The fix-by-review process this repo uses is good at the
first and blind to the second, because no review is scoped to a seam.

---

## 3. Bugs, smells and surprises

### 3.1 Priority is write-only in `bifrost-net` (live gap)
`AccountNet::set_priority` stores into `inner.priority: Mutex<Priority>` (`net/src/net.rs`).
The only readers in the workspace are `AccountNet::priority()` itself (used to copy the
value into a derived handle) and two caldav/carddav tests asserting it was stored.
`rate.rs` (the token bucket) never mentions priority. So `Control::priority(Foreground)`
changes the engine's scheduler lane, and nothing else. The net plan's "`Foreground` pulls
from a reserved 25% slice so a backfill cannot starve open-this-email-now" does not
exist. Inside one account, a user's foreground hydration and a background inventory page
queue FIFO at the same per-host bucket. The IMAP impl even comments "Composed HTTP
accounts do own admission schedulers and must see the hint", and they see it and ignore
it.

### 3.2 Net retries stack under the engine's, holding an engine permit
Production `AccountNet`s use `RetryPolicy::default()` (3 attempts, `Retry-After` honoured
up to 60s per attempt). `RetryPolicy::disabled()` appears only in tests. The engine
admits work with a `BudgetPermit` (`drive_start.rs`) and holds it while the account call
runs, so a 429 storm can hold one of the account's 6 sync permits for up to about 3 x 60s
of net-internal sleep before the engine even sees the `Retry` advice. It then records a
hold and retries on its own cadence, and the mutation campaign retries again under
`mutation_max_retries`. Worst case per logical operation: net attempts x campaign retries
x engine reopen budget. The plans contradicted each other here: the net plan put retry in
transport, the error plan put retry in the engine. The code did both, without deciding.
See 4.7.

### 3.3 Three throttle-hold stores
1. `bifrost-net`'s `hold.rs` ("shared provider holds, retained by the transport until they
   expire"), which surfaces as `Error::LocalHold`.
2. sync's `ThrottleBucket` (`throttle.rs`), keyed on `ThrottleKey::{Owner, Folder,
   Account, Budget}`.
3. `PushAskAdmission::refused_until` in `push/subscription.rs`, which exists because
   "the keys a push subscribe consumes are not declared".

All three record the same provider `Retry-After`, on two clocks, with different key
spaces. The `throttle_tests.rs` round-trip through `bifrost_net::LocalHold` shows the
engine is consuming net's hold as an error and re-recording it. This is a "local
restatement of a rule that lives somewhere else", the shape AGENTS.md warns about. One
owner should hold the deadlines. The engine is the right owner because it alone sees
cross-account budgets and decides what to admit; net should report and not hold. The
alternative is to put the bucket in net and have the engine ask it, and `Account::throttle_keys`
already exists to make the question askable.

### 3.4 The engine classifies by protocol in one place
`mutation/campaign.rs` `classify_item_outcome`:
`if uncertain.error.protocol() == Some(Protocol::Ews) && uncertain.error.operation() == Some(AccountOperation::BulkMove) { MutationBucket::Unresolved }`.
The plans are emphatic that the engine is not a classifier. This should be a property the
account declares ("an uncertain move cannot be read back by source id"), or a
`ReconcileAdvice` shape (no `CheckTarget`) that the EWS producer emits. As written, a
second provider with the same property needs another engine edit.

### 3.5 `DurableCheckpointSet::new` can panic, and its lane mapping is duplicated
`consumer.rs` `CheckpointLane::of` does `_ => unreachable!(..)` on a non-exhaustive
`Checkpoint`. `control.rs` has a second lane mapping, `DurableStream::of`, which maps the
same case to `Unkeyed`. But `announce_durable` immediately passes every value into
`DurableCheckpointSet::new`, so the graceful copy feeds the panicking one. Two copies
disagree. Make one mapping, owned by `bifrost-types` next to `Checkpoint`.

### 3.6 An envelope from a newer engine wipes the account
`bifrost_types::wire::cursor::decode_envelope` returns `SchemaIncompatible` for
`version > ENGINE_VERSION` as well as for `version < MIN_MIGRATABLE`. The engine turns
that into `Engine(SchemaIncompatible)` (`engine_errors::cursor_decode_failure`), and
`engine/recovery/schema.rs` `handle_schema_incompatible` **clears every durable row of
the account** and re-walks. This is the plan's decision ("version > ENGINE_VERSION:
SchemaIncompatible"), and it is wrong for the plan's own reason: "format changed, throw
away the cursor means a 20-hour re-sync". A ratatoskr rollback (new build deployed,
regression found, old build restored) would wipe every account's sync state on first
read. A future version is not corruption. It should refuse the account (operator
attention, `PauseReason::RetryBudgetExhausted` or a dedicated reason) and leave the rows
for the newer engine. Since `MIN_MIGRATABLE == ENGINE_VERSION`, *any* envelope bump also
means an account-wide wipe. The migration chain the plan promised as the answer to this
cost does not exist yet.

### 3.7 `PauseReason::TenantThrottle` is dead
Its doc comment says "The engine never emits this reason. Tenant throttles are enforced
through throttle holds." A public enum variant that is documented as never produced is a
leftover. Since the enum is `#[non_exhaustive]`, removing it costs nothing (it removes no
capability; it is a reason nobody reports).

### 3.8 Smaller items
- `lib.rs` doc: "Compile-time clean: the engine depends only on `bifrost-types`" is false.
- `push/mod.rs`: `InvalidationSinkInner::dropped()` claims a metric name that does not exist.
- `throttle.rs`: four `#[cfg(test)]` wrappers (`record_throttle`, `record_reconcile_throttle`,
  `resolve_throttle_key`, `STAMPED_BUDGET_FALLBACK`) plus `record_repair_throttle`,
  `observe_failure_throttles` and `record_for`, all of which are `bucket.observe` or
  `bucket.record` under another name. Test-only doors to the same function multiply the
  surface without adding a path.
- `recovery::retry_delay` and `reconcile_delay` are identical.
- `backoff.rs` `with_failures` rebuilds `BackoffPolicy::new(policy.initial(), policy.max(),
  policy.jitter())` from itself. It reads like a clone that re-validates; if it is, say so.
  If not, it is a no-op.
- `SyncControl::record_checkpoint` is `pub`, documented as a "foot-gun, kept on purpose,
  unreachable from every engine path". A published method that is wrong to call should not
  be published. Pre-1.0 rules allow narrowing it.
- `ConcurrencyBudget::mutation_permits` keeps "historical `max(1)` rounding for backwards
  compatibility" in a pre-1.0 crate whose policy is that breaking is fine.
- `engine/bulk.rs` doc mentions "(sync-D5)", a ledger id from a deleted findings document.
  The comment points at nothing.

---

## 4. Plan tensions: which way the code went

### 4.1 Does bifrost-sync depend on bifrost-net?
The plans conflict: bifrost-sync says never, and the net plan's bandwidth meter section
says "the engine already depends on bifrost-net for the HTTP path". **The code went with
the net plan, for bandwidth only.** It was settled once and used consistently: every use
is bandwidth. My verdict is that the bifrost-sync plan was right. Both uses can be routed
through the `Account` trait or a `bifrost-types` trait (1.1), which removes the
dependency and the 1 Hz polling task.

### 4.2 How priority reaches the net rate governor
The net plan said `Control::priority`, then Background/Bulk divide the bucket by 4/8,
and Foreground gets a reserved 25%. **The code went nowhere.** The path is
`Control::priority` -> `watch` -> `SyncControl::apply_to` -> `Account::set_priority` ->
`AccountNet::set_priority` -> a `Mutex<Priority>` nothing reads (3.1). Priority acts only
in sync's scheduler, which orders *admission of engine work units across accounts*. This
was settled consistently, as "not at all", in every HTTP crate. **Worse than the plan.**

Note that the net plan's design was itself questionable. Priority is per-account, while
the bucket is per-host and shared across accounts, so "this account is Background" cannot
coherently shrink a shared bucket. What the user actually needs is per-*request*
priority: open-this-message beats inventory page, even on the same account. Neither plan
has that, and the code has the wrong half of it. The right design is priority carried on
the request (engine work admitted at lane X stamps X onto the calls it makes, via a
task-local or an `Account` call parameter), with the governor serving its FIFO by lane.

### 4.3 Semaphore versus token bucket
The bifrost-sync plan said semaphore for concurrency in sync, rate-shaping in net. The net
plan said a token bucket per host, with Graph "3 in-flight via the existing semaphore"
translated into a bucket. **The code did both, each in its layer**: `scheduler/budget.rs`
is a two-level semaphore (global 64, per-account 8 split 6/2 sync and mutation), and net
has a FIFO token bucket per host plus `ConcurrencyLimit`/`LimitKey` concurrency gates (for
example Graph's `concurrency_key` per mailbox budget). Settled consistently, and this is
the right split: count is the engine's constraint, rate is the provider's. One caveat:
the two do not know about each other. An engine permit is held while the call waits in
net's bucket or net's retry sleep (3.2), so engine concurrency is consumed by
transport-level waiting. A cheap improvement is for net to return a hold instead of
sleeping past a threshold, which lets the engine release the permit.

### 4.4 Tenant-wide throttle scope: engine behaviour or observability?
The error plan said observability only "in this phase". The convergence and net plans said
Graph maps to `Tenant`, and "the engine pauses tenant-wide". **The code went a third way.**
`ThrottleScope` is now `{CurrentOperation, ScopedResource, Account}`, and there is no
`Tenant`. Cross-account throttling is a provider-**stamped** `ThrottleBudget` (Graph stamps
`graph-outlook|{origin}|{budget_owner}`, per mailbox per app, which is how Graph actually
throttles; Gmail stamps a quota budget), and an account **declares** which budgets a unit
of work consumes (`Account::throttle_keys(ThrottleWork)`). The engine records the deadline
under the budget key, and every wait site (reconciler, drive admission, mutation cohorts,
recovery pacing, push supervisor) checks the declared keys. So it **drives engine
behaviour**, at finer grain than tenant. `PauseReason::TenantThrottle` is the dead residue
(3.7).

Verdict: **better than either plan.** A tenant-wide pause for a per-mailbox 429 would
freeze every mailbox in an enterprise for one user's throttle. The
declare-and-stamp model is the most thoughtful design in my scope. The cost is the
duplicated stores (3.3) and that the push subscribe path cannot declare keys, so it grew
its own store.

### 4.5 Do net's internal retries and the engine's retries stack?
**Yes, in production** (3.2). Net retries 3 times internally, honouring `Retry-After` up to
60s. The protocol crate maps the exhausted budget to `AccountError` `Retry` with a hint.
The engine records the hold and retries at the lane's cadence, the mutation campaign
retries up to `mutation_max_retries`, and recovery reopen has its own
`REOPEN_RETRY_BUDGET`. Nobody decided this; each layer was built to its own plan. Net does
gate replay on idempotency, so the stacking does not replay non-idempotent writes, which
is the dangerous case. The cost is latency and permit occupancy, not correctness.
Recommendation: under the engine, protocol crates should build `AccountNet` with retries
limited to connection-level failures before any byte was sent (where retrying is
genuinely free), and surface every server-advised wait as `Retry` advice immediately. The
engine's hold system is strictly more capable: it is shared across lanes and accounts, and
it does not hold a permit.

---

## 5. Built without a plan

| Thing | What it is for | Would a user or consumer notice its absence? |
|---|---|---|
| Push session supervisor, `PushHealth`, lanes (`push/supervisor.rs`, `health.rs`) | Uniform reconnect, backoff, park-on-terminal, health surface, post-gap reconcile | **Yes.** Health drives "push is down, polling" in the UI; uniform reconnect is correctness. |
| Subscription registry with intent, owed, debt and orphans (`push/subscription.rs`, `teardown.rs`) | Push coverage survives reopen; no leaked server subscriptions | Yes for survival. The leak accounting is mostly operator-facing and could be much smaller (7.3). |
| `SinkPush` refusal; `WatchEvent::{Terminated, Warning}` | Out-of-process watchers report failures into recovery | Yes for webhook-based Graph. |
| Throttle budgets and declarations (`throttle.rs`, `Account::throttle_keys`) | One mailbox's 429 pauses exactly the work that consumes that budget, across accounts | **Yes.** Without it, either everything stalls or the provider gets hammered. |
| `engine_state` watch, `AccountControl` events, `PauseReason` | Retained explanation of why an account stopped | **Yes.** |
| Desired-state reassertion in mutation campaigns | Flag or destroy re-applied when read-back shows it did not land | Somewhat: fewer "could not confirm" rows. A policy decision nobody ruled on, but it is capability-gated. |
| Per-target `MutationReport` with `Unconfirmed`/`Unsent`/`Downgraded` | Honest per-item result | **Yes.** |
| Caller-version (`*_if_version`) bulk variants | Optimistic concurrency from the consumer | Yes for multi-client conflict handling (the plan's open question on mutation conflict policy). |
| `repair.rs`: inventory coverage debt repair, object and region lanes | Re-announce objects an inventory walk failed to represent before the cursor moved past them | The object lane: plausibly yes (silent missing messages). The region lane: **no**. By its own module doc it has no producing account ("Graph's only region is a CheckpointBarrier by construction"); it is built and tested against this crate's reading of a contract nothing implements. Machinery serving machinery. |
| AckToken with keyring (`AckTokenFault::KeyUnknown`), HMAC-style tokens, attachment fences | Consumer acks are authenticated and cannot cross attachments | Consumer-facing complexity (a consumer must manage an ack keyring) for a threat model (a consumer forging its own acks?) no plan describes. Another auditor owns the cursor side. From the error surface I own, it looks like over-engineering. |
| `CheckpointLatch` | Overlapping `checkpoint_now` | Only as a fix for its own design (1.8). |

---

## 6. Scale: where the growth went

In my scope, growth went to:

1. **Teardown and lifetime correctness**, at least 40% of non-test lines: activity guards,
   publication retirement, latch ownership, subscription debt, never-cancelled asks,
   drain bounds, "a dropped future must not leak X". Each piece is a fix for a found
   leak, and AGENTS.md's own lesson ("a fix aimed at a resource leak produced a new
   resource leak three times running") describes the process that made them. This buys
   something real (no hung `pause`, no leaked Graph subscriptions), but it buys it with
   point fixes rather than structure, so the next change will open the next hole.
2. **Throttle and recovery plumbing**, which buys user-visible behaviour (4.4).
3. **Honest outcome vocabularies** (`TargetOutcome`, `AckOutcome`, `CompletionRefusal`,
   `PushAskStall`), mostly worth it, and occasionally over-specified (a 40-line doc
   comment on one error variant that lists four call sites and their sub-cases is an API
   that is too hard to use correctly).
4. **Comments.** Easily a third of production lines are comments. Most are accurate
   design rationale, and that is valuable, but many are review transcripts ("Before this
   arm existed...", "The first implementation compared...", "used to ride inside the
   wire cause this replaced") that narrate history instead of stating the invariant.

What is machinery serving machinery: the region repair lane, the ack keyring, the
ProtocolSalt, the fanout helper with no caller, the duplicate throttle stores, and
`control.rs`'s role as a facade over the coverage ledger.

---

## 7. What I think of the current code

### 7.1 Good
- The recovery dispatch is small, central, and actually used everywhere. Its four arms
  are handled at every lane with a comment explaining the lane's choice. That is what the
  error plan wanted, and it held.
- The ingress (`push/ingress.rs`) is a small, correct, runtime-independent primitive. A
  model for the rest.
- The reconciler's lease-before-admission and defer-on-hold logic is subtle and right,
  and its comments explain why.
- The push supervisor moves a cross-cutting policy into one owner.
- The throttle model is well designed at the type level (declare/stamp/lift).
- Mutation outcomes are honest.
- Comments state the enterprise-user expectation that settled each decision, as AGENTS.md
  asks. A reader can disagree with a reason.

### 7.2 Bad
- **`SyncControl` is a god object.** The consumer-facing control, the activity counter,
  the publication ledger facade, the durable-snapshot cache, the lane retirement registry
  (with a `Weak<FencedStore>` bound once through `OnceLock`), the engine-state watch and
  the control-event bus share one `Arc<Inner>`. Consumers get the whole thing (`pub use
  control::SyncControl`, "exposed so tests / consumers pattern-match on the concrete
  type"). The consumer contract should be the `Control` trait plus an `AccountStatus`
  watch. Everything else belongs to the engine's coverage and writer modules, not to the
  handle.
- **Quiescence-based `pause` couples the consumer's ack discipline to the engine's
  liveness.** The fixes for that coupling are scattered: lag abandonment, receiver-drop
  sweeps, the Stop arm. A cleaner contract is for `pause` to return as soon as no *new*
  work can start and in-flight provider calls have returned, reporting the durable set
  *as of then*, with unacked publications listed as such. The consumer already gets an
  explicit `AckOutcome` per ack; it does not need `pause` to wait for its own acks.
- **Concurrency correctness relies on comments and orderings, not types.** "Installed
  first, a publisher that reads the new generation does so after the install (`SeqCst`)",
  "Sampled BEFORE the fence check", "Fence BEFORE the epoch". These are invariants a
  future edit will break without a compiler error. Each such pair wants a single method
  that does both steps in the right order and is the only door.
- **Fault-tolerance machinery has outgrown observability.** The crate has more
  states-of-failure than any tool to see them in production (1.9).

### 7.3 Would I want to maintain it?
Parts of it (ingress, recovery plan, throttle, readback): yes. `control.rs`,
`push/subscription.rs` and the debt and ack machinery: not in this form. If I could
rewrite with no constraints:

1. **Control:** split into (a) `Control` trait plus `AccountStatus` watch (state, pause
   reason, push health, durable set); (b) an engine-internal `ActivityGate` (admission and
   quiescence) and a `CheckpointRequests` counter replacing the latch; (c) the publication
   ledger addressed directly by the writer and producers, never through the handle.
   `pause` stops admission and waits for in-flight calls only.
2. **Push subscriptions:** model each wanted push as a reconciled desired state
   (`intent: Set<CursorScope>`) with an actor per account that owns every remote handle
   and is the only code that ever calls `push_subscribe`/`push_unsubscribe`. Callers send
   it messages and get answers. Debt counters, never-cancelled asks with cross-attachment
   admission, and the five-state rows all collapse into the actor's own state, because
   nothing outside it can hold a handle. Detach becomes "tell the actor to converge to
   empty within N seconds; whatever it cannot delete it reports". The actor outlives the
   attachment by design, keyed by account id. Today's code effectively reimplements an
   actor with locks and counters.
3. **Throttle:** one deadline store in sync. Net reports holds and does not keep them.
   Push subscribe declares its keys like everything else.
4. **Priority:** carry it per request (4.2). Delete `AccountNet::set_priority` until then:
   a knob that does nothing is worse than no knob.
5. **Mutation:** accept a stream, emit per-cohort progress events, and finish with the
   per-target report. Build cross-account fanout on top of it. Delete `ProtocolSalt` and
   the `protocol` parameter.
6. **Observability:** add the spans and counters the plan listed, with a feature-gated
   `metrics` dependency. This is the one plan section I would restore verbatim.
7. **Schema:** a newer-version envelope parks the account for operator attention instead
   of wiping it (3.6), and the first real `ENGINE_VERSION` bump must ship with a migration
   rather than a wipe.

The recovery dispatch, ingress, reconciler core, push supervisor and read-back guards I
would keep largely as they are.

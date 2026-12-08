# How the engine classifies and reports failures

Structured degradation, the engine `Error`, termination and warning dispatch,
shared stream failure dispatch, throttle observation, and direct-call scope
recovery. The `AccountError` contract itself is in
[error-model.md](../error-model.md).

## Structured degradation

Scheduler pressure is `AdmissionFailure::LaneFull { priority, capacity }`.
Forgotten account budgets, poisoned budget locks and closed pools retain distinct
variants through the scheduler's response channel. The wire-start gate retries
only full lanes; permanent admission failures stop the drive. Conflicting caller
versions retain their target id, and an inventory `Done` for the wrong scope
retains expected and actual scopes.

Engine advisories use `WarningKind::Engine(EngineNotice)` and preserve the
originating `AccountError` where one exists. `ChangeDelivery::publish_warning`
fills an absent warning scope from its `EventScope`, preserving a producer's
more specific scope. IMAP strategy warnings retain `StrategyDowngrade`.
`BackfillRegistry` distinguishes never-started `Pending`, `Retrying`,
`Throttled`, `OperatorBlocked`, `RestartingAfterLoss`, `Running` and `Completed`.
These are live scheduling observations; durable resume remains store-owned.
A failed writer barrier query stops the walk as a retryable observation failure;
it cannot claim `OperatorBlocked` without an observed operator barrier.

## Error / Terminated / Warning

Engine-authored account errors use `AccountErrorBuilder::new(PrimaryCause)`.
Scope-directed state causes contain their required `CursorScope`; throttle
evidence lives in the primary rate or quota cause and survives decoration and
partial-commit records. See `reference/error-model.md`.

The engine-side `Error` in `crates/sync/src/error.rs` is distinct from
`bifrost-types::AccountError`. Its variants, grouped by what they answer:

- **Attachment**: `AccountNotAttached`, `StaleTopology`,
  `AccountAlreadyAttached`, `AccountBusy`, `AttachmentFenced`,
  `ShuttingDown`, `Paused`, `TeardownPanicked`
- **Open and establishment**: `OpenFailed`, `EstablishCursorFailed`,
  `EstablishCursorTerminated`, `InventoryUndelivered`,
  `InventoryCheckpointUnsupported`, `InventoryCheckpointMissing`,
  `CursorScopeMismatch`, `Superseded`, `LaneRetirementPending`
- **Persistence and acknowledgement**: `CheckpointStore`,
  `SchemaIncompatible`, `LedgerUnreadable`, `AckRejected`, `AckToken`,
  `AckStore`, `DeliveryLedgerMismatch`
- **Scheduling and campaigns**: `Admission`, `ConflictingCallerVersions`,
  `WaitBudgetExhausted`
- **Push**: `PushTeardownUnconfirmed`, `PushSubscribeStalled`
- **Wrapped and other**: `Account`, `Other`

Stream termination is the `SyncEvent::Terminated(AccountError)`
variant; the engine dispatches every termination through
`crate::recovery::plan_recovery(error)`, which collapses
`AccountError::recovery()` into the closed
`RecoveryPlan { Retry, Reconcile, Engine, Terminal(Fatal) }` enum.
`RecoveryClass` is non-exhaustive, so this boundary cannot enforce
compile-time exhaustiveness. It matches the three actionable advice variants
directly, validates terminal errors with `Fatal::try_from`, and routes unknown
nonterminal advice to operator override rather than panicking or replaying.
The operator warning retains the bounded `UnsupportedRecoveryClassification`
reason and the original error. Its support-only message and protocol detail
include the rejected recovery classification's debug representation, so an
operator can identify which advice the engine could not handle. Classification
text remains diagnostic evidence, never a new dispatch input. Operator
override is IT configuration, so the warning stays in support diagnostics.
`Engine(EngineDirective::*)` directives drive
`restart-scope` / `restart-account` / `downgrade-strategy` /
`downgrade-capability` / `schema-clear` / `operator-override` /
`disable-scope` flows. `DisableScope` quarantines a single cursor scope,
for example after a shared IMAP folder becomes inaccessible. The engine
retires the scope as a provider deletion does (lifecycle epoch, fence, then
registry), which revokes every obligation recorded for it before the
quarantine, drops its parked repairs, deletes its durable cursor, drops it
from the membership index, calls `Account::push_withdraw_scope` on the current
instance, and broadcasts a scoped `WarningKind::Engine(EngineNotice::ScopeDisabled)`
warning with neutral text and the original error attached. The poll loop
self-drains on the next iteration and siblings keep syncing without an
account pause or an auth-lost state. Push
withdrawal is the enterprise expectation that a revoked folder stops being
watched and resumes when access returns: the subscription registry row is
left alone, and so is the consumer's push intent that reattach recreation
reads, and a scope re-establishment that commits a live cursor calls
`Account::push_restore_scope`. Withdrawal is instance-local and unpersisted;
a reopened account starts with nothing withdrawn. Providers may keep
coverage at the granularity they support; those that take the no-op default
keep watching the scope. `Terminal(Fatal)` is the type-system collapse point
that enforces "the engine has nothing left to try"; both the terminal arms
(multiplexer and engine) emit a structured `TelemetryView` `warn!` rather
than writing to any built-in queue or dashboard. Any operator-notification
queue is the consumer's to build off the broadcast
`SyncEvent::Terminated`, plus the `EngineNotice::PushDegraded` warning for
push failures, which never terminate anything.

### Producer-emitted inventory warnings are forwarded, not absorbed

Both inventory front ends - `InventoryFusion::run_stream` and
`BackfillRunner::run_partition` - forward `InventoryEvent::Warning` onto
the account change stream as a `SyncEvent::Warning`, the same way they
forward `Terminated`. Only `Progress` is absorbed.

This matters because for two live producers the warning is the ONLY
announcement of a degrade the consumer would otherwise have to infer.
Graph's public-folder walk emits one when a folder passes
`PUBLIC_FOLDER_LIVE_IDS_CAP` and drops to additions-only, at which point
deletions stop propagating for that folder; `reference/graph.md` describes
that degrade as announced. IMAP emits one for a QRESYNC -> CONDSTORE
strategy downgrade.

The IMAP case is why absorbing these was worse than dropping an ordinary
message: `take_qresync_negotiation_warning` is a ONE-SHOT guarded by an
`AtomicBool` shared with the changes path. Backfill and deferred inventory
both reach it at attach, racing the multiplexer, so whichever lane arrived
first consumed the flag - and if that lane discarded the warning, the
changes path could never re-emit it. The consumer never learned the
account was running on a downgraded sync strategy.

Note this is distinct from the warnings the engine SYNTHESIZES
(`InventoryWalk::warn_coverage` for incomplete coverage, `announce_page_loss` for page
lanes). Those describe what the engine concluded; these carry what the
protocol crate observed.

The reopen listener never sleeps for a bare `RecoveryPlan::Retry`.
The originating poll, push, or mutation path owns an actionable retry;
the listener only records shared throttle deadlines and stays
available for engine directives. Sleeping there would serialize
restart and schema recovery behind a delay after which no operation was
actually retried.

Reopens use `ReconnectBackoff` with the shared `BackoffPolicy` jitter rule:
a uniform addition from zero through one quarter of the base delay, seeded by
UUID entropy rather than wall-clock resolution. The base starts at 1s and caps
at 5min; jitter may extend that cap by one quarter. The attempt budget is three.
The three reopen loops, lifecycle reconnects and backfill retries all use this
same pacing implementation. Named engine policies are constants built with
`BackoffPolicy::new`; provider push policies remain provider supplied.
Lifecycle (30s to 480s) and backfill (5s to 300s) disable
jitter. Backfill reaches its 300s cap rather than stopping at 160s.
`AttemptBudget` and `CumulativeWaitBudget` distinguish the reopen count from
the independent 300s repair hold budget. Per-scope re-establishment
dispatches each failure through `plan_recovery` rather than
blind-retrying every class: a `DisableScope` establish failure
quarantines the scope immediately (same rule attach applies), and a
terminal class skips the remaining budget straight into the
exhaustion tail - another attempt cannot repair it. Two exceptions keep a
cursorless scope owned. An attempt whose own committed reset handed back a
restart of the scope (a condemned lineage, a resumed walk's `RestartScope`)
before any fresh walk ran grants one extra attempt, once: on the last attempt
it otherwise served the restart and never walked. And a per-scope budget that
ends on `Error::CheckpointStore` parks the repair its continuation would
re-offer on the capacity recheck (a `Restart` condemns under the scope's owner
first) instead of terminating, while the scope is still cursorless at its
entry epoch and fence: a local store failure says nothing about the provider,
and an enterprise user expects the folder back once the disk recovers, not
an empty folder until restart. Pinned by
`a_repair_spent_on_the_checkpoint_store_parks_instead_of_terminating`. After
the budget is spent (or short-circuited terminal) the engine
broadcasts `SyncEvent::Terminated(last_error)` for the affected
scope (per-scope re-establishment) or for the account
(`RestartAccount`). When the last failure is engine-internal and has no
account error, the synthetic error derives
`Engine(OperatorOverrideRequired)` and retains the affected cursor scope;
it does not request another automatic scope restart. A provider retry,
reconciliation, or other engine-action error is also replaced with this scoped
operator-attention error at per-scope exhaustion; an already terminal error or
an existing operator-attention error keeps its classification. The
account-wide `RestartAccount` exhaustion tail applies the same rule to its last
error: terminal and existing operator-attention errors stay intact, while retry,
reconciliation, and other engine-action errors become account-scope operator
attention because no automatic action remains. That attention names the step
that kept failing. A failed or timed-out `AccountFactory::open` exhausts as
`Discover` with `AccountOpenRetryBudgetExhausted`, so the operator can
investigate the account connection. After open, reattach returns its failed
step with its error. Failed topology discovery or membership reads exhaust as
`Discover` with `AccountDiscoveryRetryBudgetExhausted`, directing the operator
to the provider's folder and membership listings. A restart exhausted on a
checkpoint-store error reports `CheckpointStoreRetryBudgetExhausted` on the
account, with no provider operation. This directs the operator to local sync
storage. An attempt aborted by the old account's push teardown (a refused or unanswered delete of a live
handle) exhausts as `PushUnsubscribe` with
`OperatorOverrideReason::PushTeardownRetryBudgetExhausted`, one aborted by the
RECREATE ask (a fault or no answer; a held ask slot degrades instead) as `PushSubscribe` with
`PushRecreateRetryBudgetExhausted`, and every other failure as
`EstablishCursor` with `EstablishRetryBudgetExhausted`. Pinned by
`account_restart_exhaustion_names_failed_open`,
`account_restart_exhaustion_names_failed_topology_discovery`,
`account_restart_exhaustion_names_failed_membership_read`,
`account_restart_exhaustion_names_the_stalled_checkpoint_store` and
`a_restart_exhausted_on_an_old_push_teardown_refusal_names_the_teardown`. The
tail then pauses with
`PauseReason::RetryBudgetExhausted`. Before it publishes anything it takes the
reopen lock and rechecks the request (stamp, scope attribution, and for an
unstamped request the generation installed when the restart began), as the
wait-allowance give-up does: a request whose account another replacement took
over meanwhile is satisfied, not failed, so it neither terminates nor pauses
the replacement. A push fault on the final attempt's
recreate ask does not reach this tail: that attempt commits with push polled
(see the reopen asks under push subscriptions).
When the restart came from a deferred walk, the walked scope is cursorless and
no poll would raise anything for it after resume, so under the same lock and
before the pause (`retain_walked_scope`, also run by the wait-allowance
give-ups and by an operator-override pause a walk raised) it is parked as a
`Resume` bound to the walk's incarnation, unless something already owns it
(a parked obligation, a pending clear it then joins, a cursor, a deletion) or
its fence moved. `Resume`, not `Restart`: a failed restart is no evidence
against the walk's acknowledged progress. An enterprise user who resumes the
account expects the interrupted folder to fill in. Pinned by
`a_walk_restart_that_exhausts_its_budget_keeps_the_scope_for_resume`.
Account exhaustion then publishes
`AccountControl::Pause(PauseReason::RetryBudgetExhausted)` and
flips the boundary to `Pause` so workers park, unless detach has already
published `Stop`. Auto-pause and `resume_account` preserve `Stop` atomically,
including when a watcher has not yet consumed it; a checkpoint waiter must
still see teardown rather than wait indefinitely for an acknowledgement.
Consumers subscribe
to the per-account `AccountControl` broadcast via
`SyncEngine::account_control_stream` and flip back via
`SyncEngine::resume_account`. The account-wide shape is pinned
end-to-end by
`tests/supervisor_restart_budget.rs::three_failed_reopens_terminate_and_pause_the_account`,
which runs under paused time so the recorded per-attempt open instants
exercise the bounded reopen schedule under the shared jitter envelope.

`EngineDirective::OperatorOverrideRequired { reason }` auto-pauses
the account with `PauseReason::OperatorOverrideRequired` and emits
`WarningKind::Engine(EngineNotice::OperatorOverrideRequired(reason))`.
The notice carries the typed reason and the warning carries support-only
detail.

`crate::throttle::ThrottleBucket` is engine-wide (one per
`SyncEngine`, shared by every slot): deadlines keyed by
`ThrottleKey::{Owner, Folder, Account, Budget}`. `Budget` is the only key that
crosses accounts. `ThrottleScope::CurrentOperation` is a per-call hint and
never enters the bucket.

Each attachment receives a view of the shared deadlines fenced by its shutdown
token. Detach preserves deadlines already observed: an enterprise user who
reattaches after a 429 must still honor that server wait. After retirement, the
old view cannot add or extend `Account`, `Owner` or `Folder` deadlines, since
the account id can now belong to a successor attachment. This applies even to
a provider response completing late. Such a response still returns its local
pacing deadline to cleanup. `Budget` observations remain shared even when late:
an explicitly named provider limit describes server capacity independently of
the slot, and reattaching must not bypass it. Providers needing a late hold to
cross attachment boundaries must stamp that stable budget identity. The new
attachment has its own live recording fence and consults the existing shared
deadlines.

Retry ownership is split by wait length (`reference/net.md`, "Who owns a
retry"): `bifrost-net` sleeps only short server waits (5 s by default) and
returns every longer one at once with the server's uncapped hint, so every long
wait reaches the engine. A 429 retried entirely inside `bifrost-net` - a short
one - does not reach this bucket: the
engine records returned `AccountError` evidence, not individual HTTP responses.
Protocol error observers can record the response in net's shared hold registry;
requests using the matching `hold_gate` then encounter that hold before dispatch,
including net-internal retries. Another work item declaring the same engine
budget is not parked by the engine for an absorbed response. It encounters the
hold only if its transport uses that shared net gate; work on other transports
or gates gets no engine-wide protection from that response. A surfaced ordinary
server throttle can populate the engine bucket, while a net `LocalHold` remains
operation-only pacing to avoid recording net's deadline again. This boundary
keeps successful transport retries transparent to the user; it is not a promise
that every observed HTTP throttle pauses all work sharing an engine budget.

**Scope pacing.** A server hint that names no throttle key - a
`503 Retry-After`, a hinted plain 5xx, a throttle lifted to no key - records
nothing in this bucket. Because net now hands such waits up instead of sleeping
them, a failed scope drive records the hint on the scope itself
(`CursorRegistry::pace_scope_for_drive`, from `recovery::scope_retry_deadline`)
while it still holds the scope's drive lease, fenced by the drive's generation
so a late result cannot pace a re-established scope. Both producers check it
(`scope_retry_not_before`) inside the lease before admission and treat it as a
scope-local `Held`: the poll loop sleeps it out, the push reconciler defers the
scope and its timer and readiness scan include it, so a fresh push hint a second
later re-defers rather than driving before the server asked. Scope deletion
drops the pace; a topology replacement that retains the scope keeps it. A
retryable or reconcilable failure with no hint, or a zero or elapsed one, paces
the scope for `HINTLESS_RETRY_WAIT`, so neither producer re-drives it hot.

Keys reach the work they hold two ways. A key LIFTED from a
`ThrottleScope` (see below) is the account's own `Account` key or one of its
`Owner` or `Folder` keys. A key DECLARED by `Account::throttle_keys` for
the work about to be driven is looked up literally by
`recovery::throttle_wait`, so an account that has
never failed still sees the first deadline a sibling recorded under it.
Every wait site asks the account what its work consumes, through
`recovery::declared_keys`: the poll loop and the reconciler for the scope
(`ThrottleWork::Scope`), the backfill orchestrator and partition runner and
the deferred-inventory worker for the scope, the mutation campaign for its
unresolved targets plus a move's destination and supplied source
(`ThrottleWork::Objects`, `ThrottleWork::Membership`), and the read-back for
every id in `unresolved_readback_ids`. Recovery-driven establishment
(`run_establish` in `engine/establish.rs`, for scope recovery and replacement
accounts) honours account-wide holds and the current account's declarations
for `ThrottleWork::Scope`. Before every attempt, including the first, it
waits for both those holds and the previous failure's local deadline.
Failures record shareable Retry or Reconcile holds before rollback or close,
and throttled failures pace on their holds instead of the jittered backoff.
Hold waits do not consume attempts, but share a cumulative
`REPAIR_WAIT_BUDGET` allowance per scope repair or account restart; expiry
never authorizes a provider call and ends recovery with the distinct warning
`recovery wait budget exhausted`. The promise is bounded additional throttle
delay, not bounded transaction occupancy. A scope establishment that runs out
its allowance leaves a cursorless scope nothing polls, so it parks the repair
its continuation would re-offer (`DeferredScopeRepairs::park_hold`) until the
observed hold for the pinned account and scope ends, and at least the capacity
recheck: an enterprise user whose server throttled the client expects the
folder to fill in once the throttle lifts, not to stay empty until the next
restart. An unserved `Restart` already parked at that epoch is kept, with its
wake moved behind the hold, since a restart purges before it paces. Pinned by
`a_wait_allowance_spent_on_a_hold_parks_the_scope_until_it_ends` and
`a_hold_park_moves_a_pending_restart_behind_the_hold`. Restart retries keep the failed
scope's declared keys and local deadline and wait before opening another
replacement; replacement establishment asks the replacement account for its
declarations. Recovery repairs resolve an absolute hint once
(`record_repair_throttle`), keep a local monotonic deadline, and pass an
equivalent duration hint to the shared recorder. Recovery establishment
rechecks holds after the checkpoint writer responds, before driving the
provider. Restart rechecks after acquiring the reopen lock and releases both
lock and activity before waiting on a newly discovered hold. Every teardown
refusal records its holds immediately; the first refusal remains the returned
error, while local pacing keeps the longest deadline. Recovery also records
holds from replacement-subscription unwind failures, both account-close
failure paths, and best-effort membership refresh failures; cleanup keeps the
original result and the longest local deadline, and membership refresh stays
best-effort. The wait is the longest pending
deadline across the account-wide keys and the declared ones. `Owner`, `Folder` and
`Budget` keys are never part of the account-wide wait: they hold one
mailbox's work, and reach it only by declaration. IMAP declares its
`ThrottleKey::Folder` for a folder scope, a folder's objects and a folder
membership; Graph declares the Outlook mailbox `ThrottleKey::Budget` each
scope, object and destination folder is routed to, plus the primary
mailbox's budget for an EWS push registration (its id translation); Google
declares its Gmail project budget for the work routed to Gmail, `users.watch`
included; every other crate declares nothing and waits on account-wide holds
only. Push registration has two wait sites, both reading
`ThrottleWork::PushRegistration` and both refusing rather than waiting:
`subscribe_push`, on the installed account, and a reopen's RECREATE and RETRY
asks, on the replacement.

`engine/drive_start.rs::DriveStart` owns new wire admission. The slot exposes
it through `AccountSlot::drive_start`; worker contexts borrow the same services.
It registers activity only under `Run`, sleeps account holds before consulting
scope keys, and checks the current account's declaration before and after
scheduler admission. Every internal wake repeats registration and reloads the
account. Boundary changes cancel queued admission so a pause cannot wait on an
activity stranded in that queue. Refusal releases both permit and activity.
Scheduler overflow uses one second across new-drive callers: it is transient
engine pressure, so it consumes no provider retry budget and must not spin or
inherit a scope's adaptive poll cadence.

Poll and push claim the registry drive lease before asking this gate for
budget, then recheck the registry generation after admission and before the
wire. They therefore retain no scheduler permit while waiting for that lease.
The lease owner can wait for budget, account holds or scheduler overflow pacing;
the competing producer waits behind it. This is deliberate serialization of
interchangeable poll and push work, preserving permits for unrelated scopes
rather than prioritizing a second drive of the same cursor.
Backfill partitions, deferred inventory, mutation submissions and read-back,
orphan teardown and operator repair use the same gate. Their reactions to a
scope-local hold remain local: park the walk, requeue the scope, defer the hint
or schedule the cohort's next readiness.

Recovery uses the same admission implementation with two explicit differences.
`RepairPacing` owns its cumulative hold allowance, so the gate returns holds
instead of sleeping them. Recovery pins the account owned by its reopen
transaction, which may be a replacement not yet installed in `current`; it
must never substitute the live account for that replacement. The outer admitted
activity and reopen lock span delete-then-establish and provisional-row work,
including pacing, so a pause cannot report a half-finished recovery as idle.
Only per-attempt budget and inner activity are released for holds. Both scope
recovery and replacement open order the reopen lock before scheduler budget;
the opposite order can deadlock a restart against a scope repair waiting for
the same one-permit budget. Restart releases the lock and activity when a hold
lands in either wait, and charges the next hold wait to `RepairPacing`.
Establishment rechecks the original scope fence after writer and admission
waits, before provider establishment and inventory fusion.

The guarantee is drive-start granularity. Each site checks immediately
before driving, and checks again after every wait that precedes the drive
(a retry-advice sleep, a pause park, scheduler or lane admission, and - for
the poll loop and the reconciler - the drive lease, checked inside the
lease-protected closure before `changes_stream` is called), asking the
declaration of the very account snapshot the work then runs against (a reopen
during the waits can install an account that declares different keys), because a
deadline recorded during those waits existed before the drive started; on a
hold the permit is released rather than carried across the throttle wait. A
deadline recorded mid-drive is honoured at the next drive or attempt; pacing
inside one drive is the protocol's own retry hint.

A wait that holds one scope must not stall the others behind it, and three
callers walk scopes one after another. The push reconciler keeps scopes held
by a SCOPE-LOCAL key in a deferred set owned by its run loop, re-driven by a
timer once the earliest hold lifts; only the scope is kept (no cursor, lease,
permit or activity guard), parking and deletion are re-checked at dispatch,
and a hint that arrives during a drive is read after it and re-marks the
scope, so no invalidation is lost. A throttled hinted drive is deferred only
when a hold actually covers it, else it is skipped as before and its poll loop
catches up. The backfill orchestrator defers a scope-locally held scope on the
scan (`BackfillScan::defer_until`, kept apart from the failure ramp) and walks
the next one. The deferred-inventory worker requeues a held scope behind the
others and sleeps only once every queued scope is held. An ACCOUNT-WIDE hold
blocks every scope equally and is slept out inline at all three - BEFORE the
scope-local decision, so a short account hold overlapping a long mailbox hold
cannot leave the held scope in an inline wait with the others behind it.
Scope-local holds between backfill partitions park the walk (see Backfill);
account-wide holds still sleep inline. A mutation campaign schedules throttle
cohorts independently. A held mailbox cohort does not delay a free cohort's
ready submission, retry, or read-back. Each action honours the account-wide
holds and its current declared keys, with a second check after admission. No
admission permit or activity guard spans a hold wait, and waits never consume
mutation attempts. Account-wide holds still cover every cohort.

Both sides are wired. Recording: the reopen listener, the poll loop's
and push reconciler's per-drive Retry and Reconcile arms, the sink's
synchronous `WatchEvent::Terminated` handler,
and the mutation campaigns (per-item outcomes and stream-level
terminations) and their read-back (every per-item hydration failure the
guard absorbs as uncertain, through the crate-internal
run_object_readback path, plus a returned stream-level termination) funnel through
`recovery::dispatch_stream_failure` (classified failures) or
`recovery::observe_failure_throttles` (observation only), which record every
primary, sibling and cleanup leg via `ThrottleBucket::observe`, and the local sleep those arms
observe comes from `recovery::retry_delay` /
`recovery::reconcile_delay`, which wait the carried `RetryHint` when it is
longer than the caller's floor (one second here) and the floor otherwise: a
zero or elapsed hint never shortens it, since net does not sleep after its
terminal attempt and an enterprise user expects a failing folder paced, not
hammered. A failed drive also paces its own scope for at least that floor
(`recovery::scope_retry_deadline`, recorded under the drive lease), so the
other producer cannot re-drive it hot on the next push while the poll loop
sleeps; the pace is scope-local, never a shared throttle. An error that stamps throttle budgets
(`AccountError::throttle_budgets`) is recorded on exactly those
`ThrottleKey::Budget` keys and nothing is lifted from its `ThrottleScope`:
recording the account key as well would pause every sibling mailbox the
budget exists to keep running. A stamped budget with no hint is held for the
same one-second fallback the observer sleeps, so a sibling declaring it is
paced alike. An unstamped hintless error records nothing, except on a
lifted narrow key, which receives the same fallback: IMAP's folder-scoped
`[LIMIT]` carries no hint, so it records `ThrottleKey::Folder` with the original
FolderId. `ErrorScope::Mailbox` uses the explicit FolderId conversion and
`ErrorScope::Owner` records a PrincipalId owner key. `AccountError::throttle_holds`
owns this projection, and both recorder paths consume it. Principal and container key
spaces remain distinct even for equal strings; `FolderType` errors preserve
their FolderId just like `Folder` errors.
A mailbox throttle carrying no mailbox identity at all remains local to the
current operation: degrading it to the account key would widen a per-mailbox 429
into an account-wide stall. There is no tenant- or provider-wide scope: a
provider whose throttle genuinely spans accounts stamps and declares a
budget, which needs no identity on the error. Reading happens at
every wait site listed above, re-checked after waking since a longer
deadline can land mid-sleep; cold-start hydration (the backfill runner and
the deferred-inventory worker) is the heaviest request lane the engine
drives, so it consults the same keys at the same boundary as its pause
checks rather than barrelling through a Retry-After that paused the
polls. An account's own `Account` deadline is deliberately retained until expiry: it describes the
stable account identity, not the connection incarnation, and prevents detach
plus immediate reattach from bypassing a provider wait. Expired waits are
pruned opportunistically, so retained entries are time-bounded.

Bucket deadlines are `tokio::time::Instant`, not `SystemTime`. Every wait
site parks the returned duration as a `tokio::time::sleep`, so a deadline
read on the wall clock is retired by a timer on a different clock; the two
agree only where tokio's clock IS the system clock. Under paused time they do
not, and the re-check loop then re-derives the full wait after every sleep and
spins without progress - which is why the deferral had no hermetic test until
the bucket moved. `tokio::time::Instant::now()` falls back to the system clock
when no tokio clock is in force, so production behaviour is unchanged. Nothing
persists a throttle deadline (the bucket is one in-memory `Arc<ThrottleBucket>` per
engine, never serialized), so a monotonic instant never has to survive a
process. The wall-clock-to-monotonic conversion happens at exactly one
boundary, `ThrottleBucket::observe`: it samples `SystemTime::now()` and
`Instant::now()` once and resolves every hold through `RetryHint::deadline`.
A relative server hint arrives already anchored at its response's receipt
(`Until`, a tokio instant) and keeps that deadline, so an error the engine
observes late waits only what is left of the server's ask; an absolute HTTP
date (`At`) is converted against the wall sample, and a caller-relative
`After` (the hintless fallback) anchors at the monotonic sample.
`account_throttle_wait` takes no `now` for the same reason: there is one
correct clock for a wait site, and a caller-supplied instant is how the wrong
one got read. Deadlines and the timers that retire them must use the same
clock domain.

`tests/throttle_defers_changes.rs` pins the engine-level fact the unit
tests cannot reach: that a recorded deadline actually defers `changes_stream`
(a scope that never failed - so it holds no retry advice and takes no local
`retry_delay` sleep - stops polling on its fixed cadence and resumes when the
`Retry-After` elapses). It asserts a poll COUNT flat
across a window many cadences wide and then RESUMING, not a total elapsed
time another timer could satisfy. `tests/throttle_budget_isolation.rs` pins
the declared-key half the same way: a stamped budget holds the scopes that
declare it, on this account and on a second attached account that never
failed (first-deadline reach), while a sibling scope on
another budget keeps polling (recording precedence). In
`tests/readback_guard.rs`, `a_campaign_waits_for_a_budget_its_targets_declare`
pins the campaign side across two accounts.

Cursor envelope schema mismatches at `get_change_cursor` are
translated through `crate::recovery::cursor_decode_failure` into an
`AccountError` whose derived recovery is
`Engine(SchemaIncompatible)`; the reopen listener then clears every
in-memory cursor and every durable checkpoint row of the account, including
untracked scopes and completion markers, and re-establishes each scope under
the same backoff/budget contract above. Per-scope failures
escalate per-scope (account continues for sibling scopes);
`RestartAccount` failure escalates per-account (every scope pauses).

`Warning` is a re-export of `bifrost_types::Warning` and is
outside the error model (advisory only, never aborts streams).

### Shared stream failure dispatch

`recovery::dispatch_stream_failure` owns classification, structured recovery
telemetry and throttle observation for primary/sibling/cleanup legs. It returns
the closed `RecoveryPlan` with provider advice unchanged, including absent hints.
Retrying lanes resolve their own one-second hintless fallback, so campaigns
retain disposition, read-back guidance and the source of timing advice.
Per-item mutation failures observe shared holds and classify without emitting
one stream-failure log per item. `observe_failure_throttles` also serves uncertain items and
read-back failures without authorizing replay. Item classification observes the
error once; its caller does not record it again.

Transport reconnect backoff and lifecycle's 30-second minimum remain local:
opening a failed long-poll proves no progress, and retrying at poll cadence can
hammer the provider. An injected watch has no owned connection to reconnect;
its retry becomes a warning after shared throttle observation. A reconciler
without a shared hold leaves the next attempt to the ordinary poll cadence;
with a hold it defers the scope without delaying unrelated scopes.

`recovery::REOPEN_WAIT` is the shared 30-second bound for replacement handoff
in poll drives, lifecycle, push supervision and reconciliation. Poll drives
wait after account-wide directives instead of continuing on their old cadence.
Scope repair retains cancellation through the scope token.

Publication and incarnation stamping remain at the producer that owns delivery.
Drive/fusion publishes termination before returning its recovery outcome;
terminal poll recovery parks without publishing again. Deferred inventory also
uses that published fusion outcome, so the reopen handler logs terminal advice
without a second event. Engine-owned push and lifecycle publish their own
terminal event. Injected watches remain unstamped because sampling the current
connection could label an old event as belonging to its replacement. Terminal
campaign items retain their accounting instead of stopping unrelated items.
These differences preserve one notification and the actual failure's ownership,
while shared dispatch prevents timing and throttle policy from drifting.

### Throttle observation

`ThrottleBucket` owns its mutex. `observe(account, error)` is the single
observation implementation: it consumes `AccountError::throttle_holds()`,
records shareable targets and returns the longest local deadline, including
operation-only holds. Repair uses that same deadline; retrying lanes own their
one-second hintless retry and reconcile pacing. Existing recorder functions
are forwarding entry points for their callers.

Net local-gate refusals retain `AccountError::is_local_hold()` provenance and
project to operation-only pacing, even with a stamped provider budget. Net
continues enforcing its original deadline; observation never installs or extends
a second engine hold for that leg. Other primary, sibling and cleanup failures
still record their own shareable targets.

## Direct-call scope recovery and inventory warning ordering

Direct hydration and PIM calls dispatch `RestartScope` errors to the account
supervisor with the generation of the incarnation that actually ran the call.
They still return the original error, without replaying the operation. Streaming
hydration dispatches item failures and terminations before yielding them; raw
content streams dispatch terminations. Opening mail in an enterprise client
should refresh a stale folder immediately, without waiting for its poll lane.
Advice uses a non-blocking send and is omitted when the bounded reopen channel
is full: the sync lane observes the same stale scope and can request recovery.
Consumer calls and stream items therefore return their errors without waiting
for supervisor capacity. Shutdown suppresses advice; replacement generations
reject stale advice. Direct streams retain only a weak slot handle for this
advice. Each item upgrades it for synchronous dispatch, so a consumer retaining
an unpolled or completed stream after detach does not retain the attachment's
channels or delivery resources.

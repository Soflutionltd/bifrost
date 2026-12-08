# How mutations are submitted and verified

The mutation pipeline, read-back guard, caller-version campaigns,
partial-write observations, and answer validation. The shared partial-commit
and recovery semantics are in [error-model.md](../error-model.md).

## Mutation pipeline

All three bulk operations share `run_bulk_pipeline`. `mutation/campaign.rs`
owns the private `Campaign` state: cohort execution identities, per-object
outcomes and effects, retry allowance, first failure, caller conflicts and
forwarded directives. Its synchronous transitions select ready actions, reroute
unsent targets, finalize abort and engine-block lanes, consume read-back reports,
and settle submissions. `Submission` owns one round's submitted and answered
sets, retry advice and deferred directives. This keeps every selected target in
final accounting across cancellation and cleanup, as a mail user expects.
`engine/bulk.rs` retains the public entry points and async driving: provider
streams, readiness waits, DriveStart admission, activity lifetimes and directive
delivery after those resources are released. The existing `CohortPhase` enum
and shared admission primitive remain in use.

Every bulk entry point returns `MutationReport`. Its `targets` field holds one
`MutationTargetReport` row per distinct selected target in first-occurrence
selection order. Each row carries its id, outcome, and the classified
`AccountError` for a terminal failure or engine block. Targets stopped before
submission carry the engine error that stopped further writes. The report
counts (`applied()`, `downgraded()`, `skipped()`, `failed_terminal()`,
`blocked_by_engine()`, `pending()`) are derived from those rows. A user who moved forty messages and saw three fail expects to be
told which three, and a client offering "retry the failed ones" needs their
ids; that settled the per-target shape.

`TargetOutcome` reports evidence, not scheduling state. The internal
`MutationBucket` map is converted once in `Campaign::finalize`:

- `Applied`, `Skipped` and `FailedTerminal` map directly; `Downgraded`
  carries the provider-reported `MutationEffect` (`effects()` iterates them).
- `Mismatched` and a never-resubmitted `ReadyReassert` -> `ObservedUnsatisfied`.
- `Unresolved` -> `Unconfirmed`.
- `Unsent` represents input the provider never took or a per-target
  `StoppedBeforeDispatch` verdict proving this attempt did not dispatch.
  Either preserves any earlier established result or uncertainty.
- Never-submitted targets: `BlockedByEngine` stays `BlockedByEngine`; a
  `PendingRetry` or absent bucket is `Unsent`.
- A submitted target in `BlockedByEngine` is reported `BlockedByEngine` only
  when its latest answer was an explicit `ItemOutcome::Failed` and no
  submission round ever ended with it unanswered. The `Failed` lane is the
  provider contract for a refused primary, so the engine stopped work on a
  refused target; an unanswered target swept into the block may have landed,
  so it is `Unconfirmed`. Any other surviving bucket on a submitted target is
  a finalize defect (debug assertion) reported `Unconfirmed`.

`pending()` is `Unsent + ObservedUnsatisfied + Unconfirmed`: a reporting
subtotal, not permission to replay. Retry exhaustion is a stop reason, not a
final outcome: the campaign reads back an exhausted retry candidate that may
have dispatched and reports `Skipped`, `ObservedUnsatisfied` or `Unconfirmed`.
A candidate the provider never took can remain `Unsent`.
`BulkPipelineOp` selects `SetFlags`, `Move`, or `Destroy`, which determines the
wire method and final read-back guard. Campaign flow:

1. Deduplicate targets and group them by the canonical set of throttle keys
   declared for each singleton target. Moves include the source and
   destination membership declarations. Every target belongs to exactly one
   cohort.

2. Allocate each cohort's idempotency key once through `IdempotencyVendor`.
   Retain that key across all retries. Re-declare the actual submitted set
   before every submission. A never-submitted target whose singleton
   declaration changes is re-routed; submitted and uncertain targets retain
   their cohort and execution identity.
   The post-admission check requires every unsent target to retain that
   declaration on the replacement account. A single unchanged sibling cannot
   authorize sending a rerouted target under the old cohort's identity.
   `declaration_matches_requires_every_unsent_target_on_the_replacement` pins
   this mixed-target case, rerouting and submitted-identity retention.

3. Schedule one ready action at a time: a submission, retry, read-back, or
   reassertion for one cohort. Save its state after the action and return to the
   scheduler. Readiness combines the current declared-key holds, retry
   deadline, and local reconcile deadline. When every action is held,
   sleep until the earliest readiness, selecting on shutdown. A replacement
   account wakes the scheduler to re-evaluate declarations.

   Admission remains mandatory. Scheduler refusal uses the shared drive-start
   retry of one second, without spending a submission or retry slot and with
   neither activity nor budget retained during that delay.
   Re-check declarations and holds against
   the account snapshot used after admission; release admission and return
   to the scheduler if readiness changed. Hold waits consume no attempts.

   `mutation_max_retries` counts resubmissions independently for each cohort,
   excluding its initial submission (zero allows only the initial write).
   `MutationConfig::retry_queue_cap` is one campaign-wide retry-target
   allowance. A target reserves a slot on its first scheduled retry and
   retains it for later retries. Excess targets remain `PendingRetry`
   and enter read-back rather than disappearing from accounting. Slots
   are reserved when retries are scheduled, before readiness waits, so a
   held cohort can consume slots before another cohort retries.

   Each round sets the cohort's next write no earlier than the latest of
   `HINTLESS_RETRY_WAIT` and every server deadline the round carried (the
   stream termination's and the per-item answers', resolved from one clock
   sample). It is a floor, not a fallback: a zero or elapsed hint, or none,
   still waits it, because net does not sleep after its terminal attempt and
   an enterprise user expects a retried send or move paced, not hammered.
   A reassertion authorized by read-back keeps the same deadline, so an early
   read leaves the rest of the wait and a late one adds none.

4. Read back unresolved submitted objects per cohort. Satisfied observations
   become `Skipped`; failed, missing or indeterminate observations become
   `Unresolved`. A valid unsatisfied observation may schedule `ReadyReassert`
   only for an unversioned flag or destroy target on an account declaring
   that door in `MutationReassertion`, with reassertable origin, no campaign
   error or engine block, and remaining attempt and retry-target allowance.
   Reserve the retry slot in original target order. `ReadyReassert` consumes
   its observation and is never read back before resubmission. Revalidate the
   declaration on the account loaded after admission. Ineligible mismatches
   become final `Mismatched`, reported `ObservedUnsatisfied` (pending) rather
   than as a terminal failure.

   Each submission tracks targets handed off through its input stream. A
   taken target with no verdict can require read-back. A target the provider
   never took can be retried after a retryable stream failure without
   read-back for that attempt. Retries and reassertions share the
   cohort's attempt count and the campaign's distinct-target retry slots.
   A cohort makes at most `mutation_max_retries + 1` mutation-door calls and
   at most that many read-back `get_stream` calls. This bounds Account calls,
   not provider-internal chunks, state probes, or multi-command sequences.
   Partial observations survive termination, but the termination is recorded
   before eligibility is judged and prevents further reassertion.
   The final report derives from the per-object map.

5. Preserve the first error and stop further mutation submissions.
   Submitted cohorts with unresolved work receive at most one read-back
   attempt while the account remains running and attached. Shutdown,
   detach, pause, or observation failure leaves submitted work explicitly
   unresolved without an observation retry loop. Never-submitted targets
   become known-unsent `PendingRetry` and are excluded from read-back.
   Return the report after cleanup, with the first error in
   `MutationReport::error`. Only preflight failures, such as an unattached
   account, return `Err`; once a campaign starts, partial accounting survives
   every exit. The error is shared through `Arc<Error>`, so the report remains
   cloneable.

An engine directive also stops further submissions. Remaining retry work
becomes `BlockedByEngine`, while `PendingReadback` remains protected:
uncertain writes are observed rather than replayed or guessed at. A scheduled
`ReadyReassert` is finalized as `Mismatched` before another round can start,
without being observed twice, whether the campaign aborts or an engine block
stops it: the block prevents the reassertion, it does not erase the
observation.
Forwarded directives are deduplicated across the campaign by directive
variant and target scope.

`ItemOutcome::Succeeded` buckets by its `MutationSuccess` payload:
`Applied` and `Moved { replacement }` count as applied. `Skipped` counts as
skipped, and `Downgraded { actual }` counts as downgraded. The report retains
acknowledged moves as `TargetOutcome::Moved` under the submitted source id,
including the optional replacement. Each downgraded object's effect is retained in its
`TargetOutcome::Downgraded`. Like an applied success, the weaker
successful effect is taken from the provider report. It does not assert that
the original request was satisfied. Downgrades are neither replayed nor
hydrated against the original request: trash membership cannot satisfy object
absence, and unsupported flags cannot satisfy the original flag operation.
Unknown future success variants remain protected in the read-back lane.

`Campaign` buckets `ItemOutcome::Failed` outcomes via
`crate::recovery::plan_recovery`:
- `Retry { SameRequest | AfterAuthRefresh }` -> the retry queue; a target
  left there when retries end is read back.
- `Retry { AfterStateRefresh }` and `Reconcile { CheckTarget }` enter
  read-back with reassertable origin. A valid unsatisfied target can be
  reasserted under the declaration and shared bounds above. Any reconcile
  action other than CheckTarget makes the origin protected, observed only.
  A protected stream termination protects every read-back id of its round,
  including items already answered into reassertable read-back, and it
  overrides same-round per-item blind retry candidates
  (`Retry { SameRequest | AfterAuthRefresh }`): they enter protected
  read-back instead of being resubmitted, and their own retry hints still
  gate the read. Observing first is what a user who must not see a
  duplicate expects; the server may already hold the write the stream
  could not account for.
- A per-item `Reconcile { DedupeByClientId }` increments
  `dedupe_by_client_id`. A stream termination with this guidance increments
  the counter once and broadcasts
  `WarningKind::Engine(EngineNotice::DedupeByClientId)`. The consumer owns
  dedupe because it owns the client IDs.
- `Engine(_)` -> `BlockedByEngine` AND the directive is
  forwarded through `ReopenRequest::Recovery` so the engine's
  recovery dispatch performs the restart / downgrade / schema
  clear. `BlockedByEngine` is distinct from `FailedTerminal`:
  the campaign was halted by the engine, not by per-item
  terminal classification. Forwarding is deduped per campaign by
  directive identity - the variant plus its target scope - not by the
  target alone: a 500-item batch whose items all name one directive
  costs one reopen request, while a mixed batch still delivers each
  distinct directive. Keying on the target alone would collapse every
  account-wide directive onto `None` (the first `RestartAccount`
  swallowing a later `OperatorOverrideRequired` or schema reset) and
  every same-folder directive onto that folder (a `RestartScope`
  swallowing a later `DisableScope`).
- terminal recovery -> `failed_terminal`.

A narrowed absolute write (request unreplayable, operation idempotent) arrives
with CheckTarget-only reconciliation and is reassertable.

`ItemOutcome::Uncertain` always queues for read-back. Retry advice with a
known disposition or CheckTarget-only reconcile advice permits bounded
reassertion after observation; dedupe guidance, engine, terminal, or unknown
recovery protects the target from reassertion. An uncertain item whose
recovery is explicitly `Engine(_)` also forwards its directive (deduped by
identity like any other) and stops further submissions, exactly as a
read-back engine failure does; the item itself stays in protected read-back
and its final bucket comes from observation or cleanup. An engine directive
is evidence the engine's state is stale, and observing without acting would
leave the user looking at that stale state. Unknown recovery on an uncertain
item forwards nothing. Failed engine and terminal items retain their
existing blocked and terminal lanes without read-back.

A stream AfterStateRefresh termination routes unanswered unguarded ids to
read-back. Guarded ids retain the safe retry through the versioned door with
their frozen versions. Per-item read-back delays honor reconcile advice,
state-refresh retry advice (including its fallback), and other retry advice
when it carries a hint, including operation-local hints that do not enter
the shared throttle bucket. Read-back engine failures block reassertion.

Every campaign directive, read-back, per-item and stream-termination alike,
is classified the moment it is observed (`BlockedByEngine` accounting is
immediate) but delivered on the reopen channel only once its action has
dropped the provider stream, the activity guard and the admission permit
(a shutdown or closed channel the campaign itself observes during the
hand-off records `ShuttingDown`; a spilled directive still pending in the
forwarder at shutdown is dropped without touching the report, whether the
campaign is still running or has returned). The channel is
bounded and the listener serial; a listener parked in `wait_until_running`
under a pause or `checkpoint_now` stops draining, and a send awaited under
activity would keep that pause from ever completing. An item directive
therefore reaches the listener when its action ends, not mid-stream. How the
hand-off avoids waiting on a full channel is below (`DirectiveForwarder`).

Reassertion is desired-state enforcement: it may overwrite a concurrent
writer's later change and supplies no lost-update guarantee. Destroy
reachability depends on the original recovery evidence:

| Destroy outcome | Read-back origin |
|---|---|
| Graph missing permanentDelete subresponse, unreadable EWS delete verdict or JMAP unanswered destroy id, Protocol PartialResponse | Reassertable: CheckTarget only |
| In-flight transport drop, throttle, quota, unavailable, or internal failure with CheckTarget-only advice | Reassertable |
| Bare omission without a termination | Reassertable |
| Engine, terminal or unknown recovery | Protected |

A destroy creates nothing a client id could find twice, so the error model
derives no `DedupeByClientId` for the destroy family
(`AccountOperation::reconcile_dedupes_by_client_id`). Graph and JMAP's usual
ambiguous destroy answer is therefore read back and, where the object is
still present, deleted again; an absent object is `Skipped`. A message
`NotFound` with explicit `Unsent` evidence, such as a public-folder route
missing after discovery, leaves destroy read-back unresolved, as does a
not-found whose reply may mean denied access (EWS `ErrorItemNotFound`). That is
what an enterprise user who deleted a message expects: it leaves the view, and
an unanswered delete is never reported landed on an answer that cannot tell
a missing message from a hidden one.

`SyncEngine::bulk_move` and `SyncEngine::bulk_move_from` use the move
arm, which submits through
`Account::bulk_move_from(targets, destination, source)` and
`bulk_move` is exactly `source: None`. `source` exists for request
count, not semantics: the folder-model providers vacate the source as
part of the move itself, so the trait's default impl forwards to
`bulk_move` and drops it, while Gmail folds it into the same
`batchModify` and thereby removes the O(n) `remove_from_container`
workaround. The read-back guard is unchanged either way - it
reconciles membership of `destination`, the property that says the
move landed, and does not separately re-verify absence from `source`.
Uncertain EWS bulk moves remain `Unconfirmed` without source-id read-back.
The original EWS id cannot correlate the resulting destination item. Moves
never reassert: source membership cannot authorize another COPY after partial
completion.

`bifrost_sync::mutation::IdempotencyKey` is
`{ run_id, sequence, protocol_salt }` and stays inside the engine. `run_id`
is consumer-minted and consumer-persisted across process restarts
so retries from a previous process correlate. `IdempotencyVendor` does not
persist it; the consumer supplies the durable value.

The campaign's explicit `ProtocolKind` selects the consumer's salt namespace;
it does not override error identity or cursor provenance. `Account::protocol()`
names the primary account protocol and is not a replacement for that policy on
a composed account. `ProtocolSalt` is that `ProtocolKind`, stamped by
`IdempotencyVendor`, plus a payload from the consumer's `SaltPayloadFactory`;
the factory returns only the payload and cannot substitute another protocol.
The default factory returns an empty payload. With no per-protocol salt enum
there is no conversion from the non-exhaustive `ProtocolKind`, so a new cursor
protocol cannot fall through to another protocol's salt. `ProtocolSalt` lives
beside the key under `mutation::idempotency`; both are re-exported by
`mutation`. No Account bulk method receives a key. Consumers retain access to
allocated cohort identities through `MutationReport::cohort_keys`, including
custom salt payloads, in allocation order. Retries and reassertions reuse a
cohort identity; rerouting unsent targets may allocate a new one. These keys
provide bookkeeping correlation, never wire deduplication or replay authority.
Uncertain writes still require read-back
and the declared reassertion policy: an enterprise user expects reconciliation
before another potentially duplicate write.

Before every wire action, including read-back, the scheduler waits through
`SyncControl::wait_until_running` and registers an activity guard.
A pause that wins registration parks normal campaign work without
changing its attempt count or frozen key. In-flight mutation accounting
finishes under its activity guard. During cleanup - after a campaign error OR
an engine block - a pause or checkpoint boundary leaves remaining submitted
work unresolved (`Unconfirmed`) instead of parking cleanup, with never-sent
work bucketed exactly as cleanup would (`BlockedByEngine` after a block). An
engine block's forwarded `OperatorOverrideRequired` pauses this very account,
and parking would wait for a consumer resume before returning anything; an
Outlook user expects the operation to finish and name what it could not
confirm. A read-back already admitted completes, since the pause waits for its
activity. Pinned by
`tests/readback_guard.rs::a_campaign_paused_by_its_own_directive_returns_without_a_resume`.
The directive hand-off never waits on the reopen channel either
(`DirectiveForwarder` in `engine/bulk.rs`): a directive is enqueued with
`try_send` while the channel has room, keeping the acceptance point a direct
send had, and from the first `Full` on, that directive and every later one of
the campaign go in order to one spawned forwarder that waits on the channel in
the campaign's place, so a listener parked under a pause with a saturated
channel cannot keep the partial report from returning. A cancelled send would
have silently lost the directive. The spill is bounded by the directives the
campaign computed, gives up at shutdown, and does not hold the directives'
order against other producers, which a blocked send did not hold either.
Pinned by `a_paused_saturated_listener_does_not_hold_a_campaign_hand_off`.
The deferred-attach worker can wait for capacity to send `EstablishIfAbsent`.
That wait selects shutdown and holds no admission, activity or lease.
Lifecycle transitions use the account slot's FIFO, which retains
deletion marks across pause, reader exit and connection replacement. The
supervisor takes a lifecycle entry once it can dispatch it, alternating
with the bounded worker route when both have work. Detach closes the inbox
with the supervisor. Material folder transitions can accumulate during a
stall so a delete and subsequent create still reach the supervisor in order.
Pinned by `lifecycle_ingress_retires_later_deletions_with_a_saturated_listener`.
Detach cancellation interrupts admission, readiness waits, mutation
streams, and read-back and records `Error::ShuttingDown` in
`MutationReport::error` unless an earlier error is already being preserved.

Consumers must still bound campaign input when retaining every target and
outcome is too costly. `retry_queue_cap` bounds the campaign-wide retry
target allowance, not initial input or unresolved outcome retention.

`mutation::fanout::partition_by_account` is a cross-account
fanout helper: given an input stream of `(AccountId, T)` and a
prebuilt `HashMap<AccountId, mpsc::Sender<T>>`, it spawns a task
that routes each item to the matching sender, dropping items
addressed to unattached accounts.

`MutationConfig` (`fanout_buffer = 256`, `retry_queue_cap =
4096`) lives on `EngineConfig::mutation`. `PushConfig` holds
push-only knobs (the per-account pending invalidation capacity lives
on `MultiplexerConfig::watch_capacity`): today
`orphan_teardown_retry_interval`, default 15 minutes, `None` to
disable. Each attached account runs an `OrphanTeardownRetrier`
worker that, on that interval, retries `push_unsubscribe` for
every pure orphan in the subscription registry
(`teardown_unconfirmed` and not `desired`) and drops the record on
success. It does not take the slot's reopen lock: it never takes
records out of the registry, so racing a reopen or
`unsubscribe_push` costs at most one redundant, idempotent retry,
whereas holding the lock let a stalled provider call block every
reattach and consumer push call on the account. A paused account
skips its passes until resumed. A `desired` record is never
touched, even when its teardown is unconfirmed: that is an
aborted reopen's live handle. Without the timer, an orphan on an
account that never reopens waited for the consumer's next
`unsubscribe_push` or the provider's expiry.

## Read-back guard

The campaign's internal read-back report preserves requested ids and partial
progress through a stream termination. A termination carrying engine recovery
is stamped as it arrives and forwarded with item directives after admission
is released. A user whose mailbox became stale during verification gets
scope recovery even if the provider never reported an individual verdict.
The public flag, move, and destroy
read-back guards return a stream termination as an error. A successful guard
returns one `MutationTargetReport` per distinct requested id in first-occurrence
order. Satisfied, unsatisfied and unresolved observations yield `Skipped`,
`ObservedUnsatisfied` and `Unconfirmed` rows respectively, with the existing
counts summarized from the rows. The engine checks envelope and hydrated
identity, then requires FlagsOnly for flags and Metadata for moves. The account's pure
`flag_target` judges flag state in its own write vocabulary. Move observations
check destination membership with `MembershipScope::same_container`, including
the explicit Folder/Mailbox bridge and excluding Owner tags. Destroy treats
presence as unsatisfied and
explicit `NotFound(Message)` as satisfied: bulk destroy targets mail messages.
A missing mailbox, account, or any other resource kind does not prove the
message absent and remains unresolved. So does a message not-found the
producer qualified (`AccountError::permits_absence_inference` is false: the
reply may mask denied access, as Exchange's `ErrorItemNotFound` does, or no
server answered), and one with an `Unsent` attempt anywhere in its chain. Missing, failed, incomplete, wrong-projection,
and indeterminate observations remain unresolved. Equal duplicates agree;
disagreeing duplicates remain unresolved even if later observations agree.
Per-item engine failures are retained alongside the observations.

## Caller versions on PIM mutations

Contact and event update patches forward optional `expected_version` intact to
the account. `MutationConcurrency::ExpectedVersion` identifies the individual
update and conditional delete doors that enforce it.
`contact_delete_if_version` and `event_delete_if_version` forward the optional
caller version unchanged, as does `event_rsvp_if_version`. `SyncEngine`
forwards every calendar `Account` primitive (`calendars_list`,
`events_in_range`, `event_get`, `event_create`, `event_update`, `event_rsvp`,
`event_search`, `event_delete` and the two version doors), as it does for contacts, so the
engine is the consumer's single door for calendar too. Each resolves the
current account handle and forwards directly; the two paged reads announce
page-lane loss like `contacts_list`. The account defaults of the version doors
refuse a supplied version before I/O and delegate an absent version to the
ordinary door.
Bulk mail mutations carry caller versions only through the campaigns below.

## Caller-version mutation campaigns

`bulk_set_flags_if_version`, `bulk_move_if_version`,
`bulk_move_from_if_version` and `bulk_destroy_if_version` accept
`Vec<MailMutationTarget>` with the same operation arguments, vendor and
protocol as the ordinary campaigns. Caller versions stay frozen across
cohorts, reopen/routing changes and retries. Conflicting versions for duplicate
target IDs are refused before submission. A cohort without any versions uses
the existing bulk path; a guarded cohort forwards each target's version to the
Account versioned door.

An explicit per-target `ConcurrencyConflict` for a caller-guarded target is
counted as failed, retained in `MutationReport::error`, and never replayed or
converted to read-back success. Observing the requested state does not prove
that the rejected caller precondition held. Other targets remain independent;
a recorded caller conflict does not abort their admission. Ordinary campaigns
retain their existing conflict/read-back policy.

Read-back also cannot prove an uncertain guarded write passed its precondition.
Guarded targets that exhaust safe retries or require read-back remain pending
instead of being promoted to observed success; unversioned targets retain the
ordinary read-back path.

Caller-guarded targets are never reasserted. An explicit conflict in this
contract means refusal of the caller's expected version; provider-observed
conflicts on unversioned targets may refresh through read-back and reassert.

## Partial-write observations in campaigns

ObserveOnly reconcile guidance protects read-back from reassertion, even when
the requested state is unsatisfied. Campaigns retain every item error carrying
a partial-commit record in `MutationReport::partial_commit_observations`,
with its target id; stream terminations carry no target. These are append-only
observations, not unique effects. Requested-state satisfaction never discharges
residual side effects, and a later plain failure never removes earlier records.
Per-leg throttle observation records primary, sibling and cleanup holds under
each source's scope and budgets even when the operation recovery is terminal.
A Failed item's holds are recorded once, by item classification
(`classify_item_outcome`); deadlines take the maximum if any other path
observes the same hold. Direct PIM writes forward the error: `recovery()`
describes the operation, `leg_recovery()` the failing leg, and
`partial_commit()` the historical effects (see
[error-model.md](../error-model.md)).

Directive scope and campaign deduplication use `EngineDirective::target_scope`
and `identity` from bifrost-types. Distinct directive kinds on the same scope
remain distinct actions. Strategy details and operator reasons do not split
one kind into multiple campaign actions.

### Cohort phases and answer validation

Mutation cohorts use `CohortPhase` for unsubmitted, submitted, readback and
completed work. Completion retains whether submission happened, because final
outcome construction distinguishes known-unsent targets from uncertain writes.
Retry and reconciliation deadlines remain independent scheduling data.
Recovery wait allowance exhaustion returns `Error::WaitBudgetExhausted` through
the result instead of a pacing side flag. The pacing `observed` flag remains
independent evidence about recording the returned failure, separate from cleanup
holds and the cumulative wait allowance.

Every mutation submission round validates answers against its submitted target
set and accepts each target once across all batches, before processing conflicts,
effects, throttle evidence or counters. An unknown, out-of-round or duplicate ID
stops the round and retains an `Internal(AccountContract)` campaign error; a
normal completion or stream end with unanswered targets does the same. Provider
termination and the shutdown drain may leave targets unanswered. The campaign
records handoffs as the provider polls the input, so only taken targets lacking
a verdict retain uncertainty. During shutdown an unanswered handoff is
`Unconfirmed`. A `StoppedBeforeDispatch` verdict counts as one answer and
bypasses refusal, retry and recovery. Retries create a fresh answered set, since a
new submission legitimately answers the same target again. Enterprise users must
never see unrelated messages counted or repeated answers overwrite a prior result.

The answer key has type `ObjectId`: streaming `ItemOutcome<T>` defaults its
key parameter to `ObjectId`, and the campaign and read-back consume it directly
without string coercion. It is the submitted identity, byte for byte: every provider
echoes the id it was handed rather than re-minting it (IMAP carries the
submitted spelling in `DecodedObjectId::id`, Graph, Google and JMAP key outcomes
on the input id). Duplicate caller targets are dropped at campaign intake, first
occurrence wins, so a message selected twice is changed once and answered once;
a provider that still answers one target twice is the contract violation above.

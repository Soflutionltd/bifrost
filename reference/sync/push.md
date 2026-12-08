# How push invalidation reaches a poll

Push sessions, injected invalidations, the reconciler, push subscriptions, and
undelivered establishment.

## Push

`InvalidationSinkInner` maps attached accounts to `SinkTarget`s. Each target
holds a bounded `PushIngress`, delivery gate, recovery sender, throttle bucket
and account boundary. The ingress stores invalidation intent only: distinct
cursor scopes and memberships in `InvalidationIntent::Specific(PushHints)`,
or `InvalidationIntent::Full`. Past `MultiplexerConfig::watch_capacity`
(default 256), it replaces specific hints with full intent. `dropped()` and
`bifrost_sync_push_dropped_total` (with the `metrics` feature) count these coarsenings, including coarsenings of merged reconciler work. No reconcile is
lost. Its synchronous mutex and latched `Notify` work off-runtime too.
Unregister closes the ingress and wakes its reader.

`InvalidationSink::push` returns `SinkPush`: `Accepted`, `Refused(event)` or
`NotAttached` (`push_attributed` adds `Superseded`, below). It acts on controls synchronously: reconnect requests a full
reconcile, disconnect and warnings broadcast account-scoped warnings, retry
and reconcile failures record shared throttles and warn
(`EngineNotice::PushRetrying`), terminal failures broadcast an account-scoped
`EngineNotice::PushDegraded { lane: None }` warning carrying the error. A push
failure parks no poll, so it is never a `SyncEvent::Terminated`: an
enterprise user whose push watch is refused still receives mail by polling,
and an account-scoped termination would read as "account dead". The
warning's error and scope keep the failing unit's attribution. Engine directives
are submitted to the bounded recovery queue only while the boundary reads
`Run`; a full queue or a paused/checkpointing boundary returns the original
event for resubmission. A refusal may persist through a consumer pause.
Controls intentionally overtake pending invalidations: invalidations are
idempotent wake-ups and no control verdict discharges them.

`InvalidationSink::push_attributed(account, revision, event)` is the
attributed door, for a receiver that bound its watch to the
`TopologyRevision` current when the watch was set up (from
`SyncEngine::topology` or `AccountControl::Replaced`). A revision's cutover is
the installed incarnation's `AccountGeneration`: both start at the initial
generation at attach and advance together in the one cutover critical section
of a committed replacement. The sink registers the attachment id and the
slot's installed incarnation when attach publishes the slot (not before, so a
failed attach leaves no entry), and judges a push with one load of the
incarnation, never taking the view lock (a provider callback inside
`set_viewed_scopes` may push). A current revision routes as `push`, except
that an engine directive carries the revision's generation and a scoped
directive also carries the scope identity sampled at ingress. A reattach or
scope restart that wins before dispatch leaves the new cursor alone. A
revision of an earlier cutover of this attachment returns `SinkPush::Superseded`
for `Terminated`, `Disconnected` and `Warning` (no directive, no throttle, no
banner about a retired watch), while
`Invalidated` and `Reconnected` still wake a full reconcile: an enterprise
user must not miss mail because the subscription that saw it predates a
reconnect, and the retired watch's narrow hint may name a reused scope.
Another attachment's revision, or one ahead of the installed incarnation,
returns `Superseded` with no effect at all. Effects admitted at the load may
land just after a concurrent cutover (a throttle or warning, as for the
engine's own lanes); only the queued directive is fenced afterwards. A
matching narrow hint can still resolve in a newer topology after it sits in
the ingress: the attribution fences recovery, not hint resolution.

Ingress and retained work share `InvalidationIntent::bound`: crossing the
distinct hint capacity replaces narrow intent with a full sweep and counts
exactly one coarsening. Retained work uses specific resolved cursor scopes;
full intent cannot retain a competing narrow set. The reconciler routes
specific hints through `scopes_for_hint`; full intent remains unresolved until the sweep so it sees current topology.

The reconciler owns a persistent work set. It resolves memberships at merge
time and full reconciliation at sweep time, retaining undispatched scopes.
Merges exceeding the hint capacity coarsen to full; resolving a full sweep
against a larger registry does not itself coarsen. A paused drive restores its
scope and parks under both `Pause` and `CheckpointNow`. Scope-local throttle
holds defer only their scopes. Account-wide directives retain the remainder
under a hold until the generation changes or 30 seconds elapse; the stored
generation, rather than a bare watch wake, decides whether it changed. It is
the generation of the incarnation the failing drive ran on, not the watch read
after the hand-off, so a reattach landing during the hand-off releases the hold
at once (pinned by
`a_reattach_during_the_failing_drive_releases_the_hold_at_once`). Ready
work sweeps before the task waits, so resuming needs no additional hint.
Parked, deleted and refused scopes discharge their work rather than spin.
Account errors from drives enter the same recovery path as stream terminations.

`PushSupervisor` owns the session set for each account generation. It runs lanes
selected by `bifrost_types::effective_push_lanes`, the same decision used to
seed push health and carry subscriptions across reattach. A disabled capability
or an empty declared lane list means no sessions and no recreated subscriptions;
old subscriptions still receive teardown and scopes remain polled.
It runs selected lanes concurrently, applies their declared backoff and account
holds, routes every unit/session failure, and resets failure counts only on
`Healthy`. Counts
cross replacement generations. Connection coverage losses owe a full reconcile
at the next establishment; Registration cutover debt is reconciled at lane
start. Every terminal unit or session failure broadcasts
`EngineNotice::PushDegraded { lane: Some(..) }` with the error; it promises only
that push failed while polling stays in place, not that the unit is never
retried. A terminal SESSION failure parks the lane, Connection and
Registration alike (health reads `Parked` before the warning is sent):
Terminal is the classification that means no automatic retry, and a
Registration lane that re-ran on backoff re-sent a refused credential or
permission request at its own cadence for the life of the generation. A
terminal UNIT failure (a Graph renewal pass failing one registration, which
reports `UnitFailed` and ends `Incomplete`) does not park: the owner keeps
that registration out of renewal, and the lane backs off and reruns so
healthy siblings keep renewing. A parked lane broadcasts once and stays parked
until an engine topology bump or a generation change wakes it,
except a `ProxyCredentialsRejected` park, which only the generation ends: a
topology change cannot repair a proxy refusing the user's credentials (they
live in the `Net`, fixed at construction), and each topology wake re-sent the
rejected password. The park itself is one per generation; the latch that stops
a replacement generation, a Registration lane rerun or the orphan teardown
retrier from re-sending a CONNECT-refused password lives in the `Net` they
share (reference/net.md, "Proxy routing and upgrades"), so a reused injected
`Net` fails those locally, while one built afresh tries once more. The wake
is the engine's topology watch, so a registration a caller installs on the
provider outside the engine (calling `Account::push_subscribe` on an account
object it kept from its factory, rather than through `SyncEngine`) does not
wake a parked Registration lane; the next generation does. A parked lane keeps
forwarding its queued recovery directives;
other failures back off and rerun. Blind reconfiguration is paced from the fourth attempt.
A session failing `Engine(RestartAccount)` waits, once its stamped request is
submitted, up to 30 seconds for the generation it asked for before its own
backoff. A lane going `Down` while no lane of its generation is `Down` or
`Parked` broadcasts the "push transport disconnected" warning
(`EngineNotice::PushDisconnected`; a parking lane broadcasts only its
`PushDegraded`, while a lane backing off after a terminal unit failure may
send both, since each states a distinct fact). A registration lane ending
`Incomplete` updates health and backs off without broadcasting
`PushDisconnected`, since other registrations may still be delivering.
Recovery broadcasts nothing (the owed reconcile is the signal).

Lane directives are `Recovery { scope, error, stamp: Stamp::Incarnation(generation) }` and
validated under the reopen lock before effects, like every stamped recovery
request (see the reattach section). A lane reads its generation from the
watch before loading the incarnation, so its stamp is never newer than the
account it runs on. Pending directives flush only
while the account boundary reads Run, without blocking session polling or
stop.

Pause starts no new Connection session and leaves everything else running.
A Connection lane's last admission check, after backoff and throttle waits,
requires the boundary to read `Run`; a lane parked there exits on its
generation's stop token, so retirement never waits for a resume. A session
admitted under `Run` keeps running through a pause, including any setup it
had not finished, and its invalidations wait in the reconciler, which parks
with its work set; Registration lanes keep renewing. So a pause itself owes
no reconcile: an enterprise user who pauses an account expects no new
connections in the background, and expects resume to pick up without a
resync. A session lost during the pause still owes the full reconcile its
replacement pays at establishment, after resume.

Every consumer-driven engine subscribe or unsubscribe call outside reattach
bumps topology when it ends, whatever the provider answered, including on
cancellation, and so do the detach and detach-race delete tasks. The orphan
teardown timer is the exception: it bumps only after a delete the provider
confirmed and the registry settled. A refused or timed-out timer delete
changes nothing a parked lane could benefit from, and bumping on it reopened a
lane parked on a terminal refusal (a revoked permission, say) once per timer
interval while an orphan stood, re-sending the refused request and
re-broadcasting `PushDegraded`. An enterprise user who has been told push
failed expects that to stay reported until something changes, not to be
re-notified on a timer. Maintenance sessions receive a gate that rechecks
account holds before each request.

`push_health(account)` returns a retained watch of each lane's Starting, Up,
Down (failure count and latest error), Parked or Draining state. Only Down and
Parked make `any_down()` true. Registration establishment does not clear Down;
only demonstrated healthy maintenance does. Health updates are per lane entry,
and receivers are notified only when an entry's state changes (a `Healthy`
per IDLE round or WebSocket frame does not wake them). Every lane of a retiring
generation reads `Draining`, whether it stopped mid-session or mid-backoff.

Generation retirement stops sessions and keeps polling bounded cleanup for
half the detach timeout, forwarding only invalidations. The next set starts
only after the old set drains. Reattach waits before closing the old account.
The retirement watch stores generation + 1, with zero meaning nothing retired;
this distinguishes generation zero's completed drain from initial state.
Detach drains workers before closing the account. Providers retain ownership
of effects that must survive a dropped stream.

Each slot owns a fresh `SubscriptionRegistry` (a mutex-protected vector plus
that attachment's shutdown token). It stashes each returned handle together
with only the scopes in `PushSubscription::outcomes()`' succeeded lane. Failed
scopes remain polling-only and are never recorded as covered. The validated
three-lane outcome accounts for every requested scope, and an all-rejected
request returns no handle. That accepted-scope snapshot lets account
reopen recreate subscriptions against the replacement topology.
Late cleanup can only reach the old attachment's registry. Writes still check
the registry's own shutdown token under its lock: accepting a newly created
server handle after teardown would abandon the cleanup obligation. A refused
transfer tells its caller to tear the handle down or report provider expiry.
`push/teardown.rs` provides `SubscriptionTeardown` through the registry.
Every engine-owned deletion uses its `delete` operation, which records all
shared throttle holds once and returns the provider refusal with its longest
local deadline. Reattach folds that deadline into `RepairPacing` without
observing the error again. Consumer unsubscribe and dropped-reattach cleanup
also record holds, so a failed background delete cannot silently let sibling
requests ignore a provider's rate limit.

Settlement distinguishes still-wanted registered coverage from owned handles
whose coverage is no longer wanted. The former retains desire on refusal and
marks successful deletion immediately; the latter becomes an orphan on refusal.
A timer's orphan snapshot can remove only orphan rows, preserving desired
coverage if registration changed while the delete was pending. Orphan retention
and detached-provider-expiry diagnostics share the same registry service.
Snapshot/replace ordering remains the caller's reopen lock, and cancellation
ownership remains with the existing reattach guard or registered timer row.
The delete itself imposes no timeout; each caller bounds its own wait. The
timer allows a generous five-minute attempt, because a retry holds no lock and
a provider's multi-id teardown should be given time to finish. Replacement
cleanup is bounded by the close budget (`detach_timeout`) instead: a reattach
unwind runs under the reopen lock, and an unanswered `push_unsubscribe` there
would otherwise hold the reattach short of its close, hold detach off the lock,
and stall `restart_account`'s retries. The unwind shares one deadline across
its whole delete phase rather than one per delete, since a replacement can hold
two handles (the RECREATE and the RETRY asks); a dropped reattach's cleanup,
which runs outside the lock, bounds each delete instead. Neither bound abandons
anything: a handle whose delete timed out or panicked, and on the unwind every
handle the deadline left untried, is retained as an orphan for the timer (or,
once detach has sealed the registry, counted as stranded for the departure to
report unconfirmed). The old-handle delete pass before the cutover shares one
close-budget deadline the same way. It preserves desire until cutover and
carries pending DELETE holds with the orphaned handles; see the reopen
teardown contract above.

The consumer can later call
`SyncEngine::unsubscribe_push(account)` to walk the handles back
through `Account::push_unsubscribe`. A failed teardown is returned to
the caller and its registry record is retained, while successful records
are retired; a later call retries only the failed handles. This composes
with Graph's retained server ids after a failed DELETE. The first provider
refusal is `Error::Account`; a delete that timed out, panicked or was not
reached is `Error::PushTeardownUnconfirmed`, and is retained the same way.
The call is cancellation-safe: the records leave the registry before their
deletes (so neither the orphan retrier nor detach races an in-flight one) and
are owned meanwhile by a spawned task that also holds the reopen guard, so a
caller dropping the future loses nothing and releases no lock early. One
`detach_timeout` bounds the batch, which is what bounds how long a wedged
provider delete holds off a reattach, a subscribe or a detach waiting on the
lock. Pinned by `a_dropped_unsubscribe_still_deletes_every_taken_subscription`.
It cannot certify a teardown while the registry's push debt holds anything
beyond its own rows (an engine ask not yet answered, a late handle still being
deleted, a lost ask, a stranded handle): it then answers
`Error::PushTeardownUnconfirmed`, with no refusal of its own, even when it had
no rows to delete. The debt is read once, under the lock with the take, and
not waited for, since the cleanup that settles it may itself need the lock. A
provider refusal still takes precedence.
`SyncEngine::subscribe_push` is the engine-side entry that returns the
per-scope result and records its handle only when at least one scope succeeded.
Every scope an `Ok` request named joins the slot's push intent (ordered by
first request, held in the registry under the same lock as the rows), accepted
or not, even when nothing was accepted and no handle exists; an `Err` records
nothing. Only the registry's `take` clears intent: `unsubscribe_push`, detach
and removal. An enterprise user who asked for push on a folder expects it back
after a reconnect that briefly lost the folder or once the provider stops
refusing it, and gone only when they unsubscribe.
Before calling the provider, it refuses an account with no effective push lanes
as `Unsupported(PushSubscribe)`, stamped with the account's protocol. Effective
lanes are empty when `PushCapability::None` disables push or `push_lanes()`
declares no lanes. Polling remains active: a user must not receive a live
subscription handle that replacement would silently discard for lack of push
coverage.
Reopen reads intent and never writes it. Its asks name only intent scopes
with a current or staged live cursor in the replacement discovery. A
cursorless scope retains its intent and any prior coverage priority. Users
expect a folder that already syncs to get a bounded push slot while another
folder is still establishing. The reopen first asks for the scopes
`desired` rows hold as accepted, in row order, so a bounded provider budget
keeps admitting the coverage the user had; an `Err` there aborts and retries
the reopen, including one attributed to a single scope, since attribution is
neither an eligibility verdict nor a rollback guarantee. The exception is
`restart_account`'s final budgeted attempt (`RecreateFault::Degrade`): there an
`Err` other than `AccountClosed` (which says the replacement itself is
unusable) does not by itself fail the attempt, since the alternative is pausing
an account whose replacement opened, discovered and established, and an
enterprise user whose live updates fail still expects mail to keep arriving.
That attempt records the throttle evidence, skips the best-effort ask below, and
commits with the whole intent polled; once the cutover has committed it
publishes an account-scope `Warning` of kind
`Engine(EngineNotice::PushDegraded { lane: None })` carrying the fault (a
detach that refused the install suppresses it). The recreate scopes become the
registry's owed coverage, which the next reopen's first ask names after the
`desired` rows, so they keep their place ahead of never-covered scopes. The
registry settles owed coverage at each committed cutover: an owed scope that
reopen did not ask (not discovered, or no push) carries in order, an asked one
is settled by any `Ok` answer and returns to ordinary intent, and a scope an
installed `desired` row accepted, or a later `subscribe_push` accepted, is
never owed; `take` clears it with intent. Any other abort on that attempt can
still pause. The public `SyncEngine::reattach` is one attempt and aborts on a
hintless push fault. Pinned by
`a_persistent_recreate_fault_degrades_the_final_restart_attempt`.

A RECREATE refusal that names a pending server wait (the deadline the ask task
anchored when it observed the refusal, operation-local and synthesized throttle
holds included) degrades on EVERY attempt, the public reattach included, unless
it is `AccountClosed`. It is the evidence a `Held` admission refusal (below)
carries, learned one call later. Aborting would hand the wait to repair
pacing, whose allowance a long push hold exhausts, pausing with
`RetryBudgetExhausted` an account whose mail could sync. So a push-only hold
never counts against the account repair allowance. No push refusal is re-recorded into repair
pacing: an aborting RECREATE fault paces the next attempt by the deadline the
ask task anchored, never by its hint resolved again, and the ask task already
wrote its holds into the throttle bucket, where
account-wide and shared-budget keys still pace the work that spends them.
Old-side DELETE refusals likewise record shared holds at the call and keep
pending retry deadlines with the affected handles, outside repair pacing.
Pinned by `a_recreate_refused_with_a_long_hold_commits_degraded_and_is_re_asked_after_it`
and `a_held_old_delete_is_carried_without_spending_repair_allowance`.

The reopen then asks, best effort, for the rest of the intent: an `Err` there
is logged, never fails the reopen, and the scopes stay polled and are asked
again after a transient fault or hold. Definitive refusals wait for a new
cursor incarnation or reopen.

Push re-admission (`engine/reattach/readmit.rs`). A reopen that commits with
coverage owed, or with its RETRY ask stalled (withheld, busy, unanswered),
refused with a hold, or skipped behind a degraded RECREATE, arms one task bound to the generation it installed, as
the registry accepts the install. A busy RETRY is included because the ask
holding the slot may be an earlier generation's re-admission, whose task this
cutover retires. It asks again no earlier than the hold (a 30 s backoff when
none was named), through the same admission as every engine ask. An ask it
stopped waiting for is waited out, off the lock, before the next round, so a
late refusal's operation-local hold is honoured too. A timed-out reopen
ask sends its own operation-local deadline to the batch that inherits it
at cutover. The batch waits off the reopen lock for the answer timing and
uses the later of that deadline and its initial backoff. The guard still
owns the answer and deletes any late handle. Shared holds are read through
normal admission; the timing signal belongs to this request and expires
with its generation or attachment. Every engine ask checks
the registry seal at the last moment before the provider call, since detach
seals without the reopen lock its caller holds. Each round runs under the reopen lock with a sync activity
held, rechecks detach and the installed generation there, and re-reads its
scopes under the lock: the owed coverage, or the held RETRY scopes still in
intent and uncovered, limited to scopes with a cursor that is not parked. Owed
coverage goes first and alone. An answer registers its handle and settles the
owed scopes asked, accepted or refused, as a reopen's answered RECREATE does;
it writes no intent. `Held` waits the remainder; a busy slot, an unanswered ask
or a retryable fault backs off (30 s doubling to 30 min, never earlier than a
hold the answer named). A
definitive refusal without a pending hold leaves the affected scopes polling
for the current cursor incarnation. An enterprise user whose live updates
paused behind a server's "not now" expects them back once the wait is over.
An unsupported folder stays polled without repeated requests for the same
view. Re-establishment after removal or a new account generation clears the
effect of the old refusal. An explicit subscribe can still ask the provider. An uncertain per-scope
outcome also suppresses automatic replay because the provider may already
have added coverage.

The re-admission worker is also armed on the first successful consumer ask,
including a handle-less answer. It watches the cursor registry's signal for
an absent-to-live install from any establishment path. It re-reads intent and
coverage under the reopen lock, including scopes that first gain a cursor or
return during a steady attachment. It preserves owed coverage priority and
backs off on a hintless transient refusal. Graph's handle-less `Ok` can
carry standing per-scope refusals. Scopes that previously had no push must
not cost the account its reopen.
Neither ask starts once detach has sealed the slot, and neither holds the
reopen lock past the close budget; see "Engine push asks" below.

Engine push asks. Every `push_subscribe` the engine makes (a reopen's
RECREATE and RETRY asks, and `SyncEngine::subscribe_push`) runs on its own
task (`engine/reattach/ask.rs`) and is never cancelled, because a dropped call
may have created a subscription it never returned. The caller only WAITS for
it, for at most the close budget (`detach_timeout`), because it holds the
reopen lock that every reopen, unsubscribe and detach queues on. Ownership has
one holder at every instant: the task until it sends its answer, the receiver
until the caller takes it, the caller once taken (a reattach guard's `live`,
or the registry through `record`). An answer that arrives after its caller
stopped waiting (the bound, a detach, or the caller's future dropped) is
deleted, never adopted: the caller was told the ask did not answer, and its
scopes stay intent, asked again by the next reopen. A late refusal still
records its throttle evidence. One ask per account id may be unresolved at a
time, across every attachment of that id, from its spawn until its disposition
settles (taken in time, answered without a handle, or its late handle deleted
or retained as an orphan), so a provider that never answers costs one task, and
for a reopen one retained replacement, per account rather than per retry or per
detach-and-attach cycle; an ask that finds the slot held is not sent. The slot
is `PushAskAdmission`, one per id for the engine's lifetime
(`SyncEngine::push_admissions`), shared by each attachment's registry; debt and
teardown accounting stay with the registry of the attachment that asked.
Pinned by `an_unanswered_ask_holds_off_the_next_attachment_of_the_same_id`.

Every engine ask, `subscribe_push` and a reopen's RECREATE and RETRY alike,
is also refused, before the provider is asked, while a hold is pending on the
registration it would send: the account-wide throttle hold, a bucket hold on any key the
account declares for the registration (`ThrottleWork::PushRegistration`,
whoever recorded it, a sibling account included), or the latest account-wide
hold a push subscribe refusal on this account id named (in time or late, on
this attachment or an earlier one). Folder and owner holds and
operation-local hints are not consulted: they name one resource or one call.
Registration keys are not the scope keys: those describe polling, which can
hold budgets a registration never spends (a Graph webhook create is
unmetered). Only the account-wide refusal deadline is kept on the admission,
because a retired attachment cannot write account holds into the bucket; a
refusal's budget holds land in the bucket even after retirement and are read
back through the declaration, so a refusal on one budget never holds an ask
that spends another. Both holds are read under the admission's lock once the
slot is known free, and the ask writes both before releasing the slot, so a
hold the previous ask recorded is always seen. An enterprise user asking for
live updates while the server has said "not yet" expects to be told when to
try again with mail still syncing, not to be blocked for the server's wait
while holding the reopen lock. A reopen's asks read the declaration of the
replacement, which is the issuer, at the ask itself: repair pacing waits only
the repaired scope's keys and the account-wide hold before the replacement
opens, so a budget held after that (by a sibling account, this account's
polling, or a late refusal) would otherwise be spent. The check is at
admission; a hold recorded between it and the provider call is not seen.
Pinned by `a_retry_inside_a_refusals_hold_is_told_to_wait`,
`a_refusal_after_detach_holds_off_the_next_attachment`,
`a_budget_refusal_after_detach_holds_off_the_next_attachment`,
`a_refusal_on_one_budget_does_not_hold_an_ask_spending_another`,
`a_sibling_budget_hold_refuses_only_a_registration_that_declares_it` and
`a_reopen_does_not_send_its_recreate_ask_into_a_registration_budget_hold`.

What a stalled ask does to its caller:

- A reopen's RECREATE ask that timed out or panicked aborts the attempt
  (`Error::PushSubscribeStalled`), except on `restart_account`'s final
  budgeted attempt, which degrades exactly as for a push fault (the
  recreate scopes owed, `PushDegraded` with no provider error attached). An
  enterprise user whose live updates are stuck still expects mail to keep
  arriving. Pinned by
  `an_unanswered_recreate_ask_bounds_the_reopen_and_is_settled_before_the_close`.
- A RECREATE ask that could not start because an earlier ask holds the slot
  (`Backpressure`) degrades the same way on EVERY attempt, the public
  `SyncEngine::reattach` included. It says nothing against the replacement,
  and only the earlier ask's settlement frees the slot, which no reopen
  hastens: aborting threw away a replacement that opened, discovered and
  established, and failed every manual reattach until that ask answered.
  Aborting only a restart's earlier attempts was rejected as well: they abort
  before the old account's push teardown runs, so a first teardown refusal
  would land on the final attempt and pause an account an earlier attempt
  could have committed with the refused handle carried as an orphan. Pinned
  by `a_stalled_recreate_ask_holds_the_slot_and_the_next_attempt_degrades`
  and `a_public_reattach_behind_a_held_ask_slot_commits_degraded`.
- A RECREATE ask withheld by a pending hold on its registration (`Held`)
  also degrades on EVERY attempt, for the same reason: the hold says nothing
  about the replacement. Waiting it out at the ask would hold the reopen lock
  for the server's wait; aborting so repair pacing waits it would stop mail
  recovery and spend the restart budget and repair allowance on a push-only
  budget. An enterprise user expects mail to keep arriving through a
  reconnect while live updates wait. Push re-admission asks for the owed
  scopes once the hold is over (above). Pinned by
  `a_reopen_does_not_send_its_recreate_ask_into_a_registration_budget_hold`.
- The RETRY ask is skipped and the reopen goes on, as for a fault, and so is
  a RETRY ask withheld by a hold on its own declared keys. RETRY is skipped
  outright whenever RECREATE degraded, even if it would spend a different
  budget: prior coverage leads, and distinct throttle keys say nothing about
  provider subscription capacity.
- `subscribe_push` answers `Error::PushSubscribeStalled` (`TimedOut`,
  `Backpressure` when another ask holds the slot and nothing was sent,
  `Held { wait }` when a pending hold refused it and nothing was sent, or
  `Panicked`), or `Error::AccountNotAttached` when the account was detaching
  by then; no intent is recorded either way. Pinned by
  `an_unanswered_subscribe_is_bounded_never_recorded_and_deleted_late`.

Where an abandoned ask's late handle is deleted depends on where its issuer
went. Before a swap the replacement is the issuer and the account owed the
close, so an abort hands the asks, the replacement's known handles and its
close to ONE retirement task, at the unwind and before the abort's other
awaits: it settles every ask, deletes each late handle on the still-open
replacement, and only then calls the close; there is no second owner of that
close to coordinate with. A known handle whose delete is refused meanwhile is
not published as an orphan while the replacement stays open (the timer would
retry it on the old account, whose permitted unknown-handle `Ok` would erase
the only record): it is retried on the replacement for as long as the asks
take, paced by the close budget, any hold a refusal recorded (the aborting
one included) and the account-wide hold, and once more before the close,
after every hold ran out. After a swap the replacement is the installed
account, so its asks carry no close authority: their late handles are deleted
on it and a refusal is retained as an orphan. An issuer a later reopen or a
detach closed first refuses the delete, and the handle falls to the orphan
retry contract above (or the stranded tally once sealed).
Discovered scopes the reopen left cursorless are asked too: a quarantine is
instance-local and discovery re-enables the scope. Intent follows the
`CursorScope` value, so a reused folder name inherits it. Only accepted scopes
are recorded in rows. Both entries
serialize on the slot's reopen lock:
reattach snapshots the registry, tears old handles down, and installs
the replacement set wholesale, so a registration or teardown landing
inside that window would either be silently erased - orphaning a
server-side subscription whose handle is connection-local state on
Graph and IMAP - or resurrect records the consumer just tore down.
The lock means both calls queue behind an active open/swap attempt rather
than racing it. A reopen queued behind `Pause` does not hold the lock
while it waits for `Run`, so `unsubscribe_push` remains available for
shutdown cleanup during an indefinitely paused account.

`open_replacement` also consults the slot's SHUTDOWN TOKEN on both sides of
`factory.open()`, and answers `ReplacementOpen::Detached` when it is cancelled -
closing the replacement it just opened before returning. `detach` deliberately
does not wait for consumer-driven activity, so nothing else excludes a public
`SyncEngine::reattach` whose `begin_activity()` landed just before detach flipped
the boundary to `Stop`: the open proceeds while detach removes the slot, awaits
the workers, and closes the old handle. With unchanged topology the reattach
establishes no cursor and recreates no subscription - the two paths that would
touch the dead writer channel and abort - so unguarded it would run to
completion, swap the replacement into the orphaned slot, and close the
already-closed previous handle, leaving the replacement connection with no
owner and never closed. Such a reattach closes its replacement instead. The
public entry reports `AccountNotAttached`; `restart_account` simply stops.
Pinned by
`a_reattach_racing_detach_closes_its_replacement_instead_of_leaking_it`.

That property is structural rather than remembered. `open_replacement`
is the single acquisition site for an open/swap, taking the guard after
its activity registration and returning it in its `Ok` tuple so it lives
exactly as long as the open plus the `reattach_account` that consumes
it. Callers wait for the boundary to read `Run` before calling in and
hold nothing while they wait, so "hold the reopen lock across a pause"
is not a shape a caller can write. `handle_engine_directive`'s other
directives are bounded scope-local repairs that must not interleave with
a swap, so `handle_account_error` still takes the lock around them - and
skips it for `RestartAccount` precisely because that path reaches
`open_replacement`; reintroducing it there deadlocks loudly instead of
regressing quietly.

The scope repair (`RestartScope`, `DowngradeCapabilityForScope`, and the
trailing repair of `DowngradeStrategy`) deletes the scope's in-memory and
durable cursor and then re-establishes it, and holds the reopen lock throughout,
so it may not wait for `Run` either. It registers activity first
(`begin_scope_repair`) and, if the account is paused or pausing, DECLINES: it
deletes nothing and returns. The failing cursor stays in the registry, the scope
stays polled, and the poll raises the directive again after resume. Deleting
first and then having the establishment's registration refused under the pause
would strand the scope for good: the multiplexer only polls scopes still in
the cursor registry, so nothing would raise the directive again. Once
the repair has started it holds that one registration from before the delete
through the establishment, so a pause waits for a bounded repair rather than
landing inside it. The establishment underneath registers activity of its own
(`run_establish`, and the inventory walk it may run), and a second registration
would be judged against the boundary the pause just flipped; the repair therefore
runs them on `SyncControl::admitted_by(&activity)`, a clone whose registrations
succeed because the guard it was derived from is still counted. The handle is
passed whole, not dropped, because the inventory walk also publishes its
checkpoints through it. Pinned by
`a_repair_reaching_a_paused_account_leaves_the_scope_for_the_poll_to_re_raise`
and `a_pause_landing_mid_repair_waits_for_it_instead_of_stranding_the_scope`.

Schema recovery follows the same discipline for the whole account: it registers
activity before touching anything, declines outright on a paused account, and
holds the registration through the last re-establishment, run on
`admitted_by`. It deletes every scope before re-establishing any, so a pause
landing inside it would strand all of them. A paused decline (and an
exhausted clear, which also pauses with `RetryBudgetExhausted`) parks an
explicit `DeferredSchemaReset` obligation with the scopes it owes, cursorless
triggers included; it does not rely on still-registered cursors re-raising the
directive. Parked maps merge by maximum lifecycle epoch. Each decline records
the completed-reset count; at listener execution a newer committed reset
turns the obligation into establish-if-absent work rather than clearing freshly
rebuilt state again. Provider deletion removes parked scope entries and
execution rechecks epochs. The obligation stays on the slot until the
listener claims it under the reopen lock; the timer only sends a payloadless
`SchemaReset` wake. A paused decline is an observation of the incarnation
installed when it was declined and carries that account generation: a park
under another incarnation replaces the stale map, and a claim after a reattach
or account restart discards it, as every stale `SchemaIncompatible` is
declined (the replacement re-raises the fault it can still observe). An
exhausted clear has already deleted the registry's cursors and left the rows,
so it is recorded as unfinished at the reset count it exhausted at and
survives a cutover until any clear commits; after a cutover it runs without
the old incarnation's scope map (the replacement may not discover those
scopes), owing the replacement's registered scopes, while the replacement's
staged walks see the account fence and hand themselves off. Until it runs the
replacement may serve the surviving rows; the committed clear's destructive
topology marker then tells the consumer to rebuild. Pinned by
`a_parked_observation_of_a_replaced_incarnation_is_discarded`,
`an_unfinished_clear_survives_a_cutover_until_a_clear_commits` and
`a_discharged_unfinished_clear_lends_no_authority_to_a_later_park`. If another pause declines only the establishments of
an already completed reset, those entries park as incarnation-bound scope
repairs. The timer re-offers establishment after 30 seconds once the account
is running. The retry skips both the account clear and the per-scope reset.
Pinned by
`schema_recovery_reaching_a_paused_account_deletes_nothing_and_runs_after_resume`,
`a_pause_landing_mid_schema_recovery_waits_for_it_instead_of_stranding_scopes`,
`a_schema_reset_whose_clear_keeps_failing_pauses_and_owes_its_scopes` and
`a_parked_schema_reset_after_a_completed_one_only_establishes`.

A `Created` lifecycle scope, a deferred inventory scope, or a scope a strategy
downgrade's replacement left cursorless has no cursor, so a repair declined
under a pause has nothing for the poll to re-raise the directive from. (The
`DowngradeStrategy` tail and `DowngradeCapabilityForScope` run the
`RestartScope` repair exactly - capacity deferral, decline, park; the tail parks
under the reopen lock it took itself. `restart_account` returns the generation
it installed, and the tail declines unless that generation is still current
when it retakes the lock, so a later replacement - another directive's
restart, a deferred walk's inline recovery - is fenced for an unattributed
request as for a stamped one. Changes to the scope alone within the installed
generation are fenced too. The dispatch samples the scope's lifecycle epoch,
and its incarnation when registered, under the reopen lock before the restart,
and the tail repairs
attributed to that epoch (a request's own attribution, when it carries one, is
kept instead), so a deletion or quarantine since declines it rather than having
the repair adopt the new epoch and establish a disabled scope. A cutover keeps a
retained scope's incarnation, so a scope registered at the sample and
registered under another incarnation when the tail retakes the lock was
restarted or restored by someone else, and keeps its fresh cursor (a request
stamped with a drive's incarnation keeps that expectation instead, so the tail
declines for any scope no longer holding it, cursorless included). Otherwise a
scope cursorless when the tail retakes the lock is repaired only while it stays
cursorless: a deferred walk that installs a cursor before the repair takes the
scope's establishment owner wins, and the repair neither resets it nor records
a purge against it. A scope cursorless at the sample and registered at the tail
is told apart by the restart's cutover, which reports the scope's incarnation
when it carried a live cursor the swap kept or established the cursor the swap
admitted: the tail then expects that incarnation and brings it forward, and
otherwise (a cursor some establishment installed after the cutover, already
under the downgraded account) it declines. The report is read after the swap
under the reopen lock; it is safe evidence for the tail's epoch-fenced repair,
not an exact record of the registry at the swap. The sample cannot see a provider deletion that bumped the
epoch before it was taken (local retirement runs outside the reopen lock,
ahead of its `ScopeDeleted`), so it is taken at the new epoch, the limit drive
stamps have; the deletion is still marked pending, though, and the tail's
repair declines it. The account the restart targets is pinned under the same
guard as the sample: the stamp's generation, or for an unstamped request the
one installed then, so a reattach landing before `restart_account` starts
supersedes the request instead of being restarted with a sample from the
account it replaced. The strategy downgrade
is announced once the restart has installed the replacement, before the tail,
and never for a request the restart declined as stale or abandoned after its
budget. A request already stale is declined under the reopen lock before the
restart. The restart itself declines, without the lock, when the installed
generation has moved off its target, and every wait it makes before taking
the lock (the pause gate, the backoff, the pacing wait, the reopen-lock queue,
and the give-up's own lock queue) is raced against the account generation's
publication, so a supersession landing during one ends it at once (the
generation never returns once moved, so a stale read is final). The decision
reads the installed generation, not the published value, and the locked
checks stay for a swap that lands after the race was polled and for scope
attribution. A capability downgrade is announced when its
restart passes its recheck under the scope's owner, or when a cursorless scope's obligation is parked, since
the parked restart that runs after resume announces nothing; a registered
scope declined or deferred is announced by the repair its poll's re-raise
runs. Pinned by `an_unattributed_downgrade_tail_declines_after_a_later_replacement`,
`a_downgrade_tail_spares_a_scope_replaced_within_its_generation`,
`a_downgrade_tail_does_not_establish_a_scope_quarantined_since`,
`an_absent_tail_repair_leaves_a_cursor_installed_since_alone`,
`an_exhausted_downgrade_is_not_announced`,
`a_stale_downgrade_pays_no_hold_and_pauses_nothing` and
`a_declined_capability_downgrade_of_a_cursorless_scope_parks_and_announces`.)
The dispatch returns it as a follow-up, and the reopen
listener (directly, or through `AccountSlot::recover`, which the
deferred-inventory worker also dispatches through) parks it in the slot's `DeferredScopeRepairs` with
the scope's lifecycle epoch. Each parked scope is a small task that waits for
the boundary to read `Run` and sends a `ParkedRepair` wake naming its entry's
revision back through the slot's reopen channel. The listener claims that
revision under the reopen lock and only then acts on the entry, so an `unpark`
(deletion or quarantine) or a newer obligation for the scope revokes a wake
already sitting in the queue, and a stale wake never claims a later entry with
matching fields. Replacing or removing an entry also cancels its task. It
is a task, not a wait in the listener, because the listener serializes real
directives and an unbounded pause would hold `RestartAccount` behind it. Under
the reopen lock the request skips a registered scope (restarting a live cursor
would reset healthy state; the check is made there, not in the task, so a
replacement established while the request was queued is safe) and a stale
epoch. Ordinary requests restart the scope because a declined `RestartScope`
can owe deletion of the durable cursor. Requests owed by a completed schema
clear go directly to establishment. Both paths can defer again under a pause
or a capacity miss. FIFO plus
deletion's `unpark` protect deletions preceding the park; the epoch
additionally protects a deletion the provider retired before its
`ScopeDeleted` was dispatched. Tasks leave through the shutdown token, so
detach never waits on one.
Pinned by `a_created_scope_declined_under_a_pause_is_established_after_resume`,
`a_scope_created_request_leaves_a_registered_cursor_alone`,
`a_parked_scope_is_dropped_by_detach`,
`establish_if_absent_skips_a_registered_or_deleted_scope`,
`a_downgrade_tail_declined_under_a_pause_parks_a_cursorless_scope`,
`a_park_claim_under_a_replaced_revision_takes_nothing` and
`a_quarantine_revokes_a_reader_wait_and_its_queued_wake`.

**Undelivered establishment waits for a reader.** A supervisor establishment
(scope creation, a scoped restart or repair, a parked capacity retry, or the
re-establishment a schema clear owes) whose inventory walk reaches no numbered
receiver gets `Error::InventoryUndelivered`. It spends no retry and broadcasts
no `Terminated`: the scope is parked in `DeferredScopeRepairs` behind the same
numbered-subscriber gate deferred attach uses, and re-offered once a reader
subscribes and the account runs. An enterprise user who opens the client after
a folder appeared expects the folder to fill in, not a terminated scope that
nothing retries. The park is made only while the scope is still cursorless, at
the lifecycle epoch read before the repair's reset, and behind the fence the
walk last held; a provider deletion moves one of them and is settled by its own
`ScopeDeleted`. The re-offered repair resumes the durable row rather than
resetting it again, so pages a consumer acknowledged before the gate closed
are kept; a resume that finds an unserved `Restart` pending from this
incarnation and schema-clear era still owes the reset, and one owed by a schema
clear stays establishment-only. A walk whose own in-loop reset committed
resumes its row and inherits nothing. The reader park replaces whatever older
obligation is pending for the scope. Pinned by
`an_undelivered_establishment_waits_for_a_reader_without_spending_retries`.
A reattach runs no walk at all: it defers every walking establishment behind
the cutover's Topology marker ("Topology markers" ([rebaseline.md](rebaseline.md))), and the deferred-inventory
worker it starts after the commit waits for a reader before it walks, so a
missing reader neither fails the attempt (which would spend the account
restart budget and could pause the account) nor spends a walk. A restaged
reader wait remains for a walk whose purge failed or a scope another path
left cursorless. Pinned by `a_reattach_stages_a_walk_that_reached_no_reader`.

**A schema clear takes the parked obligations it serves.** Once its clear
commits, and before it establishes anything, `handle_schema_incompatible`
takes every `DeferredScopeRepairs` entry of the current incarnation (or of
none) into its owed set as establishment only, revoking their queued wakes.
Left parked, a pre-clear `Restart` would replay its reset after the clear
re-established the scope. The take happens at commit, not before the clear
runs: an exhausted clear leaves every entry in the scope table with its own
binding and wake, and its parked reset's owed map holds only the registry's
scopes and the dispatch's own, so a reattach that discards that map (an
observation of one incarnation) loses no obligation bound to none. The reopen
lock is held from before the clear through the take, so no wake claims an
entry in between. A taken reader wait is walked once after the clear and parks
for a reader again if it still reaches nobody. Pinned by
`a_schema_clear_absorbs_a_parked_restart` and
`an_exhausted_schema_clear_leaves_parked_obligations_in_the_scope_table`.

A parked scope wake that reaches the listener while a clear is still pending
for the installed incarnation (its `SchemaReset` wake not yet dispatched, as
after a pause both waited out) yields to it: the `ParkedRepair` arm does not
claim the entry but re-arms it behind a fresh `Run` wake, and the clear then
takes it as above. The reset's task is armed whenever a clear is pending, and
once its wake is queued no re-armed wake overtakes it, so the clear runs first
eventually; a re-arm may reach the queue first more than once before that.
Establishing first would show the old row until the clear re-walked the
folder. The entry is not joined to the clear's owed map
(`DeferredSchemaReset::adopt`), because that map is an observation of one
incarnation and a reattach discards it; left in the scope table, the
obligation keeps its own incarnation binding. A wake of a replaced incarnation
is not yielded; its claim declines it. Pinned by
`a_parked_scope_wake_yields_to_a_pending_schema_clear`.

The one-shot establishments yield the same way, in the bodies they all funnel
through: `establish_if_absent` (a provider `ScopeCreated`, both discovery
revalidation establishments, a recorded `EstablishIfAbsent` `Restart`) and
`establish_without_reset` (a recorded `Resume` or `AfterSchemaReset`) check
for a pending clear after their absence, epoch and deletion checks and decline
exactly as they decline a pause: a `Restart` records its condemnation under
the scope's establishment owner and parks, a non-`Restart` hands back
`ParkScope`, and the parking keeps the binding a pause decline gets (the
request's incarnation for a recorded obligation, none for `ScopeCreated` and
revalidation). The clear's own post-commit establishment never meets the
check, since the commit has already ended the pending clear. A superseded
walk's handoff still joins the clear's owed map through `adopt` before it
reaches these bodies. Creation and lifecycle return obligations keep their
lifecycle binding through capacity, reader, hold and store retry deferrals,
including when a clear takes the obligation and re-establishment defers again.
A folder the provider reported should still fill in if reconnect discovery
omits it without proving it gone. Coalescing same-epoch parks preserves this
binding independently of the wait and any unserved restart. Work attributed
only to a replaced connection still yields to the replacement's discovery.

A schema replay yields to an eligible park at the same lifecycle epoch, so
the park keeps its wait and any progress already made. Deferred inventory
captures the completed-clear count before the read or walk that produced
`EstablishIfAbsent`. If a clear commits while the request is queued, the
listener yields to a current same-epoch park or offers establishment against
the cleared state. A new condemnation still requires its purge. Users keep
pages rebuilt after the clear, and cursorless scopes the clear did not know
about can still fill in. Pinned by
`one_shot_establishments_yield_to_a_pending_schema_clear` and the
cursorless recovery tests.

Two entry points sit one layer apart and their names read as near
anagrams of each other, so it is worth naming the difference:
`Account::push_unsubscribe(handle)` is the protocol-crate trait method
and destroys ONE subscription; `SyncEngine::unsubscribe_push(account)`
is the engine method that takes the account's registry records and
calls the trait method once per record. An application holds an engine,
not an `Account`, so an application calls the second.

`detach` drops the detaching incarnation's registry records. The handles
in the registry belong to that incarnation (on IMAP and JMAP they are
connection-local outright), so carrying them across a detach would let a
later attach of the same `AccountId` inherit handles minted by a dead
connection and present them to the provider as live. Dropping loses nothing retryable: after detach, `unsubscribe_push`
rejects with `AccountNotAttached` and reopen only runs on an attached
slot, so nothing could have reached those records anyway.

Detach is therefore the last point at which server-side teardown is
possible, and plain `detach` deliberately does NOT perform it - the contract
leaves that with the consumer, because push delivers to a consumer-owned
endpoint and an application that shuts down wanting events to queue for
its next start is a legitimate pattern that unconditional teardown would
break silently. A plain detach with records still registered means neither
`unsubscribe_push` nor one of the tearing-down doors below was used, so the
provider may retain live subscriptions until their provider-assigned expiry.
The engine logs that case on `bifrost.sync.push` and names the teardown doors.
Those doors do not emit the warning: records left there come from a skipped
push phase, which already answered `PushTeardownUnconfirmed`.

The other intent has its own door: `SyncEngine::detach_with_teardown`, so a
consumer that is done with the account states it once rather than remembering
a call inside a window that closes silently. It is an explicit opt-in that
leaves plain `detach` unchanged: unconditional teardown would break the
queue-for-later pattern silently, and a warning alone would leave the consumer
with nothing to act on.

It is one slot-owned transition, not `unsubscribe_push` followed by `detach`.
Composed that way it would look the id up twice: a plain detach could retire
the slot while the unsubscribe was parked in a provider delete, a same-id
attach could install a successor, and the trailing detach would remove the
successor; and the unsubscribe would release the reopen lock before detach
claimed the slot, so a subscribe or reattach could install coverage that
detach then stranded. Instead the slot is claimed and `begin` seals the registry first, and the deletes run
inside the owned teardown, after the writer phase, holding the reopen lock the
close phase takes, and before the close. `subscribe_push` and
`unsubscribe_push` both refuse once they see the cancelled shutdown under that
lock, so the registry the teardown takes is everything the attachment still
owns. A racing reattach or subscribe that had to compensate for the seal and
could not confirm its own delete counts that handle in the registry's stranded
tally, and the teardown reports the tally rather than answering `Ok`. A
dropped reattach's cleanup deletes outside the lock and may still be running,
so after its own deletes the teardown waits, within the same budget, for the
registry's pending push debt and any engine push ask still in flight to
settle, then reads the debt as one snapshot: pending and stranded handles are
counted, a cleanup delete still unanswered at the deadline is unconfirmed, and
one that confirms in time costs nothing. An ask still unanswered, or one whose
outcome is lost, is not a handle and is not counted in `known`, but the
teardown cannot be certified while either exists, so it is reported
unconfirmed even with `known` at zero. Pinned by
`a_departure_reports_an_unanswered_subscribe_as_unconfirmed`. If a
reattach held the reopen lock past its budget, no delete is attempted, because
the registry and `current` may straddle its swap and a handle paired with the
wrong connection is a silent no-op on IMAP and JMAP; the caller is always told
the teardown is unconfirmed, even with an empty registry, since the lock holder
may be a `subscribe_push` whose handle has no row yet. The error's `known`
count is a lower bound for that reason, and that branch leaves pending debt
out of it: a live reattach between its commit and its disarm holds a handle
that is both a row and a pending unit. The deletes share one fresh `detach_timeout`, a fifth
budget on this path only, and a refusal does not stop the loop.

The account is detached whatever the teardown's outcome. The first provider
refusal is returned as `Error::Account`; otherwise a delete that timed out,
panicked or never started, a skipped teardown, or a stranded tally is
`Error::PushTeardownUnconfirmed`. Pinned by
`detach_with_teardown_tears_push_subscriptions_down_before_detaching` and
`a_detach_racing_a_parked_teardown_finds_the_slot_already_claimed`, beside
`detach_drops_push_records_so_a_reattach_cannot_reuse_dead_handles`, which
pins that plain `detach` still does not tear down.

Permanent removal has a third door: `SyncEngine::remove_account` detaches
and then calls the slot factory's `AccountFactory::forget_account`, so state a
factory keeps across opens (JMAP's method refusal history) does not survive
into a later account under the same id, while plain `detach` and `reattach`
keep it. It also deletes the account's push subscriptions, in the same push
phase and with the same outcomes as `detach_with_teardown`: a user deleting
an account expects nothing of it to keep running against the server, so
removal has no push-preserving variant. The account is removed and
forgotten whatever the push phase answered; a push error wins over a forget
failure, which is logged. A reopen lock held past the close phase's budget
skips the deletes and answers `PushTeardownUnconfirmed`; the further lock wait
below serves only the forget, since the account is closed by then. The forget
runs inside the owned teardown task, holding the reopen lock the close phase
took and before the lifecycle reservation is released, so neither a stale
reattach still inside `factory.open` nor a same-id attach can see or
repopulate the forgotten state, and dropping the caller's future cannot lose
it. If a reopen still holds the lock after a further `detach_timeout`, the
call answers with the push phase's result and the forget runs when the lock yields,
the id staying reserved until then. A panicking hook is reported as an error
rather than stranding the reservation. `AccountNotAttached` forgets nothing.
Pinned by `detach_keeps_factory_state_and_removal_forgets_it_once`,
`removal_forgets_only_after_a_held_reopen_lock_yields`,
`removal_deletes_push_subscriptions_before_close_and_forget` and
`a_refused_delete_is_reported_and_the_account_is_still_forgotten`.

Two races with detach DO tear down, because what they would otherwise leave is
a live subscription no handle anywhere names:

- A `subscribe_push` whose registration lands after detach took the registry
  deletes the subscription it just created and returns `AccountNotAttached`,
  or `PushTeardownUnconfirmed { known: 1 }` when that delete does not confirm.
  The caller is told the call failed and never holds the handle, so this is
  not the queue-for-later pattern, which is a consumer's deliberate keep of a
  subscription it knowingly made.
- A reattach whose registry install lands after detach's take tears the
  replacement's subscriptions down and still returns `Ok`: the swap committed
  before detach ended the account. Accepted inconsistency: for a provider whose
  subscription outlives `Account::close()`, a clean detach would have kept the
  consumer's subscriptions alive for queue-for-later delivery, and this race
  deletes them. Graph's `close()` deletes its webhook rows anyway and JMAP and
  IMAP push die with the connection, so the two paths differ only for such a
  provider, and only when the race hits. The old handles were already torn
  down earlier in the same reattach, so keeping the replacements would have
  meant live subscriptions with no handle anywhere.

### Undelivered fusion and push lane outcomes

Fusion establishment stops without installing a terminal cursor when any page,
including a checkpoint-free page or Done, reaches no numbered receiver. Retiring
an unreachable publication does not certify its prefix. `FusionOutcome::Undelivered`
keeps deferred inventory in its own queue; before each scope walk the worker
waits for a numbered subscriber without spending retries or polling the provider.
A subscriber joining after attach returns can therefore establish the scope,
and no consumer means no inventory churn. A reset or deletion still supersedes
the queued item through its fence and lifecycle epoch. Invalidated walks go to
establishment-if-absent; supervisor and reattach walks park for a reader instead
(see "Undelivered establishment waits for a reader"). It is distinct from a successfully completed `NoCursor`
walk. A subsequent walk must replay that prefix. PagePublisher refuses missing or unsupported checkpoints;
unregistered checkpoint events are refused with a diagnostic. A mismatched
backfill lane ledger returns a runner error or withholds the completion marker,
rather than panicking a worker.

Unfinished inventory establishment that reaches no numbered receiver returns
`Error::InventoryUndelivered`, rather than a string-valued `Other`. It is not an
account recovery classification and the walk is not complete. The supervisor's
scoped establishment parks the scope for a reader instead of retrying (see
"Undelivered establishment waits for a reader"), and reattach stages that park
for after its cutover. Other error variants retain
their existing shapes.

Push lane failures return `LaneDisposition`, pairing a named delay with an
exclusive retry, terminal or restart action. Reconciler account holds use
`GenerationHold` with named generation and deadline fields.

Push lane retry and reconcile delays explicitly use `recovery::HINTLESS_RETRY_WAIT`
as their floor, with no hint or with a zero or elapsed one. The lane takes the maximum of this delay and its
consecutive-failure reconnect backoff, rather than sleeping twice. Users expect
a disconnected transport to retry with pacing even without a provider hint.

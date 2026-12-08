# How lost pages are reported and replayed

The page loss lanes: what a skipped or lost page means, who records it, and
how the engine replays it. Backfill resume positions are in
[backfill.md](backfill.md).

## Page loss lanes

`Page<T>` carries two lanes beside `items`: `failed_ids` (resources the
provider fetched but could not materialize - an unparseable vCard, a
resource refused inside a 207) and `skipped_scopes` (scopes a multi-scope
walk quarantined rather than visited, each with its classified error).
Absence of results from a skipped scope is missing data, not evidence of
absence.

`Page` appears only on on-demand QUERY surfaces (`search`,
`search_messages`, `contacts_list`, `contacts_search`, `directory_*`, the
calendar list/range walks, `scheduled_sends_list`), never in the background
sync pipeline, which runs on streams and `SyncEvent`. The engine forwards some
of them (`contacts_list`, `events_in_range`, `event_search`, `directory_search`,
`directory_groups_list`, `directory_group_expand`, `scheduled_sends_list`,
whose skipped scope is a Submission owner whose queue could not be fully read)
and does not expose the
rest (`search`, `search_messages`, `contacts_search`) at all, so in every
case the consumer physically receives both lanes in the returned `Page`.
That copy is the actionable one: it names the scopes and carries their
errors.

What the engine adds is an announcement, not a record.
`announce_page_loss` emits ONE `SyncEvent::Warning`
(`WarningKind::Engine(EngineNotice::IncompletePage { skipped_scopes, failed_ids, truncated })`,
with a `next_action` pointing at whichever signals are present) on the
account's normal change stream when a forwarded page comes back with
either lane non-empty or with `Page::truncated` set. Truncation joins the
lanes because a result limit (a CardDAV directory gateway's 507, or
overflow past the caller's limit) otherwise reads as an ordinary end of
results, where an enterprise Outlook user searching the directory expects
"there may be more results". It warns even beside a `next_cursor`: the cut
part has no continuation. The message carries COUNTS only - `failed_ids`
holds native provider identifiers, which are not user-safe text. A page
with both lanes empty and `truncated` unset emits nothing.

The stream is the one of the attachment that SERVED the call: the
passthrough (`direct_page`) resolves the slot once, before the provider
await, and publishes through that slot's delivery. A detach plus a fresh
attach under the same id while the call is in flight must not put the old
attachment's warning on the replacement's stream, which never ran the
query; once detach has closed the serving delivery the warning is dropped,
and the returned `Page` still carries every signal. An in-slot `reattach`
keeps the slot and its delivery, so a page from the retiring incarnation
still warns on the account's stream.

This is deliberately an event rather than engine state, and the reasoning
is worth keeping: a page lane is true of one walk at one moment. Unlike
the open-time lane there is no later point at which it can be said to have
healed, so accumulating it would need an invented expiry, an invented
dedupe key, and a cap. Worse, an accessor would be systematically
incomplete - the query surfaces the engine does not expose would never
contribute - so it would report "no skips" while a direct `Account` call
had just quarantined three scopes. A warning stream makes no completeness
claim; a queryable lane named after the data would.
If every requested scope of a registered push subscription vanished,
the record is dropped rather than widened to all discovered scopes; its
old handle is explicitly unsubscribed before the swap. The pass buys one
retry on the issuing account for a first live-handle refusal without a
pending wait. It tries the other handles before it aborts and records each
failure, so the retry can carry the remaining handles. A refusal with a
pending wait keeps its deadline on the handle. If the replacement commits,
the old handle crosses as an owned orphan, while any recreated coverage
carries the consumer's intent. On abort for another reason the old row
keeps its desire. Later reopens and the orphan timer skip that handle
until the deadline. An enterprise user expects mail to reconnect while
old push delivery is being cleaned up.
The pass is bounded by ONE close-budget deadline (`detach_timeout`), as the
replacement unwind is, since it runs under the reopen lock. Only a `Live`
row can block the swap: one whose delete is refused without a pending hold,
times out or panics becomes `LiveTeardownFailed`, one the deadline leaves untried becomes
`LiveTeardownDeferred`, both stay `desired`, and the attempt aborts with the
provider's refusal, or `PushTeardownUnconfirmed` when no refusal explains
it. Every other row that fails or goes untried is carried as an orphan, so a
stall costs one aborted attempt too. Deferred rows are tried first on the
retry, then `Live`, then rows whose delete already failed: a priority for
the handle that never got an attempt on the account that minted it, not a
guarantee, since the deletes ahead of it can spend the retry's budget as
well and it then crosses the swap as an orphan. The RECREATE ask is waited
for only within the close budget, and never cancelled, because a dropped call
may have created a subscription it never returned: see "Engine push asks"
in [push.md](push.md).
A handle whose teardown SUCCEEDED before the pass aborted is recorded at
once as `torn_down` (a wanted record) or removed (a pure orphan). A
`torn_down` record is still `desired`, so the retry recreates it, but it is
never handed to `push_unsubscribe` again, and `SubscriptionRegistry::take`
(consumer `unsubscribe_push`, detach) drops it rather than tearing it down.
`Account::close()` is called best-effort after the swap. Any failure
before the swap closes the replacement and leaves the running handle
installed - and any subscription already created on that replacement is
torn down first, with every handle whose delete did not succeed kept in
the registry as an orphan (`teardown_unconfirmed`, not `desired`).
The engine uses explicit `push_unsubscribe` to confirm deletion. Provider
implementations may also clean up subscriptions during `close()`, as Graph
does for webhook and EWS subscriptions. An unconfirmed subscription can
keep delivering until it is deleted or expires. The engine carries orphan
handles across swaps without recreating their subscriptions and retries
their deletion on the next reopen,
`unsubscribe_push`, or the account's orphan-teardown timer
(`PushConfig::orphan_teardown_retry_interval`). Each timer-driven teardown uses
sync scheduler admission and checks the current incarnation's declared throttle
keys for the orphan's retained scopes plus account holds. It releases admission
while waiting on a hold, and rechecks after admission. An activity guard covers
the provider attempt, including its timeout, so pause and checkpoint quiescence
cannot report completion while cleanup is in flight. New cleanup is refused
under Pause, CheckpointNow or Stop; failed teardown records every throttle
observation before the next attempt. The next timer pass retries after resume.
Enterprise users expect a pause to include background cleanup and repair.

`SubscriptionState` represents five states: `Live`, `LiveTeardownDeferred`,
`LiveTeardownFailed`, `TornDownAwaitingRecreate`, and `Orphan`. The
`desired()`, `teardown_deferred()`, `teardown_unconfirmed()` and
`torn_down()` predicates below derive from that
state; there are no independently writable flags. A failed teardown notification
cannot resurrect a handle already known torn down. The predicates answer
different questions. `teardown_unconfirmed` says a server-side teardown
of the handle was attempted and failed, so it may still be live and its
teardown is retried. `desired` says the row's accepted coverage is still
the consumer's, so a reopen recreates it on the replacement first. A record
is always `desired`, `teardown_unconfirmed`, or both, and which scopes reopen
recreates first is driven by `desired` alone. What the consumer asked for
lives beside the rows, as the registry's push INTENT (see `subscribe_push`
below); a row is only what a provider accepted under one handle. The two were
once one flag, and a reopen
aborted by a failed old-side teardown then marked the consumer's live
subscription as an orphan: the retry carried the old handle but never
recreated it, and the subscription silently vanished. Such an aborted
reopen (`mark_unconfirmed`) now leaves `desired` alone, since the old
account stays installed and the coverage is still wanted. Only
`into_orphan` clears `desired`, and it is applied to a consumer
unsubscribe whose teardown failed, to a replacement-side handle unwound
by an aborted reopen (the consumer's desire still lives in the record it
was recreated from), and to an old handle carried past a committed reopen
(its desire now lives in the recreated record; carrying it as desired too
would subscribe twice on the next reopen).
A repeat failure on an already-unconfirmed record is logged rather than
aborting the swap, because a handle belonging to a long-dead connection
must not wedge every future reopen.

A reattach is cancellation-safe end to end. `reattach_account` is reachable
through a public future (`SyncEngine::reattach`, which a consumer may time out)
and through the reopen listener (aborted at the detach deadline), so it can be
dropped at any await, and what it owns has to be cleaned up by something a drop
still runs. That something is a `ReattachGuard`, armed at CONSTRUCTION: it is
built inside `open_replacement` in the same synchronous step that receives the
replacement from the factory, and travels with it (`Replacement`) into
`reattach_account`, so there is no interval, including one before the
function's first poll, in which a live replacement is owned only by a local. It
tracks four debts, each cleared by the step that settles it and only after that
step's await has answered:

- Push handles the replacement created (`live`). Each handle
  `push_subscribe` returns goes straight into the guard. The cutover hands the
  registry CLONES while the guard keeps the originals, and `disarm`s only once
  `replace` has accepted them, so neither an await nor a panic anywhere in the
  cutover leaves a handle owned by nothing; a refused `replace` leaves the
  guard as it was. The replacement's capabilities are read once BEFORE the old handles are retired, so a
  panicking accessor aborts the reattach with the old account and its push
  intact (pinned by
  `a_replacement_capabilities_panic_aborts_before_retiring_old_push`). An
  ordinary abort
  empties them through `unwind_replacement_subscriptions` (which removes a
  record only after its delete answered, restoring a refusal as an orphan in
  the same synchronous step, and bounds the whole delete phase by one close
  budget, retaining an unanswered or untried handle as an orphan).
- The close owed to an account. Until the swap that is the replacement; the
  swap hands the guard the previous account inside the commit hook before
  fencing scopes or publishing topology. A later unwind closes the old
  connection and leaves the installed replacement open. The close is awaited through the guard and
  cleared only once it returns, so a drop parked inside a close owes it again.
- The rollback of provisional cursor rows (`rollback_owed`), armed
  synchronously before the first fresh-scope establishment (whose resume read
  may claim a row) and cleared once `reattach_abort` answered, or once the
  close budget ran out on it and the abort was handed to the writer again
  synchronously, by the route a dropped guard uses.
- The commit of those rows (`commit_owed`), which the swap converts the
  rollback into: past the swap an abort would delete cursors belonging to a
  reattach that succeeded. The hook transfers the commit obligation and the
  set of admitted scopes at the swap, so a panic later in the hook still
  posts a commit for those rows. A reconnect should preserve the replacement
  cursors once their account is installed. The obligation clears once the
  commit is enqueued or, if the channel had no room within the close budget,
  once the verdict is posted through the guard's fallback.

Every writer wait a reattach makes for its provisional rows is bounded by the
close budget, so an attempt that reaches provisional insertion under a stalled
checkpoint store can be abandoned before cutover: it returns
`Error::CheckpointStore`, the old generation stays installed, and the reopen
lock is freed for work that needs no writer (`subscribe_push`,
`unsubscribe_push`). The waits before insertion are bounded too, by the next
paragraph's rule. The inserts share one deadline and an insert that
does not answer fails the attempt with `Error::CheckpointStore`; an abandoned
insert either never reached the writer's queue or sits ahead of the abort,
which deletes it. A rollback or commit that does not answer is posted
synchronously while the lock is still held, which is what orders it ahead of
the next attempt's claiming read (that read flushes posted verdicts first). A
timed-out abort may therefore reach the writer twice; the second deletes only
what the attempt still owns. Under a stalled store a failed reattach can
return before its rows are deleted, each still carrying its purge mark. Pinned
by `a_stalled_store_bounds_a_reattach_insert_and_its_rollback`. The commit's
bound covers only its handoff to the writer (queue admission, else the
mailbox), with ordering against a later claiming read; it does not wait for
the commit to land.

A reattach's writer exchanges before the cutover (`prepare_topology`, the
requests `run_establish` makes for it, `prepare_selection_resets`) go through
a bounded clone of the writer handle (`WriterHandle::bounded`), and its waits
for a scope's establishment owner are bounded alike (a preempted holder parked
on the writer does not observe preemption). Each exchange, queue admission and
reply, gets `reopen_step_timeout`; the first overrun trips the clone, every
later exchange on it fails at once without being enqueued, and the attempt
fails with a retryable `Error::CheckpointStore`: a public `reattach` returns
it, and `restart_account` spends an attempt and backs off, pausing with
operator attention once its budget is spent. An enterprise user whose store
hangs mid-reconnect expects a retry and then an error, not a frozen account.
This is sound only because every request on that path has a settlement for
landing after its caller gave up: the writer serves its channel before posted
verdicts, so the attempt's abort lands after any request already admitted
and deletes what the attempt staged (claimed rows, attempt-scoped demands,
confirms and selection staging); a late `prepare_topology` leaves only the
listing memory any aborted attempt leaves, and its transition begin is refused
once the attempt's guard ended the transition; the claiming read and lineage
loads settle only state the writer owns. A request that moves a scope fence
would have no such settlement, since a fence the abandoned caller never
adopted would supersede the scope's next owner, so a reattach makes none: a
stored cursor needing a lineage bootstrap, or of a condemned lineage, is
staged as a deferral, and the live resume after the cutover bootstraps or
condemns it under its own owner. Pinned by
`a_stalled_store_before_staging_fails_the_reattach_instead_of_freezing_it`.
Scheduler admission is not bounded: the permit pool is shared with healthy
long walks, so a deadline there would fail reattaches under a healthy store.

Every other writer wait made under the reopen lock is deliberately awaited
inline under the current settlement contracts: `run_establish`'s requests
for the scoped repairs and discovery revalidation, the scoped
repairs' own reads and resets, schema recovery's account reset,
and `handle_deletion`'s two-lane reset. For a provider deletion's in-place
topology cut (`commit_topology_cut`), an over-budget prepare leaves the cut
uncommitted and defers the discovery batch to the capacity recheck, paced
from the failure. An over-budget activation keeps the committed topology and
finishes its writer exchange outside the reopen lock. Once that exchange
answers, the supervisor can retry establishment for the same account
generation and folder lifecycle. Detach cancels the wait. A user expects
newly listed folders to fill in after the store recovers while reconnects and
deletions can proceed during the stall. A timeout on the reply would not stop the request: the
writer still runs it, so each of these live mutating requests would need a
contract for landing after its caller gave up (a scoped repair's retry carries
its walk fence across attempts, so a lineage begin it abandoned would leave
the scope to no owner), and the store calls themselves get no
timeout at all, because an abandoned `apply_transition` that lands after a
newer write rewinds the row (only `invalidate_scope` gives up inside its own
attempt). A single writer serves the account, so a stalled store already stops
its durable sync whatever the lock does. Detach does not depend on these waits:
its worker phase aborts the reopen listener at its deadline, its writer phase
requests the writer's abort at its own budget (a pending writer call observes
channel loss once the writer future is dropped), and its reopen-lock wait has a
fresh budget of its own. The push controls do not depend on them either: their
wait for the reopen lock is bounded by `EngineConfig::reopen_step_timeout` and
answers `Error::AccountBusy`, with nothing read or taken, when it runs out.
Public `reattach` waits for the lock under the same bound and answers
`Error::AccountBusy` with nothing admitted or opened (`ReplacementOpen::Busy`
in `open_replacement`); the deadline wraps the lock wait alone, shutdown and
the pause boundary win a tie, and each uninterrupted wait gets a fresh budget
(a pause or a provider hold that releases the lock restarts it). It means
contention, not a store verdict: a healthy reconnect whose steps together
outlast one budget produces it too, and a retry queues again. An enterprise
user who clicks reconnect on an account whose repair is parked on a stalled
store expects an answer, not a spinner. Pinned by
`a_reattach_behind_a_held_reopen_lock_answers_busy_and_opens_nothing`. The
internal `restart_account` keeps an unbounded lock wait: it runs on the
listener, whose work is serial anyway, and its budget is spent on attempts. Past
a cutover the old account's retirement (refused-install unwind, push drain,
close) runs right after the bounded commit handoff, ahead of activation and the
vanished-scope requests, so a stalled store does not keep the old connection
alive. A scoped or schema repair and a committed reattach's post-cutover tail
still hold the lock through a stalled store; that alone freezes nothing a
consumer waits on through the lock, since every consumer-facing lock wait is
bounded. A registered retirement's later `handle_deletion` work is a second
retirement (ingress retired the scope in memory first) and what it guards
needs the stalled writer, so queueing it behind the listener is not visible.
A `restart_account` dispatch holds the listener through its retry budget and
then pauses with operator attention, which is the retry-then-error a user
expects.

At replacement cutover the engine transfers the commit verdict, retirement of
the old connection, and the remaining resets to a task in the same poll as the
swap. It holds the reopen lock and the activity registration through
settlement. Public reconnect answers after the bounded commit and retirement
handoffs, bounded topology activation, and deferred-walk handoff. A user whose
mail is already connected to the replacement expects that reconnect to answer
even when durable cleanup stalls. Activation reconciles the evidence installed
when the writer processes it and moves no fence. The reopen listener waits for
the full tail while the attachment runs. Caller cancellation leaves the task
running. Detach seals reset admission and gives requests already sent the
writer-drain budget. The task drops its strong sender before awaiting each
reset reply, and channel loss ends the loop. The reopen-lock phase then orders
the close against the retiring task as usual.

The provider steps a reopen waits on under the lock are bounded, each by its own
`reopen_step_timeout` (default two minutes): the replacement's
`factory.open`, its topology discovery, its membership read, and the provider
decision inside `run_establish` (`establish_initial_cursor`, for every caller).
Per step, so a slow step never zeroes the next. An overrun fails the attempt
with a retryable `Transport(Timeout)` error: a public `reattach` returns it, and
`restart_account` spends an attempt and retries with backoff, pausing as
operator attention once its budget is spent. A membership-read failure takes
the explicit bounded rollback the shutdown branch takes, since it fails after
durable staging. An enterprise user whose server hangs mid-reconnect expects a
retry and then an error, not an account that stays frozen; the budget is how
long one step may block the account's other reopen work, not how long a healthy
step takes.

Provisional state is attempt-scoped. Each guard mints a random UUID that
can identify the attempt in the durable ledger. Every reattach writer request (`ReattachInsert`,
`ReattachAbort`, `ReattachCommit`, `ReattachConfirm`, and a claiming read's
`ReattachClaim`)
carries it, and the writer keeps a scope-to-attempt map. An abort deletes only
rows the named attempt owns. A commit carries the scopes whose staged cursor
its cutover installed (`admitted`): it promotes the attempt's rows among them
and refuses and deletes every other row the attempt owns - a scope the cutover
refused, or one the attempt claimed and then installed nothing for (a
superseded, skipped or cursorless establishment) - since the installed
topology does not stand behind it. A later attempt inserting the same scope
takes ownership.

A fresh Ready cursor staged for reattach carries the change-lane generation
from its establishment read, even when that read found no row.
`ReattachInsert` compares it atomically with the write. Retirement during
staging forces a fresh establishment, so a replacement folder cannot resume
from a cursor staged for an earlier incarnation.

Every provisional row is born condemned. `ReattachInsert` writes the row and
the scope's change-lane purge mark in one atomic transition, and only a commit
releases the mark ("pardons" the row): one that admitted the scope, for an
unrefused, pardonable row of the committing attempt, while the scope's live
lifecycle epoch (the writer holds the attachment's cursor registry) still
equals the row's. A row is pardonable when the attempt's cutover installs it
as written: its own `ReattachInsert`, or a row its claiming read adopted that
its establishment then confirmed (`ReattachConfirm`, sent only when the stored
cursor is classified `Ready` and installed as read). Every claim clears it, so
a claimed row resumed through an inventory fusion, which installs a different
terminal cursor, is condemned by a commit admitting the scope rather than
pardoned (pinned by
`a_reattach_confirms_a_claimed_row_only_when_it_installs_it_as_read` and
`a_commit_pardons_a_claimed_row_only_once_confirmed`). An
admitted row whose scope a provider deletion or quarantine retired between the
cutover and the commit's dispatch is condemned like a refused one. The pardons
are one ledger write made before the rejected rows' deletes, so no retirement
can land between the epoch check and the pardon's start; a refused pardon
leaves the rows provisional and marked. Whatever else happens - an abort, a
rejection, a retirement, or a verdict that never reaches the writer because
detach stopped it first - leaves the mark durable, and the next read of the
lane purges the row. The accepted cost: a cutover whose commit is lost to a
detach, or whose pardon the store refused, leaves a mark the next attachment
honours, and that scope is established afresh. The durable state is
indistinguishable from a refused cutover's, and an enterprise user is better
served by a re-establishment than by resuming a cursor no verdict confirmed.
While a row is still provisional and unrefused its mark is "born-only": the
purge settle that guards every read and write of the lane leaves it alone (so
an ordinary read still sees the row as absent and a same-lifecycle claim can
still adopt it), and every writer of the row - an acknowledgement's change
write, `PersistEstablished`, a lineage begin that deletes the row - releases
the mark inside its own atomic write instead of deleting first. A restart or
deletion reset owes the lane's mark itself, so it flags the row refused before
its first await: no commit can then pardon the reset's mark. A disable owes no
mark and leaves the birth mark to the verdict. Pinned by
`a_reattach_row_whose_verdict_never_arrives_is_not_resumed`,
`a_committed_reattach_row_is_pardoned_and_resumable`,
`a_commit_does_not_pardon_a_row_retired_after_its_cutover`,
`a_refused_pardon_leaves_the_row_condemned` and
`a_live_establishment_releases_a_replaced_rows_birth_mark`.

An acknowledged checkpoint
discharges a scope's provisional state whichever attempt owns it only after a
change-cursor acknowledgement is validated and durable. Rejected, withheld or
failed acknowledgements preserve abort ownership. A durable backfill checkpoint
does not promote the provisional change cursor for the same scope. An
already-persisted change publication is answered durable, but it wrote
nothing now and promotes nothing: its watermark says only that a write at or
past it landed, which is no evidence about the row in place, and stripping
ownership on it would keep a pending cutover verdict or an abort from deleting
a row the cutover never installed. Nothing is lost: the write that moved the
watermark already promoted the row, a later reattach insert keeps an unowned
row, and every writer delete of an unowned row sits behind a fence raise that
answers such a replay `Unknown`. A verdict that condemns rows (an abort's
rollback, or a commit's delete of the rows its cutover did not install) marks
each one refused and writes its change-lane purge mark (already owed since the
insert) in one ledger write BEFORE the first delete, and releases a row's mark
only once its delete is confirmed. Rollback removes ownership only after its cursor delete succeeds; a
failed delete leaves the row refused, owned and marked, so nothing promotes it
and the next read or write of the lane, in this attachment or a later one,
settles the purge before touching it. The mark is written first because a
delete that detach aborts mid-flight never answers `Err`: recording the
refusal only in the writer's memory handed the next attachment the row to
resume, a cursor no installed topology stood behind and no acknowledgement
confirmed. The cost is that a persistently refused delete parks the scope (a
read answers `PurgeBlocked`, an insert or establishment fails on the settle)
rather than letting a later write overwrite the row, as a restart's mark does.
Pinned by `a_refused_reattach_delete_keeps_the_row_unresumable_across_a_detach`
and `a_reattach_delete_aborted_mid_flight_keeps_the_row_unresumable`.
A scope reset likewise releases ownership only after its change-cursor delete
succeeds. A failed debt-ledger write, backfill delete or change-cursor delete
preserves the mark, so a later abort can still remove the surviving row. An
account reset clears all marks only after the account checkpoint clear succeeds.
Once the row has been deleted, later debt persistence does not restore ownership:
a subsequently established cursor must survive the old attempt's abort.

A reattach that RESUMES a stored row (`run_establish` reading it through the
writer's `GetChangeCursorClassified`) passes a `ReattachClaim` as `claim_for`:
its attempt and the scope's lifecycle epoch read before the establishment. If
the row is still provisional the writer moves ownership to the resuming
attempt, in queue order with inserts, aborts and commits. Without that, a
dropped attempt's late abort deleted a row the installed topology depends on.
Each provisional row keeps the epoch it was established under, and a claim
made under another epoch sees the row as absent and leaves it with its owner:
a provider deletion or a quarantine retired that lifecycle since, and a
quarantine's refused delete owes no purge mark, so nothing else would stop the
row being resumed. Within one lifecycle, an aborted attempt's row whose delete
failed is no longer taken over: the abort owed its purge mark, so the claim
settles the purge first and reads the scope as absent (or answers
`PurgeBlocked` while the store refuses), and the reattach establishes fresh.
An enterprise user pays one re-inventory rather than resuming a cursor no
acknowledgement confirmed. A committed row has no
provisional entry and is untouched. Reads outside a reattach never claim:
attach reads the store directly, and a scope restart's read sees a
still-provisional row as absent (see "Resume ownership and explicit internal phases" in
[lifecycle.md](lifecycle.md)). The
inventory fusion does not read stored cursors through the writer. Because the
claim can land inside `run_establish`, the guard arms `rollback_owed` before
each fresh-scope establishment rather than only before the first insert; an
abort with nothing owned is a no-op.

On a drop the guard enqueues the writer's `ReattachAbort` or `ReattachCommit`
synchronously with `try_send`. That is deliberate: the request lands in the
writer's queue ahead of anything a later reattach could insert, and the writer's
abort handles only rows still provisional. On a full channel the request is
posted to the writer handle's shared `Verdicts` mailbox synchronously inside
`Drop`, because the next reattach must not overtake it: its claim would adopt
a row the cutover did not install and promote it at its own commit, or take
over a row the abort was about to delete. A spawned send gave no such order,
and lost the request outright when the runtime that dropped the reattach shut
down while the writer ran on another. A posted
request is at every instant in the mailbox or in the channel, never only in a
task's future: a flush reserves channel capacity, then moves the entry under
the mailbox lock. A task spawned with the post flushes it; every claiming read
flushes it before enqueueing itself (the claimer holds the reopen lock, so no
later verdict can be posted behind its check); and the writer serves an entry
whenever its channel has nothing ready (checked under the mailbox lock, so a
flushed older entry is never overtaken by a younger one) and drains the rest
before it exits, so a verdict whose flusher never ran is still applied before
detach completes. A later attempt therefore never takes over an aborted
attempt's row: a delete that landed left none, and a failed one left a purge
mark its claim settles first.
Pinned by `a_posted_drop_verdict_is_applied_before_the_next_claim` and
`a_posted_drop_verdict_is_applied_at_writer_exit`.
Then it spawns one
task that deletes any remaining handles on the replacement, registers refusals
as orphans, and closes whatever account is owed (a second close after a
cancelled first one, since the cancelled call proved nothing). The deletes
and the close run without the slot's reopen lock, so a concurrent reattach does
not wait on network calls; only the registry write takes it, because a reattach
commits with `replace` built from its own snapshot, so an unlocked restore
landing between that snapshot and the commit would be erased and the provider
subscription never retried. Under the lock the restore lands before the
snapshot (carried like any orphan) or after the commit (`restore_orphans`
merges). The lock wait races the registry's seal: once detach has sealed it,
`restore_orphans` refuses whatever arrives, so the write needs no ordering
and goes ahead unlocked instead of waiting on a departure that holds the lock.
Because the deletes run outside the lock, a teardown departure
(`detach_with_teardown`, `remove_account`) cannot learn their outcome from the
lock either. Every replacement handle is therefore counted as pending push
debt in the registry from the moment the reattach receives it (always under
the lock), and the debt is settled at each ownership transition: the registry
accepting the commit, a confirmed delete, a retained orphan, or a refusal by
the seal, which moves the unit to the stranded tally in the same update. A
cleanup task dropped before it settles moves what it still owes to the
stranded tally. The same value counts the engine's push asks that have not
answered (`asks`), whose unit converts into one pending handle in the same
update when an ask answers with a handle, and asks whose outcome is lost
(`lost`: the provider call panicked, or its task died inside it). Every count
lives in one watched value, so a reader never counts a handle twice or not at
all.
The reattach guard captures its runtime when it is built. That runtime owns
cleanup and any fallback writer send even when a plain thread drops the
future. It must remain alive to run the cleanup.

Each attachment owns its subscription registry and its shutdown token. Late
writes cannot reach a fresh attachment under the same account id. Registry
writes still check that token under the registry mutex, which `take` also
holds. Detach cancels before taking the records, so a transfer either precedes
the final take or is refused. This ordering protects server-handle cleanup:
accepting a handle after that take would leave nobody to retry it. It no
longer protects an engine-wide account-id map. The reopen lock still orders
snapshot/replace against orphan restores, while detach's wait for that lock
remains bounded.

A refused `record` or `replace` names subscriptions that are LIVE on the
provider, so refusal is followed by teardown, not a drop. Detach's "leave
subscriptions alive" policy is a consumer's deliberate keep of what it knowingly
subscribed; neither of these is that. `subscribe_push` deletes the handle it just
created, on a spawned task that takes the call's reopen guard with it and is
then awaited, so a caller dropping the future while the delete is parked can
neither strand the handle nor release the lock early (a `detach_with_teardown`
waiting on that lock reads the stranded tally only after the delete settled).
It returns `Error::AccountNotAttached` when the delete is confirmed, since the
consumer is told the call failed and will never hold the handle, and
`Error::PushTeardownUnconfirmed { known: 1 }` when it is not (refused, timed
out after `detach_timeout`, or panicked): the subscription may still be
delivering and the caller has no handle, which matters more than the provider's
last error. That is the path of an answer that arrived within the call's wait;
one that arrives after it is deleted by the ask itself (see "Engine push
asks" in [push.md](push.md)), and the call has already answered `Error::AccountNotAttached` when the
account was detaching by then. It also checks the token after taking the
reopen lock, so a detach that won the queue creates nothing. A refused reattach install leaves the
replacement's `desired` handles in the `ReattachGuard`, which still owns them
because the registry was only offered clones; they are deleted after every
step that publishes the cutover, so a drop anywhere still deletes them. The carried orphans, which name the previous
connection's handles, are dropped as detach drops stranded records. The
reattach still returns `Ok`: the swap committed, and reporting failure would send
the caller's retry budget after a change that cannot be undone. Pinned by
`a_subscription_registered_after_detachs_take_is_torn_down_not_inherited` and
`a_reattach_commit_after_detachs_take_tears_down_what_it_could_not_register`.

Orphan retries use whichever account instance is current. The cleanup task
tries the replacement that created the handle first. IMAP and JMAP keep
instance-local registries of random handles and accept an unknown handle
without a wire request. Graph webhook handles carry subscription ids, and
their factory-shared leases can reach the current ids after renewal. A delete
can therefore work across instances, and an already-gone row counts as
deleted. Graph EWS subscriptions belong to the push session and its owning
account's release ledger, so unknown EWS handles are accepted without a
delete. Google re-derives the mailbox's watch state. The engine retains an
orphan when a retry returns a teardown error.
Known residue: a drop parked inside `push_subscribe` itself may leave a
provider-side subscription whose handle the engine never received (the account
implementation's cancellation contract).

Pinned by `reopen_drop_points.rs` (a drop before any replacement subscription
existed closes the replacement, a drop rolls back the rows it inserted, a drop
inside the final close of the old account re-issues that close and leaves the
committed rows alone, and a committed reattach owes nothing) and
`detach_orphan_race.rs` (an orphan restored after detach's take is not
inherited by the next attach), with the registry-level check itself pinned in
`push/subscription.rs`. No drop point exists between `open_replacement`
returning and `reattach_account`'s first poll today (the two are one
expression), so that interval is covered structurally, by building the guard
inside the former, rather than by a test that could not reach it.

Accepted gap: a handle whose old-side teardown succeeded before a later
refusal aborted the pass delivers nothing until the retry recreates it on the
replacement (its record stays `torn_down` and `desired`). Resubscribing on
the old account to cover the span was rejected: the abort usually means the
old connection is failing, and a success would mint a handle the retry must
tear down again.

Cursor establishment for newly discovered scopes is staged in memory. After
replacement subscription creation, reattach durably persists only the fresh
`Ready` cursors it created without a walk (`Established::insert_owed`) - a
scope whose row already existed in the store (persisted by a prior session and
rediscovered by the replacement) is resumed from, never rewritten. A cursor an
inventory or resume walk concluded is NOT written by the reattach: it becomes
durable when the consumer acknowledges the walk's terminal page, as on attach
and scoped recovery. Writing it at the cutover let a process exit before that
acknowledgement leave a stored cursor the next attach adopted as `Ready`, past
a baseline the consumer never committed - an enterprise user would silently
miss the unacknowledged part of the folder. The walk itself runs after the
cutover (see "Topology markers" ([rebaseline.md](rebaseline.md))), so its scope is cursorless when reattach
returns. Pinned by
`a_reattach_leaves_a_walked_cursor_to_the_consumers_acknowledgement`.

A provider deletion or a quarantine retires a scope without the reopen lock a
reattach holds, so the cutover admits each staged cursor under the live
registry's write lock (`CursorRegistry::replace_topology_admitting`): a scope
the reattach CARRIED from the live registry keeps the live cursor only while
there still is one (the staged copy is never reinstalled, so a retirement that
deleted the live cursor after the copy is not undone), and a scope it
ESTABLISHED keeps its staged cursor only while its lifecycle epoch is the one
read before its establishment. `retire_deleted_scope` bumps the epoch before
its delete takes that lock, so the check either sees the retirement or the
delete runs after the install and removes it. The same closure collects the
commit's `admitted` set: an established scope it keeps whose staged cursor is
not displaced by a live one. The insert loop skips a scope whose epoch already
moved, and the commit deletes every row the attempt owns outside `admitted`,
on a drop as on the ordinary path; the writer marks such a row refused before
deleting and owes its change-lane purge mark, so a failed delete leaves a row
nothing promotes and no read (a claiming one included) is handed, until the
settle of the next read or write of the lane deletes it. Both establishment reads sample the fence
before checking the epoch (the first one rechecks the epoch after reading its
fence), so neither walks under a deletion's fence. Pinned by
`a_scope_retired_during_a_reattach_is_not_installed_or_persisted`,
`a_reattach_commit_deletes_only_its_own_unadmitted_rows` and
`a_refused_row_survives_its_commit_unpromoted_and_unread`. A retirement
landing while the insert is queued or in the store write leaves no resumable
row: the row is born with its purge mark, and the commit's epoch check refuses
to pardon it. A live `PersistEstablished` carries an `EstablishedStamp` (its
walk fence and its caller's baseline lifecycle epoch), which the writer checks
before its purge settle and again at the store write, reading the epoch after
the fence, so one queued behind a
retirement is refused `Superseded` and writes nothing (pinned by
`a_persist_queued_behind_a_retirement_is_refused`). An acknowledgement whose
claim lookup runs after the retirement is fenced there too. For an
engine-observed provider deletion, the store orders a live write against the
ingress retirement. A write that commits first is masked by the retirement,
and an older generation cannot write a position after it. The registry also
suppresses local bookkeeping for a write that committed before retirement
and replied afterwards. If the process exits before either the invalidation
or its fallback mark is durable, the next attachment may find the old row.
That is an accepted limit of the current lifecycle feed, which delivers a
deletion with no replay position to withhold: a restart is decided again
only if the provider rejects the old row again, and a deleted scope's rows
stay orphaned until a scope of the same id is discovered and resumes from
them (see `SyncControl::retire_at_ingress`). No engine-side identity check is
added on resume: the cursor carries the only identity a provider exposes
(IMAP's UIDVALIDITY changes for a recreated mailbox, JMAP, Graph and Gmail
never reuse a folder id, and a DAV server rejects a sync token it did not
issue for the collection), so a recreated scope's resume from the orphaned
row is rejected and restarted, and a lost restart is decided again the same
way. A plain deletion request from a consumer-built reader still depends on
delivery to the supervisor. The establishment rejects a stale caller epoch
even when the retirement has yet to raise the fence and took no pending mark.
It also declines fresh live persistence while a deletion is pending, so a
folder already known to be deleted cannot acquire a fresh durable cursor.
Pinned by `an_unmarked_retirement_invalidates_the_establishments_baseline_epoch`
and `a_live_establishment_of_a_scope_whose_deletion_is_pending_writes_nothing`.
Without a durable ingress ordering point, a consumer-built deletion can still
race a write already inside the store and leave an unmarked row if the
process exits before the queued purge.

An aborted swap (store failure or old-handle teardown
failure) compensates by deleting exactly those freshly created rows, so a
replacement that is later closed cannot leave durable cursor state for a
topology the engine never installed, and the abort path can never destroy or
overwrite a preexisting row. Vanished-scope rows are deleted only after the
cutover is committed: the old account's ack writer persists checkpoints
concurrently with a reopen (nothing serializes it against one), so a
pre-cutover delete would need a snapshot-and-restore that races that writer
and could overwrite a newer acknowledged checkpoint. A failed post-cutover
delete, or a retired stream's late ack re-persisting one, leaks a stale row
that a later rediscovery validly resumes from - a leak, never data loss.
Compensation failure is error-logged because the checkpoint-store trait has
no transaction primitive.

The rule that makes the above safe: **never write what an abort would have to
restore**, and derive the "preexisting versus freshly created" classification
from the SAME store read the action uses. A separate pre-check `get` whose
errors were swallowed would demote a preexisting prior-session row to
"created" on a transient read failure, and the abort path would then delete
it, plus open a TOCTOU between the two reads. `run_establish` derives the origin off its own single read
(`EstablishOrigin`) and answers whether a durable insert is owed from it, so a
store error aborts the reattach before any durable write. Pinned by
`transient_get_failure_cannot_demote_preexisting_cursor_to_created`. Generally:
a classification that feeds a destructive compensation must come from the read
the action uses, and must fail closed on error.

**One writer per account owns every durable mutation.** Reattach does NOT
touch `CheckpointStore` directly: it persists freshly created cursors and rolls
them back through the same `WriterRequest` channel the ack writer serves.
Direct writes raced acknowledged ones, and not hypothetically - `run_establish`
supplies the account publisher to `InventoryFusion`, so a replacement's inventory pass
broadcasts checkpoint-bearing batches BEFORE the cutover, a consumer can
acknowledge one, and the abort path then deleted the row that acknowledgement
had just committed.

Serializing is necessary but not sufficient on its own: a FIFO queue would
order the acknowledged write ahead of an unconditional delete and faithfully
destroy it. The writer therefore tracks which scopes are still PROVISIONAL -
inserted by an uncommitted reattach and not since claimed by an
acknowledgement - and an abort deletes exactly those. That makes the rollback a
conditional delete implemented in the engine's single writer. The order also runs the other way: an
acknowledgement can commit the scope's row BEFORE the insert reaches the
writer. The insert therefore reads the row in its own writer turn, and a row
no attempt owns is kept, left unmarked, and answered `Ok` - the staged cursor
still cuts over in memory, while a restart resumes from the kept
acknowledged position. Overwriting and marking it let an abort delete the
consumer's position. A row an unsettled earlier attempt still owns is
overwritten and taken over. `commit_reattach_inserts` clears the marks past the
last abort point, so a later reattach's abort cannot delete rows belonging to
one that succeeded; it runs after the generation bump because the lifecycle
reader is waiting on that watch and no await belongs between the topology swap
and the bump that publishes it.

The store's attachment fence rejects writes from a displaced writer. Within
one attachment, ownership of provisional rows is ordered by the writer and
its reattach-attempt bookkeeping.

Attach starts the ack writer before cursor discovery and establishment, after
restoring the durable coverage proof order. Its cursor reads, schema reset and
fresh cursor persistence use `WriterHandle`; no attach-time durable mutation
bypasses the writer. Until slot installation `AttachingWriter` retains the
writer task, so setup failure or cancellation transfers it to bounded cleanup. Registrations
remain unpublished until discovery and establishment succeed. Deferred inventory
captures the current coverage fence after any schema reset, since the writer's
reset advances that fence even when no producer has started.

`engine/establish.rs::establishment` owns the common stored-versus-fresh cursor
decision, resume-hook classification, initial establishment and fresh-envelope
validation. Attach defers inventory until subscription; recovery and reattach
run fusion inline under the caller's captured fence. Writer resume reads retain
reattach attempt ownership. Only freshly created Ready cursors need a new
durable write; a walk's cursor is made durable by the consumer's
acknowledgement. An unreadable stored row resets the whole account only during attach
preflight; a replacement preserves it because it can still abort while the live
account acknowledges newer work. `engine_errors::classify_envelope` uses explicit
fresh or stored provenance: fresh invalid envelopes are scoped terminal account
contract failures, while stored invalid envelopes retain schema recovery. An
enterprise user must not lose healthy checkpoints to repair a faulty producer.

The same boundary covers recovery. `RecoveryContext` holds a `WriterHandle`,
not `Arc<DynCheckpointStore>`. Scope restart, disable, schema reset, established
cursor persistence, vanished-scope cleanup, and reattach compensation are all
writer requests. A reset first retires the scope's live publications, folds
their degraded debt into the writer-owned ledger, persists that ledger, and
then deletes the rows.

Retiring the publications and extracting their debt is ONE operation under the
ledger lock, taken BEFORE the first store await. Snapshotting the debt and
retiring afterwards leaves an await window in which a still-draining scope
registers a further publication: the later retirement drops it, its debt was
never in the snapshot the writer persisted, and the coverage obligation is lost
silently. The reset therefore runs the same operation a SECOND time once its
deletes have landed, folding in whatever was published during them.

Each reset pass burns a publication id under the coverage ledger lock, raising
an exclusive acknowledgement fence strictly beyond every earlier fence even
when nothing was minted. Minting and registration share ONE critical section:
an invalidation cannot miss a minted but not yet registered claim and strand
its debt. `register_if_fence` compares the producer's expected scope fence under
that same lock and returns a refused claim without minting or registering.
Refused claims send debt only through `record_refused_debt`; the writer ingests
before persisting and retains reports offered while its initial ledger load
fails, flushing them when a later request loads the ledger successfully.

The backfill runner receives the walk's fence rather than adopting a new one
at partition entry. Completion markers register conditionally too. Inventory
fusion carries `expected_fence` through pages, `Done`, and `put_if` finalization;
checkpoint-less batches check before forwarding. Every checkpoint-bearing
publication uses the same conditional registration, including test fixtures.
A superseded fusion emits a
scoped warning and returns `Invalidated`; establishment returns
`Error::Superseded`, which stops scoped retries and skips that scope during
reattach. `run_establish` receives its caller's fence, captured before awaited
store reads and pacing, and conditionally installs stored and fresh cursors.
Retries retain the same fence. Restart reads after its own reset; schema
recovery reads after the account clear, before re-checking each owed scope's
lifecycle epoch; establish-if-absent reads after its restart reset, before
re-checking the epoch; reattach reads before each scope. Reading the fence
BEFORE the epoch check is what makes it trustworthy: deletion bumps the epoch
before it raises the fence, so a deletion that passes the epoch check raised
its fence after the read and the establishment's installs refuse. The window a
caller cannot close - a deletion between its own reset and its fence read - is
retired by the deletion's queued `ScopeDeleted`.

Provider deletion uses `retire_deleted_scope`: bump the lifecycle epoch, raise
the scope fence, then delete the registry entry. Multiplexer and listener both
call it deliberately, so queued repairs' late cursors are retired too; every
deletion therefore bumps the epoch twice, and no reader may assume a park that
follows a deletion sees "the deletion's epoch plus one". Lifecycle epochs are
not the registry's `scope_generations` and must not be unified with them:
`CursorRegistry::delete` bumps a drive generation on EVERY registry delete -
restart, disable, account reset - so an obligation keyed to it would be voided
by the very repair that owes it. Only provider deletion and quarantine move an
epoch: `disable_scope` retires the scope through `retire_deleted_scope` too,
because a quarantine must revoke every obligation recorded for the scope before
it (a deferred attach item, a queued establish-if-absent, a parked repair or
schema-reset entry, an establishment about to park for a reader), and each of
those is checked against its recorded epoch under the reopen lock. Re-enabling
reads the epoch afresh (a provider `Created` at dispatch, reattach discovery).
The epoch map holds one entry per scope deleted or quarantined during this
attachment. Pinned by
`a_quarantine_revokes_an_establishment_recorded_before_it`.

A deferred inventory walk's failure is dispatched with its scope and recorded
epoch (`RecoveryContext::attributed`). Under the reopen lock, before any
effect, it is declined once that epoch has moved; the account-restart and
strategy-downgrade paths apply the same check where they take the lock. A
scoped directive naming another scope is never dispatched: the walk's epoch
cannot authorize acting on that scope, so `recover_walk` drops it, and since it
still says the walk failed (and nothing against the walked row) the walked
scope goes to the listener as a `SupersededWalk` carrying the walk's fence,
which establishes it with `Resume` while the fence still holds and `Restart`
once it has moved. An enterprise user whose folder listing failed expects the
folder to fill in, not to stay empty because the server blamed another one.
Pinned by `a_walk_failing_with_a_directive_for_another_scope_resumes_its_own`.
Inline, a scoped establishment acts on `DisableScope` only for its own scope,
and a failure from an attempt whose entry epoch has moved is dropped before
any disable, schema clear or exhaustion warning.

**A condemned row is purged before anything reads it.** A restart's durable
reset (`establish_if_absent`, `restart_scope_admitted`, or one of
`run_establish`'s own resets, reported through `PurgeEvidence`) that fails
does not walk: the condemned row may still be there, and a walk would resume it
or install it as Ready. The failure is recorded on the slot as an owed purge at
the scope's lifecycle epoch, and a `Restart` is parked on the capacity recheck
to retry it (`DeferredScopeRepairs::owe_purge`). Every path that would read
the row consults the record first: no-reset establishment resets instead,
reattach stages a restart for after its cutover instead of resuming, deferred
attach hands the scope to recovery. The record is discharged only by a
committed restart reset of the scope (which also retires its retry wake) or a
committed account clear; deletion or quarantine makes it inert. The restart
paths hold the scope's establishment owner from the absence check through the
reset, so a deferred walk cannot install the row in between.

Every parked `Restart` records the same condemnation, not only a failed reset:
a restart declined by a pause or a capacity miss before any reset ran has
condemned the row just the same. Without the record a replacement's discovery
would resume the row, and the wake would then be declined (when it carries the
retired incarnation) or find the scope registered. With it, reattach stages
the restart for after its cutover. A `Restart` raised on weaker
evidence (a deferred item whose fence moved, which cannot tell a committed
clear from a condemnation) costs one spare reset and re-walk, never a resume.
A restart declined by capacity or a pause writes its record holding the
scope's establishment owner, taken preempting (`condemn_absent`), and parks only
if the scope is still cursorless then: a deferred walk past its record check
either installed before the record (nothing is parked over the live cursor) or
is stopped before installing, and a walk taking the owner afterwards finds the
record. A record left by a walk that installed first is inert while the scope
is registered and is discharged by its next committed restart. Pinned by
`a_declined_restart_condemns_only_under_the_establishment_owner`.
A scope-attributed restart whose scope gained a cursor before the decision
is declined on every path, admitted or declined alike: the verdict's vacancy
stamp, and for a deferred walk the coverage fence it walked under, are checked
at dispatch and again under the owner. An enterprise user whose folder started
syncing again expects it to keep syncing; a provider rejection of a position
the new cursor carried forward reproduces on its own poll, which raises its
own restart. A fence-only loss hands the walk's scope on as a superseded walk.
Pinned by `a_walk_verdict_loses_authority_under_the_owner_when_its_fence_moved`.

Once recovery classifies a restart, it revokes publication authority and
registers a change-lane retirement before awaiting the store. The writer
resolves the same op, persisting it in the ledger if invalidation is still
unconfirmed. A deferred restart keeps the op with its scope lifecycle and
resumes that retirement before establishing. The writer carries a
recorded backfill loss across the restart's scope fence as a backfill purge
mark so the user can replay missing mail. A classified restart otherwise
preserves backfill progress. A directive restart (`RestartScope`, a capability
or strategy downgrade's restart) of a cursorless scope that a capacity miss
declines while the account runs makes its condemnation durable before it
parks: under the scope owner and an activity guard it reserves and starts the
same classified retirement its admitted path would, so only the walk waits,
and a detach before the wake leaves the op to the ledger instead of handing
the next attachment the rejected row. An op the slot already holds at that
epoch is reused, never minted twice; `restart_scope_admitted` reuses it too
for a scope still cursorless. A pause-declined directive restart records a
durable restart intent while leaving the checkpoint and lane authority intact.
A successor turns the intent into the same classified change retirement after
the attach schema preflight, before resuming any row or adopting a saved receipt.
It also replays intents for scopes omitted by discovery, since those scopes
can return during the attachment. A confirmed change purge or deletion, or a
committed account clear, discharges the intent. An enterprise user expects a
paused account to keep its saved position until sync runs again, and expects
sync to rebuild from a fresh position once the server rejects the saved one.
The establishment family (`ScopeCreated`, discovery revalidation,
recorded obligations) keeps the memory-only record on purpose: it classifies
the row before resetting, an unreadable row being the evidence an account
schema reset needs, and losing that record at detach is the same as the folder
having been created while detached. Pinned by
`a_capacity_declined_restart_retires_the_row_before_it_parks`.

`reset_scope_for_disable` also cleans up scopes that vanished from a
reattach's discovery without being proven absent (an `Unknown` omission); a
scope the cutover proves absent has both lanes retired instead (see
"Topology markers" ([rebaseline.md](rebaseline.md))). A surviving row is valid to resume, so disable owes no
change-lane mark. Like restart, it carries a recorded backfill loss as a
backfill purge mark when its scope fence makes the discard request stale.
Pinned by
`a_failed_restart_reset_walks_nothing_and_the_purge_stays_owed`,
`a_purge_record_is_owed_only_at_its_epoch_and_until_discharged`,
`a_reattach_honours_a_restart_parked_before_any_reset_ran`,
`a_refused_restart_delete_keeps_the_condemned_cursor_unresumable_across_a_detach`,
`a_restart_refused_by_an_unloaded_ledger_latches_its_condemnation` and
`a_restart_whose_mark_release_is_refused_reports_failure`.

A restart refused while the debt ledger is unavailable still fences the
scope's publications before answering. A late acknowledgement from the
condemned walk cannot restore its cursor once the store recovers. Retired
publication debt and any backfill purge owed for a recorded loss are held
by the writer until it can merge them into the ledger. Pinned by
`a_restart_refused_by_an_unloaded_ledger_fences_its_walk`.

`reset_scope_for_restart` and `reset_scope_for_disable` preserve backfill;
`reset_scope_for_deletion` deletes it. `reset_account_for_schema_recovery`
clears every change cursor and backfill row of the account, including completion
markers for undiscovered or unregistered scopes. Surviving markers would
suppress the inventory walk that migrates object ids.

Schema recovery registers activity before revocation. It raises the account
fence, snapshots registered scopes and their lifecycle epochs into an owed map,
seeds that map with a cursorless triggering scope when present, then deletes
registered cursors to revoke live drives. The writer invalidates all scoped
publications and folds their debt into its existing ledger, atomically clears
account checkpoints with that ledger (staged without barrier resume positions
or owed deletion purges of either lane, and committed only if the clear
succeeds), then
invalidates again and persists any
second-pass debt. A failed clear still attempts a ledger write so first-pass
debt survives; a failed second-pass write fails the reset. Provisional reattach
ownership clears only when the transaction commits. Account fences refuse all
pre-reset scoped publications, including foreign receipts; repair claims remain
acknowledgeable. The account reset retries with the bounded reopen backoff.
After success it increments the completed-reset generation and re-establishes
owed scopes whose epochs still match and which remain absent. Exhaustion warns,
pauses with `RetryBudgetExhausted`, and parks the owed map for resume. The
reopen lock serializes this bounded operation.

Deferred inventory items capture fence zero and their lifecycle epoch at attach
(the coverage ledger does not exist yet, so zero is every scope's fence at that
instant). The worker compares that fence when it pops an item and again once
admission is in hand, immediately before opening the stream, since a reset can
commit inside any pause, throttle or admission wait; stale items and
invalidated fusions request `SupersededWalk` with no admission held. This
keeps a queued stale resume cursor, whose first provider call is the likeliest
thing to fail with the same schema error, from triggering another account
clear.

The worker runs several walks at once (`run_deferred_inventory_establishment`
in `engine/attach.rs`): an enterprise user on a large mailbox expects new mail
in Inbox while Archive is still listing. One task polls every in-flight walk,
so detach still has one task to abort, and every wait and recovery of a walk
runs inside that walk's own future: one walk waiting on the reopen lock never
keeps a sibling from observing its preemption and releasing its scope. The
number in flight is `Account::establishment_concurrency` (the provider's
ceiling, from the resource a walk pins), never more than the account's sync
permits less one, so live polls of scopes already established keep a permit.
Ranking waits for the first numbered reader. Among ready items, a scope the
user is viewing (at the item's epoch) starts first, then the provider's
discovery order, which puts the primary Inbox first; in-flight walks are never
preempted for rank. On shutdown nothing new starts and each walk ends at its
own shutdown arms.

Since a sibling's recovery can supersede a scope while its walk runs, a walk's
outcome is read against the fence again once the walk returns (anything but
`Established` under a moved fence is treated as invalidated), and its recovery
carries the reset count and fence it was admitted under
(`RecoveryContext::attributed_fence`): the dispatch declines it, under the
reopen lock, once the scope's fence has moved, and a schema reset sees the
reset count the walk observed, not the current one.

The walk drops its scope's establishment owner before that dispatch takes the
reopen lock, and whatever moves the fence in between need not owe the
cursorless scope: an account schema clear owes only registered, parked and
triggering scopes. A dispatch declined for the fence alone (lifecycle, target
and presence all still hold; `RecoveryContext::superseded` records it) is
therefore followed by the same handoff the walk would have made had the fence
moved before it returned. Every fence-moved handoff is a `SupersededWalk`
request, which under the reopen lock is dropped for a replaced incarnation or
a scope that is registered, re-epoched or pending deletion; yields to a parked
obligation already owning the scope at that epoch for the installed
incarnation (a post-clear `AfterSchemaReset` park must not be replaced by a
`Restart`); joins a pending account clear's owed set (a scope restart run
before that clear would publish a listing the clear then invalidates); and
otherwise runs the `EstablishIfAbsent` `Restart`. A fusion invalidated by an
owed purge alone keeps the plain `Restart`. Pinned by
`a_walk_recovery_declined_by_a_clear_in_its_gap_still_establishes_its_scope`
and `a_superseded_walk_joins_only_a_pending_clear`.

A walk ended by a transient failure (a `Retry` or `Reconcile` plan) is retried
by the worker itself, without limit, after a backoff doubling from two seconds
to five minutes with any provider hint as the floor: the reopen listener only
logs a retry ("caller owns the retry"), so forwarding one left the folder
cursorless for the attachment, and a user who loses the network mid-listing
expects the folder to finish when it returns. The retry re-reads the scope's
durable row under its owner, since the failed attempt may have advanced it: an
inventory position resumes, no row starts fresh, a settled change cursor goes
to the listener as `EstablishIfAbsent { repair: Resume }`, and an unpurgeable
condemned row as a `Restart`. Engine directives and terminal failures still go
to recovery.

Each `EstablishIfAbsent` the worker sends is stamped with the item's
provenance: the incarnation whose observation the item's fence and resume
cursor are. That is the attach's incarnation until the item actually walks,
then the walked one. Admission alone does not refresh it. A replacement
declines the stamp, since its own discovery has staged the scope, so an old
observation cannot order a reset of a scope whose staged walk may already
have been acknowledged. The worker still walks an unparked item under a
replacement; only a capacity park binds the item itself. A stamped obligation
declined by a pause parks until the account runs, bound to its incarnation,
with no capacity recheck of its own (`park_until_run`). It does not replace a
capacity-parked `Restart` of the same scope, epoch and incarnation already
pending, whose recheck then still applies.

`CheckpointStore` remains a published consumer-implemented trait; the store fence
enforces attachment ownership, and the engine routes an attachment's durable
mutations through its single writer. `BackfillCheckpointWriter` is also published, but its `store` field is an
account-owned `BackfillCheckpointTarget`, not a store `Arc`.
`SyncEngine::backfill_checkpoint_writer(account, scope)` is async: in one
writer turn (`WriterRequest::IssueBackfillPermit`) it issues a permit for ONE
consumer backfill attempt on that scope and reads the scope's resume position,
and returns the helper with that position. `persist` sends
`WriterRequest::PersistBackfill` carrying the permit. The writer applies the
checkpoint beside its authoritative in-memory ledger, so the helper cannot
perform a read-modify-write outside writer ordering.

The permit is what a reset revokes. The writer records, when it ADMITS each
operation that deletes a scope's backfill rows (`reset_scope_for_deletion`, a
lost-page discard that actually deletes, the account clear), that permits
issued before it are stale, whatever the store then answers; a later `persist`
on such a permit answers `Error::Superseded` and writes nothing. The attachment fence protects ownership across attachments. Within an
attachment, publication fences act as cutoffs. A bounded discard's two passes
can leave the backfill publication fence where it was across a real delete. A
change-cursor restart deletes no backfill rows and revokes nothing, unless it
carries a recorded backfill loss into a purge mark.

A lost page condemns the rows past it before anything has deleted them, so the
permit is also bound to the scope's undelivered-page watermark, validated the
way a walk validates its resume position. Issue samples the watermark first,
and while the scope holds a current discard request it answers
`Error::Superseded` (retry once the loss is settled) rather than a position
past the lost page. It does not repair the loss itself: an engine walk
publishes concurrently with the writer, and an unbounded discard run from the
permit turn would retire a page registered before either of its fences without
counting it lost, so a page a departing receiver never read would leave no
trace and a walk settled on an unchanged watermark would never rerun. Otherwise
it reads the position and durable lane generation together and issues a permit
for that generation. A watermark that moved by the end of the read answers
`Error::Superseded` instead of the position, and a `persist` under a permit
whose watermark has since moved answers `Error::Superseded` and writes
nothing: a user whose backfill lost a page expects it replayed, not resumed
past. A request `detach` has already sent still refuses the permit: detach
sends copies and the entry stands until the writer settles it. One window
stays open: a loss recorded while a persist's store write is in flight. A
helper
built after a reset for work begun before it is indistinguishable from fresh
work; the method's doc makes that ordering the caller's. A completion partition
the ledger does not permit (`completion_permitted`) is answered
`AckOutcome::Withheld(CompletionRefusal::OpenDebt)` with nothing written: the
marker is what makes the next attach skip the scope, and the
debt it would hide is mail the user is owed. The helper is the published door,
built by `SyncEngine::backfill_checkpoint_writer` or, for a standalone writer,
by `WriterHandle::backfill_checkpoint_writer`.

The helper holds the writer WEAKLY (`WeakWriter`, an `mpsc::WeakSender`). The
writer task exits only when every sender is gone and detach waits for that exit,
so a strong sender in a helper the consumer forgot to drop would cost every
`detach` and `remove_account` its full writer budget against a healthy store,
then an abort forfeiting accepted checkpoints; an enterprise user removing an
account expects it gone at once. A `persist` upgrades for the enqueue only and
drops the strong sender before awaiting the reply. The engine door's helper
also carries the slot's shutdown token, cancelled synchronously when detach
claims the slot, so after that its writes answer `Error::ShuttingDown`; a
write that won the enqueue first is in the ordered queue and served by the
drain. The standalone door's helper answers `ShuttingDown` once every
`WriterHandle` is dropped, so a standalone caller keeps a handle while it uses
the helper. Residue: a `persist` suspended in a capacity wait on a full queue
holds its strong sender until it is polled or dropped. Pinned by
`engine::reattach_tests::a_retained_backfill_helper_does_not_hold_detach_open`
and `a_standalone_backfill_helper_does_not_keep_its_writer_alive`.

Those two doors are the only way to obtain a target: the writer issues it.
There is no bare-store route writing straight at a store under the caller's
own attachment fence: such a door would bypass the writer's lineage
bookkeeping. An
engine-less caller loses nothing it needs: `WriterHandle::spawn` claims the
attachment itself, and its helper settles owed marks and tracks delivery loss
as the engine's does. `loss_baseline` is therefore always present.

A `SyncEngine::reattach` call or an engine-initiated reopen queues behind `Pause` and runs after
resume: pause is a quiescence boundary, not permission to open a
replacement connection in the background. The activity registration that
makes the account non-quiescent is taken BEFORE `factory.open()`, not
after it, so `pause` cannot report quiescence while a replacement
connection is being established; a pause that wins the race against the
registration means nothing was opened at all, and the caller loops back
to the boundary wait without spending a retry attempt.

### Loss attribution and discard settlement

Backfill loss attribution shares the coverage lock with publication retirement
and reset fences. A refused send records loss only if its publication was minted
by this coverage owner and remains above the account, scope and backfill discard
fences. Receiver retirement records loss before releasing that same lock.
A delayed report from a pre-reset publication therefore cannot request deletion
of the replacement walk's resume rows. Resets do not settle outstanding discard
requests: moving the fence makes every earlier request stale, and the writer
refuses it by its stamp wherever it is delivered. Users expect
a refreshed folder's new progress to survive stale delivery notifications.

A successful unbounded backfill discard settles its outstanding loss request
after the second publication retirement pass, before awaiting the final debt
write. A publication lost during that write retains a replay request: enterprise
users expect every missing page to be replayed, including losses during cleanup.
Failed deletes and ceilinged discards leave requests outstanding.

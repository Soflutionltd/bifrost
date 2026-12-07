# SYNCWRITER chain: registry replacement fence and never-wait retirement

Settled design for the two remaining SYNCWRITER items of `notes/todo.md`
section 1 ("A registry replacement under an unchanged drive generation is not
fenced per publication" and "Retirement drains serialize every op on the
writer"). Sparred to consensus with codex session
01a24f97-5846-7391-bd02-5a632477c222. The rootless-restart rewind and the
ingress process-exit limit landed in the first link and are not part of this
document.

Every requirement below is a correctness requirement the spar found; none is
optional polish. Build each link, then verify with a full `brokkr check`.

## Link 1: registry replacement is a fence change (item 1)

Rulings:

1. **Replacement doors.** Public `CursorRegistry::put`, `put_with_generation`
   (hence `Multiplexer::register_cursor` and `fuse_inventory_done`) and an
   install through public `publish_if_generation(Some(cursor), ..)` are
   replacements. Under the registry write lock each advances the scope half
   of `DriveGeneration` (today `ScopeDeleteGeneration`; rename it, since it
   no longer moves only on delete, and fix its docs). Engine-internal
   installs (`put_locked` from a drive publication, `put_if`,
   `put_registered`) do not.
2. **Drive token separate from poll token.** Each drive incarnation gets its
   own drive token, minted with the scope generation; a replacement cancels
   and remints it. The poll token (`scope_cancels`) is NOT cancelled: the poll
   loop retires on it, which would end polling for the scope.
   `with_drive_entry` captures entry, generation, poll token and drive token
   in one registry read and races the drive against both; a drive cut by its
   drive token returns a distinct `Superseded` outcome, and the poll loop and
   push reconciler continue and drive the replacement.
3. **Poll ownership survives a replacement.** `retire_stale_scope_token`
   compares the poll task's saved `DriveGeneration` with the current one, so
   it would cancel the poll task after an ordinary replacement. Give poll
   ownership an identity that survives a cursor replacement but still
   distinguishes a topology cutover and a scope reincarnation (delete plus
   reinsert).
4. **Parking and server holds are untouched** by a replacement: a parked
   scope stays parked (existing test in `cursor/mod.rs`), and
   `retry_not_before` stays.
5. **Post-drive park race.** If `park_scope_for_drive` loses to a replacement
   after the drive returned, the poll loop continues instead of returning
   `PollExit::Park`, but only if the poll still owns a live scope (a cursor
   can be present after a delete and reinsert).
6. **Drive directives consume the failed entry conditionally.**
   `Stamp::for_drive` carries the `DriveGeneration`. The restart a drive
   directive asks for is taken by a conditional registry mutation (compare
   generation and delete, under the write lock). `restart_scope_admitted`
   announces and starts the purge only when it wins. Outlook yardstick: the
   verdict was about the old cursor; a replacement that wins first is tried,
   and if the provider rejects it too, that drive raises its own directive.
7. **No window between the conditional delete and the retirement.** The
   winning conditional mutation reserves the change-lane retirement before
   it releases the registry lock (hand a local gate to `LaneRetirements`
   without reopening admission); announce and start the attempt after the
   cut.
8. **Replacement refused while the lane retires.** A replacement door holds
   a retirement admission guard through the actual install (not a revision
   snapshot taken first) and drops the install while a change-lane
   retirement is pending OR owed (link 2 finishes ops whose fallback mark is
   durable; the predicate must still see the owed mark). Keep that predicate
   distinct from the admission a writer read uses to settle an owed mark.
   `register_cursor` and `fuse_inventory_done` report the refusal (today
   `fuse_inventory_done` answers `Ok(())` after the install call). For
   `publish_if_generation` with an install, check the gate before invoking
   the callback.

Tests: a drive parked in scheduler admission across `register_cursor`
installs nothing, publishes no status, and the next drive runs from the
replacement; a stalled provider stream is cut by the replacement; a restart
directive that loses to a replacement deletes nothing; a replacement during
an outstanding restart retirement is refused. Audit each for bite.

Reference: `reference/sync.md` around the live-drive lane authority text
("a replacement landing later is not yet fenced per publication") and the
public install doors list; record the ordering rule for any new
classified-restart ingress.

## Link 2: the writer never awaits `invalidate_scope` (item 4)

Why only this call: a store write whose reply is abandoned can land after
later writer writes (a timed-out `apply_transition` landing after a newer
position rewinds the row), so a general store deadline is unsafe.
`invalidate_scope` alone is ordered by its op in the store, so its late
landing is safe. `retire_current` and checkpoint and ledger writes stay
awaited; a hang in the account-wide ledger calls is not isolatable and is
out of scope.

Rulings:

1. **One tracked attempt per (scope, lane) footprint.** `LaneRetirements`
   owns attempts keyed by the `(scope, lane)` pairs of an op. Ingress, the
   drain, the timed retry and `settle_purge` for an owed op all join an
   attempt covering their pair; a request reserves only pairs still owed,
   unconfirmed and outside any existing attempt for the op. The reservation
   is taken under the registry lock at post, before the notify.
2. **The writer never awaits it.** Drain takes the landed path for confirmed
   pairs and the owe fallback (durable mark, op finished) for unconfirmed
   ones. `settle_purge` with an owed op whose attempt is outstanding answers
   `LaneRetirementPending` (transient, as today) and starts an attempt if
   none covers the pair.
3. **Level-triggered completion with its own retry owner.** Success records
   confirmation per lane, max op per lane, even after `finish`. Owed work
   (reconstructed from the loaded ledger too) stays in an owed set with
   backoff until a ledger write settling the confirmation is durable; the
   writer timer arms from `has_work() || owed`. A confirmation after the owe
   posts the writer, which settles with a ledger write and no second
   invalidation. Clear a pair's owed state only after its settlement is
   durable. Keep the account-clear behaviour that retains op-ordered
   retirement marks: the store's highest applied op cannot protect a fresh
   row from the first landing of an older op that never applied.
4. **A deferred restart resumes its original op.** Today
   `retire_for_classified_restart` posts an op, then a read refused
   `LaneRetirementPending` defers the purge, and the retry through
   `purge_for_restart` posts a NEW op. Carry the op in the deferred
   obligation (or make the retirement owner complete that phase and wake
   establishment): a transient read refusal never mints a second
   retirement.
5. **Acknowledgements.** While the retirement is outstanding, an ack or read
   on the lane gets the transient refusal; once settled, a receipt of the
   retired lane generation gets the existing terminal answers through the
   generation check. A write that committed before retirement and replied
   after keeps its existing guarantee.
6. **Lifetime.** Attempt handles live in `LaneRetirements`; a writer-owned
   guard (runs on return, cancellation and unwind) seals attempt admission
   under the same lock that registers handles and aborts every handle; a
   handle arriving after the seal is aborted on arrival. Tasks hold the
   store weakly, as `retire_at_ingress` does. An `AttachmentFenced` reply
   marks the control and wakes an idle writer so it stands down.
7. **Close.** The close drain persists owed marks for unconfirmed pairs and
   settles confirmations already available; it awaits no invalidation.

Tests: two ops, one whose invalidation never answers: the other op settles
and a queued request is served (non-uniform inputs, so ordering cannot pass
it by accident); a late success after the owe settles the mark without a
second invalidation; a deferred restart retry reuses its op; teardown aborts
an in-flight attempt. Audit each for bite.

Reference: `reference/sync.md` lane-retirement section (the drain and timed
retry text) and the writer drain at detach.

## Link 3: green agent

Loop `brokkr fmt` and the full `brokkr check` until green, close the two
todo entries (delete them; known limits go to code comments and reference),
delete this document, and commit with a pathspec.

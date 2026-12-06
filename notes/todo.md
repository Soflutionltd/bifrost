# TODO

## What belongs here, and what does not

This file holds OPEN work: defects to fix, decisions the repository owner
has not made, and ruled work that has not landed. Nothing else.

- **A completed item is DELETED**, never annotated DONE or CLOSED. Its
  "what" is in the code and `reference/`; its "why" is in git history.
- **A known limit, an accepted non-defect, a deliberate trade, a coverage
  boundary, or a "do not re-file this" marker does NOT go here.** It goes
  to an inline comment at the code it describes - the function, constant,
  match arm or test whose behaviour it explains - written so the next
  reader of that code understands the limit, why it is accepted, and what
  would change it. Where a consumer relies on it, it is also stated in the
  crate's `reference/` doc. A bullet in this file is invisible from the
  code, and every past close-out has had to move such bullets there by
  hand; put them there directly.
- **A rejected proposal gets the same treatment**: a comment at the code
  the proposal would have changed, stating the ruling and its condition
  for re-raising. Code comments never cite `notes/` paths.
- Verify every item against the code before working it. This file has no
  truth guarantee; `reference/` and passing tests are authoritative and a
  finding that contradicts them loses. Fix only what is named and
  confirmed; breaking, renaming or moving published API is fine, but a
  change that removes a capability entirely stops and asks the owner,
  whatever the argument. A shared-crate change (`types`,
  `net`, `sasl`, `sync`) is verified with the full-workspace `brokkr
  check`, never `-p`.
- An existing test you must modify is a red flag; justify it explicitly.

The order below is a priority triage of the findings taken at face value,
not verified against the code. Verification happens when an item is worked.

## Rulings, 2026-12-06: nothing below waits on the owner

The owner has ruled that **no entry in this file needs an owner decision**.
Wherever an entry below says "needs a ruling", "ruling wanted", "decide",
"the owner's call" or "unbuilt unless the consumer wants it", read it as
**build it**. Settle each open behaviour question with the AGENTS.md
yardstick (what an enterprise Outlook user would expect), and record the
choice and its reason at the code and in the crate's `reference/` doc. Where
an entry carries a "Recommendation (yardstick, not a ruling)", that
recommendation is now the ruling. Verify every entry against the code
before working it, as always.

Specific rulings:

- **Low-level public doors that bypass lineage bookkeeping, and standalone
  `InventoryFusion` walks:** narrow them. `InventoryFusion::run`,
  `run_with_broadcast` and `run_resume_with_broadcast`, plus
  `drive_changes_stream`, become `pub(crate)`. The engine calls all of them
  internally and always passes a control and holds the establishment owner.
  `BackfillCheckpointTarget::direct` is narrowed too, or deleted if nothing
  in the workspace uses it. Removing these consumer doors is approved: the
  owner is fine with dropping a published door the engine does not need.
- **`CheckpointStore` contract changes are worth building.** The
  aborted-writer fence (section 1), the late-ack revision fence (section 1)
  and the deletion tombstone (the detach-loss entries) are one design: the
  store refuses a write that is no longer current. Build them as one change,
  not three. Breaking downstream `CheckpointStore` implementations is fine
  before 1.0. These touch teardown, ordering and lifetimes, so a cold review
  is mandatory.
- **Graph scheduled-send cancel:** still deferred. If no provider-backed
  abort turns up, withdrawing cancel is a capability removal and goes back
  to the owner.
- **Entries blocked on a live probe (section 2, the Gmail `internalDate` and
  `draft_send` Date checks):** still blocked until those probes can run.

## Owner leanings, 2026-12-04 (now rulings)

These began as leanings and the 2026-12-06 ruling above makes them binding.
Re-verify each item against the code as usual.

- **BUG-743:** skipped, still open.
- **JMAP `draft_send` declined Sent copy:** deferred.
- **Graph scheduled-send cancel/reschedule (and BUG-262):** deferred.

## 1. Priority

Items that leak something or report success for something that did not
happen, plus one surface gap that matters if the consumer relies on it.

- **Automatic account replacement has no general consumer notification.**
  `crates/sync/src/engine/reattach/transaction.rs` advances the account
  generation watch for internal workers on every committed replacement.
  `AccountControl::CapabilitiesChanged` only fires when capabilities differ.
  A consumer that keeps a folder open through automatic recovery therefore
  has no general cutover signal on which to reconsider its view against the
  replacement topology. The next explicit view update still takes effect.
  Decide separately whether to expose replacement to consumers and what
  topology information should accompany it.
- **An aborted ack writer's store work can outlive its future.**
  `crates/sync/src/engine/teardown.rs`, `crates/sync/src/cursor/store.rs`.
  Detach and failed attach now join an aborted writer before releasing the id,
  so an engine-owned store call is dropped before a successor attaches. A
  `CheckpointStore` that hands its write to work it does not await
  (`spawn_blocking`, a background queue) can still land it afterwards, into the
  successor's state. Closing that needs a fence the store checks where the
  write takes effect (an attachment epoch passed with each write), which is a
  `CheckpointStore` contract change. Also unhermetic to test: the detach-side
  join has no bite test, because its window only opens for a poll that blocks
  synchronously on another thread.
- **Proposal: let a prior attachment's late change ack become durable again
  (needs a ruling).** The writer now withholds every position a prior
  attachment's receipt names (`Withheld(Unvouchable)`), because nothing orders
  it against what the fresh attachment made durable since and a snapshot cursor
  can return to an earlier cursor's exact bytes. Cost: a late ack that would
  have been the newest position is lost, so a snapshot-diff provider (CardDAV,
  CalDAV without a sync token, the IMAP known-UID diff) resumes from an older
  stored snapshot than the consumer committed, and an object committed in
  between and deleted since on the server is never reported deleted. That
  window also exists without any replay (a crash before the ack). The design
  that keeps late acks: a durable per-scope revision number every position
  write and every provider deletion advances, carried by the receipt; the
  store accepts a write only at the revision it was minted against, and a late
  ack that moves the stored position fences and restarts live sync from it.
  `CheckpointStore` contract change.

## 2. Blocked on a live probe

Nothing hermetic can settle these.

- **Graph public-folder mail writes over EWS: live Exchange verification.**
  The chain is built and hermetically pinned; these remain unverified and
  need a live EWS-enabled server (behaviour is described in
  `reference/graph.md`):
  - Does `UpdateItem` with `AlwaysOverwrite` and no `ChangeKey` succeed for
    `IsRead`, `Flag` and `Categories` on public-folder items?
  - Does `NeverOverwrite` with the caller's `ChangeKey` enforce the guard for
    these fields, per-user read state included? The versioned bulk flag door
    and the versioned public move stay closed until it does.
  - Does Exchange advance the `ChangeKey` on per-user read-state changes in
    public folders? Poll convergence compares the flag hash alongside it.
  - Cross-content-mailbox `MoveItem`: do source routing headers suffice, and
    does the public-side header pair work in each of public to public, mailbox
    to public and public to mailbox?
  - Is a shared-mailbox key accepted for REST mail also accepted by
    `/users/{key}/translateExchangeIds`?
  - Concurrent category-edit conflict behaviour under `NeverOverwrite`.

- **Google `events_in_range` combines `orderBy=startTime` with
  `showDeleted=true`.** `crates/google/src/account/calendar.rs`. Google's docs
  bless `showDeleted=true` with `singleEvents=true`, and `orderBy=startTime`
  requires `singleEvents=true`, but there are long-standing reports of the live
  API answering 400 "The requested ordering is not available for the particular
  query" for some `showDeleted` + `orderBy` combinations, and cancelled
  instances have no `start` to order by (only `originalStartTime`, which the
  projection substitutes). If Google rejects the combination, every production
  range read fails: top severity if real.
- **Graph directory search: the alias `$select` may cost directory reach.**
  `otherMails` and `proxyAddresses` sit outside the property set
  `User.ReadBasic.All` grants, as do `businessPhones`, `companyName`,
  `jobTitle` and `department`. A tenant holding only basic directory consent
  may now 403 the WHOLE `/users` query where it previously succeeded. It maps
  to `NoPermission` correctly, but a tenant with working directory search can
  lose it. Confirming needs a live ReadBasic-only tenant. If it fires, the fix
  is a select-narrowing retry after the first 403 (narrow all properties
  outside the basic set and re-issue), NOT dropping them from the query, which
  would give every tenant the degraded projection.
- **Graph event delta without `$select` may not return `changeKey`.** Event
  inventory and changes pages no longer send `$select` (Graph documents it as
  unsupported on event delta) and receive Graph's default delta property set.
  If that set omits `changeKey` or `recurrence`, the event fingerprint degrades
  to `Unavailable`.
- **Graph default contacts book syncs through `/me/contacts/delta`.** Discovery
  now emits the default book under its synthetic `contacts` id, and
  `GraphScope::delta_path` maps it to `{prefix}/contacts/delta`. Graph's
  contact delta page documents only `contactFolders/{id}/contacts/delta`; the
  SDK metadata binds `delta` to the contacts collection, but it is unprobed.
  If it 400s, resolve the default folder's real id (for example from a
  child folder's `parentFolderId`) and use the folder path.
- **Graph KQL `category:` may not be exact category membership.**
  `crates/graph/src/account/pim/search.rs`. `SearchFilter::Labeled` is
  `categories/any(c:c eq ...)` on `$filter` but `category:"..."` on `$search`
  (forced by a From/To, attachment-name or raw-KQL sibling). Graph's message
  `$search` property list does not name `category`. Probe a mailbox with
  categories such as "Red", "Dark Red", "red" and a multi-word name, and
  record for `category:"Red"` and `NOT category:"Red"`: exact, false
  positives (phrase or word match), false negatives, or inconclusive (a few
  passing cases do not prove arbitrary names exact). Exact: nothing to do.
  Otherwise the remedies are refusing `Labeled` on the KQL path (removes the
  "from X with category Y" search, so the owner's call) or a superset query
  that drops the label restriction, fetches `categories` and evaluates the
  original tree exactly, counting raw rows against the 1,000-result cap.

## 4. Product and design work

Product, API-shape and error-model work. None is a live defect on its face.
All of it is ruled (see "Rulings, 2026-12-06" above): decide open questions
by the yardstick, then build.

### Recurrence date keys

- **The shared-key change has one unreviewed fix round.** The recurrence
  key rewrite (typed `OccurrenceKey` on the series clock) went through five
  cold-review rounds; round 5's three P2 fixes (Google floating
  `originalStartTime` left absent, JMAP split-off `recurrenceId` marking
  `incomplete`, CalDAV alias check for override-only resources) were landed
  without a sixth round, under the gate's landing pressure. A cold review of
  `crates/types/src/calendar/recurrence_dates.rs`, `crates/caldav/src/ical.rs`
  `block_keys` and the provider `recurrence_id` readers is owed.
- **A zoneless offset start written in UTC leaves its RRULE on the UTC
  clock.** JMAP (`wire_time_zone`) and CalDAV (`ical_time_from_event_time`)
  write a `09:00+01:00` start with no zone in UTC. Recurrence date keys are
  now rekeyed with it, but the rule is not: a `BYDAY=MO` series starting
  Monday `00:30+01:00` becomes Sunday `23:30Z` and the unchanged rule then
  generates Monday `23:30Z`. Needs either the rule's BY parts rekeyed across
  midnight or such a write refused.
- **An EWS exception moved to another zone is keyed on its own clock.**
  `calendar_public.rs` keys `OriginalStart` on the row's `StartTimeZone`
  because `CalendarView` returns no master and no series zone; recorded as an
  accepted limit in `reference/types.md`. Closing it needs the series zone
  from another EWS call (the recurring master's `StartTimeZone`).

### Error model and published surface

- **JMAP `draft_send` cannot honour a declined Sent copy.** The per-call
  `save_to_sent = Some(false)` is a documented provider limit on JMAP
  `draft_send` (the draft is filed anyway; `reference/jmap.md`), because the
  decline means destroying the caller's own Email. Doing it safely needs: the
  existing `$draft` preflight; destroy only when Drafts is the Email's only
  membership, else a path patch removing Drafts and `$draft`; a Drafts role
  that resolves (refuse otherwise); the cleanup as a separate `Email/set`
  after a confirmed submission, guarded by `ifInState` from the preflight and
  recomputed on `stateMismatch`; and a failed cleanup reported without
  steering the caller to `draft_discard`, which destroys the whole Email.
  Decide whether an Outlook user's "don't keep a copy" on a draft send is
  worth that machinery. Found while adding the per-call flag.
- **Graph's scheduled-send handle is unconfirmed, and cancel is a plain
  DELETE.** `send_message` in `crates/graph/src/account/pim/send.rs` mints the
  `ScheduledSendHandle` from the pre-send draft id; `/send` answers an empty
  202, so nothing confirms that id still addresses the deferred message, and
  `cancel_scheduled_send` reports success on any successful message `DELETE`
  without checking the item is still queued (it may already be delivered and
  filed, in which case the DELETE removes a Sent item or 404s). Explicitly
  scheduled `draft_send` returns the same kind of unconfirmed id. MS-OXOMSG
  defines `RopAbortSubmit` to abort a still-queued message. Graph's message
  DELETE documents no corresponding precondition, and a GET before DELETE
  can race delivery. Find a provider-backed abort and usable queue identity,
  or get an owner ruling on withdrawing the cancellation capability. A
  post-send GET could establish addressability at one instant and would
  still leave queue membership unconfirmed. Found by the cold review of the
  typed receipt id.
- **A JMAP no-Sent-copy schedule is cancel-only, and nothing says so before
  it is queued.** With `save_to_sent = Some(false)`, RFC 8621 s7.5 runs
  `onSuccessDestroyEmail` when the submission is created, so the schedule
  has no Email to resubmit; `reschedule_send` now refuses it
  `Unsupported(RescheduleSend)` / `RequestShape` scoped to the submission
  (still queued, still cancellable) instead of a false `NotFound`. Residual:
  an Outlook user expects to move the send time without keeping a Sent copy.
  Delivering both needs a durable owner of the scheduled payload (exact MIME,
  account, identity, envelope) until the schedule resolves - a consumer-owned
  store or a server-side holding mailbox somebody durably cleans up - so a
  reschedule can prepare a replacement Email before cancelling, and recover a
  confirmed cancel followed by a refused or uncertain replacement. Short of
  that, a caller has no way to learn before enqueueing that such a schedule
  will be cancel-only. Spar-settled 2026-12-06 (JSUBMIT).
- **JMAP plan derivation has no non-gating role for an unproven staging
  create beside a refused send.** `failed_submission`
  (`crates/jmap/src/sync/pim/submission.rs`) keeps an unanswered,
  contradicted or undecodable Email create beside a proven submission refusal
  only as a support-only diagnostic, because `PartialCommit` plan derivation
  (`crates/types/src/error/partial.rs`) gates replay on every uncertain,
  effect-bearing sibling with a Reconcile recovery before it reads
  `StepReplay`, which would turn a retryable refusal into a wait on a target
  nobody can name. Recording it properly needs an explicit residual role for
  auxiliary uncertain steps, and the committed-step loop only feeds
  `Blocking` steps into the plan, so an uncompensated `Repeatable` create
  (the unidentified one now recorded) never reaches `plan.residual` either.
  Needs the error-model owner.
- **An acknowledged JMAP scheduled send with no submission id drops its
  staging record.** In `send_message` and `draft_send` the receipt id is
  built (and an unidentified submission returned as `acknowledged_send_error`)
  before the implicit `Email/set` outcome becomes a receipt, so a refused or
  unconfirmed Sent move on that path names the Email nowhere. The cancel
  handle is already lost there; the Email reference need not be.
- **JMAP `draft_discard` destroys whatever Email the handle names.**
  `pim::draft_discard` (`crates/jmap/src/sync/pim/drafts.rs`) runs an
  unconditional `Email/set destroy`: no `$draft` check, no check for a pending
  submission that still references the Email, no `ifInState`. A stale draft
  handle to a message since sent or filed deletes it; a scheduled send's
  draft discarded while pending removes the Email a reschedule needs. The
  spar on JSUBMIT settled the guard shape (correlated read, require
  `$draft`, refuse when Submission is available and the pending-submission
  query fails or finds one, destroy `ifInState` that read) but it was not
  built there, because the staging record names a message id rather than a
  `DraftHandle` and so does not steer consumers to this door.

### Engine behaviour

- **A cursorless scope can hold a bounded push slot a healthy sibling
  wanted, and nothing re-admits push between reopens.** Reattach asks push for
  every discovered intent scope, including one its establishment skipped
  (`crates/sync/src/engine/reattach/transaction.rs`, the RECREATE / RETRY
  asks), because withdrawing it would lose push for good on establishment
  paths that never call `push_restore_scope`. Under IMAP's IDLE budget that
  scope can take the slot a later healthy scope needed, which then polls.
  Separately, a refused or vanished intent scope, and coverage a degraded
  restart attempt left owed, is asked again only by a reopen: a scope that returns, or a provider that stops refusing, during a
  steady attachment gets no new admission. Both need an engine-side
  admission trigger (a fresh definitive refusal as an eligibility rule, and a
  route back into admission when access returns), distinct from the deferral
  evidence of a reader, purge or capacity wait.
- **A long push hold can still pause the account before the degraded
  restart attempt runs.** `restart_account`'s final attempt commits with push
  polled when only the recreate ask fails (`RecreateFault::Degrade` in
  `crates/sync/src/engine/reattach/transaction.rs`), but a recreate `Err`
  carrying a throttle hold longer than `RepairPacing`'s remaining wait
  allowance (or several shorter ones) ends the restart with
  `WaitBudgetExhausted` and pauses `RetryBudgetExhausted` before that attempt
  is reached. Whether a push-only hold should count against the account
  repair allowance at all is a pacing ruling. Reported by the spar on the
  degraded-restart change.
- **A queued push, deferred-walk or campaign `DisableScope` can still
  quarantine a cursor restored since.** Poll and push-reconciler drives now stamp
  `Stamp::Scope` (scope incarnation and epoch, `reference/sync.md`), so their
  directives are fenced; three producers are not. (1) The push lane
  (`crates/sync/src/push/supervisor.rs`) has no unit-attempt identity, and
  sampling at receipt is too late: IMAP's NOTIFY path validates a batch of
  refusals and yields them one at a time, so a restore between two yields
  would hand the second refusal the replacement's identity. Declining a stale
  push refusal is also not enough by itself: the provider-side exclusion
  stays (IMAP `push_restore_scope` clears only a withdrawn folder), so the
  cursor survives with the folder silently out of push. A fix needs the
  provider to attribute the unit outcome to the subscription attempt, plus a
  rule for that exclusion's lifetime. (2) The deferred inventory worker
  carries scope and epoch only (`RecoveryContext::attributed`); a cursorless
  attribution cannot be validated under the reopen lock because a walk
  installs under the establishment owner, and "cursorless at epoch E" has an
  ABA (install, then a restart that deletes and parks) that only the delete
  generation could fence. (3) Campaign and read-back directives stay
  account-stamped: a campaign acts on object ids and learns the scope only by
  classifying the outcome, so it never drove the named cursor, and a registry
  snapshot at admission would decline a revocation observed against a cursor
  restored after admission (the reason is at the stamp in
  `crates/sync/src/engine/bulk.rs`). A queued campaign `ScopeRevoked`
  (`DisableScope`) can therefore still quarantine a cursor restored since
  within one generation; a fix needs the provider to attribute the outcome to
  the folder state it acted on. Direct-call advice raises only `RestartScope`,
  so it cannot quarantine, but a stale one can still reset a cursor restarted
  since within one generation. Neighbour of
  the section 5 entry on consumer-injected terminations lacking incarnation
  attribution.
- **A provider deletion that never reaches the writer before detach loses
  its durable purge.** The lifecycle reader's `ScopeDeleted` send
  (`crates/sync/src/multiplexer/lifecycle.rs`, `delete_scopes`) is cancelled
  only when the multiplexer exits at detach or shutdown (a reattach never
  aborts a transition in progress), and refused only once the listener's queue
  has closed; a deletion queued but not yet dispatched when the listener stops
  is lost the same way. The scope was retired in memory, but the two-lane purge
  `handle_deletion` would have handed the writer never happened, so a folder
  recreated under the same id before the next attach is established over its
  surviving backfill completion marker and can skip its cold-start walk. An
  in-memory debt in `PendingDeletions` settles nothing here, since the
  listener and the writer are stopping. Two fix shapes, not exclusive:
  a bounded detach drain that keeps unhandled deletion intent outside the
  supervisor queue and submits its purges through the teardown-owned writer
  (as detach already drains outstanding backfill discards,
  `crates/sync/src/engine/mod.rs`), covering a responsive store; or a durable
  tombstone through a new `CheckpointStore` method for process loss, which
  still leaves a window between the in-memory mark and the durable write.
  Shares its consequence with "A deletion purge is lost at detach when the
  store refuses every write", whose failure point differs: there the writer
  received the purge and could not record or complete it.

### New capability

- **JMAP `draft_send` does not apply an origination instant.** It no longer
  refuses one (an outbox's queued draft must not become unsendable over
  metadata); the stored Email goes out with whatever Date it holds, as
  Graph's does. Honouring the instant needs a replacement Email, and the
  JSUBMIT spar (2026-12-06) set what a correct one requires: an
  attempt-specific claim on the source (claim marker plus `$draft` cleared in
  one guarded update) taken on every `draft_send` path, signed and unsigned,
  so a direct send cannot race a replacement; the replacement staged outside
  the draft lifecycle with a fresh Message-ID (RFC 8621 s4.8 lets import
  reject a duplicate) and its returned `blobId` verified before submitting,
  so import and submission are separate requests; retirement and restoration
  of the source each guarded by a read proving the claim is still this
  attempt's; a dedicated original-retirement receipt outcome
  (`DraftDiscardFailure` steers to `draft_discard`, which a claimed source
  must refuse); and restart recovery. A shared keyword gives durable linkage
  between source and staging, but not submission evidence: after a dropped
  call it cannot tell a crash before dispatch from an accepted submission
  whose answer was lost, so the recovery contract has to carry that
  ambiguity to the consumer.
- **Gmail Sent view may show the server's clock, not the `Date`.** Gmail
  hydration maps `Message::date` from `internalDate`
  (`crates/google/src/account/pim/hydrate.rs`), while IMAP reads the `Date`
  header and JMAP prefers `sentAt`. A Gmail send stamped with an earlier
  `origination_date` therefore carries it on the wire but may list at the
  submission time in the user's own Sent folder. Needs a live check of what
  `internalDate` holds for a `messages.send` with a supplied `Date`, then a
  decision on which clock `Message::date` means across providers.
- **Gmail `draft_send` and `Date`.** Google drafts are rendered without a
  `Date` and handed to drafts.send as stored. If a live probe shows Gmail
  keeps a missing `Date` missing in the sent copy, `draft_send` could fetch
  the draft and pass replacement `message.raw` stamped with the send time
  in the same drafts.send call.
  **Recommendation (yardstick, not a ruling):** if the probe shows the Date
  stays missing, do it; a sent message without a Date shows wrong or blank in
  recipients' clients. Still blocked on the probe.

- **Graph contact moves are unprobed against Exchange.** `contact_update`
  moves a contact by PATCHing `parentFolderId` alone (Graph has no contact
  `move` action) and verifies the answered parent, so an ignored move is an
  error, never a false success. A live probe should confirm that Exchange
  honours the PATCH, keeps properties bifrost does not project, rejects a
  stale `If-Match` on the move, and whether the id changes. Also unprobed: the
  move and field legs address the contact as `{prefix}/contacts/{id}` in any
  folder, as every Graph contact read and write already does, where Graph
  documents folder-qualified routes for non-default folders.
- **`contact_update` could return the moved contact's id.** Graph and CardDAV
  moves can change the id, which today reaches the consumer only through
  sync. A cross-provider trait change; needs its own ruling.

- **`reference/types.md` says bulk mutation streams are drained; the engine
  drops them.** Its stream-close passage says `UpdateFlags`, `BulkMove` and
  `BulkDestroy` streams "drain provider outcomes" on cancellation, but
  `run_bulk_pipeline` (`crates/sync/src/engine/bulk.rs`) breaks out of its
  `select!` on `slot.shutdown` and drops the provider stream. One of the two
  is wrong; the Graph lane now loses only in-flight verdicts either way.
  Found while working the Graph bulk-drop item.

- **IMAP FETCH rows a consumer claims can still bypass the evidence routes.**
  Surfaced by the IMAP evidence-provenance work (reference/imap.md "Scope
  wakes from data commands"). Three paths: `SelectConsumer`
  (`connection/dispatch/select.rs`) claims every post-boundary FETCH into
  `changed_messages`, so a read or mutation SELECT/EXAMINE that is not a
  changes pass drops another client's UID+FLAGS row (no wake, no flag check);
  `FetchConsumer` (`connection/dispatch/fetch.rs`) discards its buffered rows
  on a tagged refusal or result-limit failure, so a refused hydration or draft
  FETCH loses an out-of-operand row; and on a legacy server (no CONDSTORE,
  QRESYNC or rev2) a SELECT switching A to B without `[CLOSED]` folds A's
  FETCH rows into B's `changed_messages`, which a Basic pass on B announces
  as `Updated` or, for a UID B does not list, turns into a cursor
  invalidation (`basic_updated_change`). Fix shape for the first two: route
  out-of-operand rows to the event sink at the consumer while the command
  context is available.
- **Smaller IMAP evidence gaps (P3).** A synchronizing SELECT literal on a
  server without a guaranteed `[CLOSED]`: a response read while the driver
  waits for `+` is stamped unknown and cannot be recovered at finalize. An
  unpromised `[CLOSED]` recovers earlier FETCH and removal evidence for the
  previous mailbox but not an EXISTS/RECENT count change read before it.
  QRESYNC takes pending flag checks after its SELECT returns, so a check
  recorded between the SELECT's HIGHESTMODSEQ snapshot and the take is spent
  unread; harmless unless the next pass downgrades to Basic on NOMODSEQ.
- **Basic SELECT arrival expunged before the SEARCH invalidates the cursor.**
  A new UID in a Basic SELECT's FETCH rows that is expunged before `UID
  SEARCH ALL` is in neither the baseline nor the live set, so
  `basic_updated_change` (`account/changes.rs`) reads two valid observations
  as a contradiction and forces a rebuild. Found by a cold review of the
  evidence-provenance change.
- **The no-UIDPLUS destroy fallback can expunge another client's message.**
  `UID SEARCH DELETED` then a mailbox-wide `EXPUNGE` (`account/mutate.rs`)
  removes a message another client marked `\Deleted` between the two
  commands; the race is documented in a comment, not closed. Found by a cold
  review of the evidence-provenance change.

## 5. Low priority

- **A bare References entry does not survive an IMAP read-back.** The mime
  renderer writes an entry given without angle brackets (`a@b`) as a bare
  id, but the mime reader only extracts ids inside angle brackets, so the
  entry disappears when the message is read back. Found while working
  BUG-683 (commit 674ef3f7, which made every provider refuse whitespace in
  an entry); unverified beyond that report. Fix shape to decide: bracket
  bare entries on render, or read bare ids.
- **IMAP raw sends transmit `Resent-Bcc` and ARC signatures that copy Bcc.**
  `strip_bcc_header` (`crates/imap/src/account/compose/headers.rs`) drops
  `Bcc` and every `DKIM-Signature` whose `z=` copies a `Bcc` field, but not
  `Resent-Bcc` (RFC 5322 section 3.6.6) nor an `ARC-Message-Signature`
  whose `z=` copies Bcc; removing an AMS also invalidates its ARC set.
  Needs a ruling on whether the blind-recipient guarantee extends to resent
  fields and to ARC sets on raw input.
- **Coalesced acks can make an incomplete baseline durable.** A consumer that
  acknowledges a later change page without committing a walk's earlier pages
  can leave the store holding a cursor past rows it never committed, so the
  next attach adopts that baseline as complete. This affects every walk, not
  only reattach. Needs a ruling on whether an ack covers the pages before it,
  or whether the engine must refuse a later ack until the earlier pages are
  committed.
- **A restart condemnation that never reached a durable ledger is forgotten
  at detach.** A failed restart reset now owes a change-lane purge mark in
  the writer's ledger (`reset_scope` in
  `crates/sync/src/engine/writer/reset.rs`), so a refused delete survives a
  detach. Two cases still live only in the slot's memory
  (`DeferredScopeRepairs` in `crates/sync/src/engine/recovery/parked.rs`):
  a restart whose ledger writes were all refused before the detach (the
  writer's drain flush included), and a `Restart` parked under a pause or
  capacity decline that never ran before the detach. Either hands the next
  attachment the condemned row to resume. The first needs a record outside
  the ledger write path (the deletion tombstone entry). The second cannot
  just send the writer a mark from `condemn_absent`
  (`crates/sync/src/engine/recovery/scoped.rs`): `ScopeCreated` and a bare
  classification-read failure reach the same parked `ScopeRepair::Restart`
  through `establish_if_absent` without condemning anything, and a durable
  mark there deletes, unclassified, a row that may be the evidence an account
  schema reset needs. It needs (a) a classify-before-reset intent carried
  apart from a genuine restart through parking, merging and the reattach
  staging (`StagedWait` in `crates/sync/src/engine/reattach/transaction.rs`);
  (b) a writer condemn operation that owes the change mark AND retires the
  condemned walk's publications (`invalidate_scope`, both passes, debt
  carried) before its first await, on the unloaded path too, or a retained
  receipt of that walk settles the mark and writes the condemned position;
  (c) a `publish_boundary_progress` after that retirement, since a waiting
  `pause` may have no later activity drop to wake it; and (d) withdrawing
  the scope's change lane (only) from the durable snapshot.
- **A restart of a cursorless scope is dropped when an install lands before
  its decision.** A deferred-attach walk can finish installing (fusion's final
  `put_if` checks only the fence) between a `RestartScope` or restart-repair
  `EstablishIfAbsent` being raised and the recovery path deciding under the
  scope's owner. Every entry point then treats the registered scope as done:
  `establish_if_absent`'s first check, `condemn_absent` and the capacity
  branch of `defer_scope_establishment`
  (`crates/sync/src/engine/recovery/scoped.rs`), and the `RestartScope` arm
  (`repair_or_park`) in `crates/sync/src/engine/recovery/dispatch.rs`. The
  installed cursor may descend from the very row the directive rejected, and
  nothing proves a later poll reproduces the failure. (Restarts declined
  after the decision are fenced: their record is written under the owner.)
  The purge record (`owes_purge` at the scope's epoch) cannot double as the
  restart intent: a moved-fence `EstablishIfAbsent { Restart }` and a
  `ScopeCreated` reach the same skip with no authority to reset a registered
  cursor; a capacity park binds its wake to the generation, and a reattach
  carries the registered cursor into the replacement before consulting
  `owes_purge` (`crates/sync/src/engine/reattach/transaction.rs`), so the wake
  is declined and the obligation strands; and a RestartScope's attribution
  proves the walk's lifecycle, not the installed cursor's ancestry. Closing it
  needs (1) restart intent carried from the producer through parking, merging
  and dispatch, with provenance enough to tell the install it must repair from
  a later repair that superseded it, and (2) reattach recognising a carried
  cursor with an outstanding condemnation and keeping that obligation
  actionable after the swap. Also: `restart_scope_admitted`
  (`crates/sync/src/engine/recovery/scoped.rs`) now acts at the attributed
  epoch and rechecks it under the establishment owner, but only for an
  attributed request (a scope-stamped drive, a deferred walk); an
  account-stamped one still reads a fresh epoch before awaiting the owner, so
  a provider retirement landing in between is restarted over.

Narrow edge cases, audits with no known defect, and design work.

- **Low-level public doors can hand the engine a position from outside its
  lineage bookkeeping (needs a ruling: guard or narrow).** The engine's own
  paths cannot reach these (stored resume rows are purged at every lineage
  begin, engine drives carry a control and the registry's cursor, and the
  attached backfill writer's permits are revoked by a begin), but a consumer
  calling the published low-level APIs directly can: (1)
  `InventoryFusion::run_resume_with_broadcast`
  (`crates/sync/src/multiplexer/fusion.rs`) with a resume cursor kept from a
  first G lineage, after G -> H -> G and with the current fence, passes
  `decide_lineage` (it compares generations, not lineage ids) and can publish
  and make durable a second-G receipt for a position that skips G's prefix;
  (2) `drive_changes_stream` (`crates/sync/src/multiplexer/changes.rs`) with
  `control: None` over a delivery gate whose ledger mirrors a lineage sends
  through `publish_acknowledgeable` with no lineage gate and installs its
  output cursor in the registry; (3) `BackfillCheckpointWriter` over
  `BackfillCheckpointTarget::direct` (`crates/sync/src/backfill/checkpoint.rs`)
  writes a completion straight to the store after a begin purged its
  generation's rows, and the next backfill skips the walk. Guarding them means
  a lineage id on resume cursors or a mirror check on every door; narrowing
  them removes a published capability. Reported by a cold review of the
  lineage change (round 7).
- **A live change-cursor write racing a scope retirement can still land
  unmarked.** A provider deletion or quarantine retires a scope in memory
  (epoch bump, then fence raise) before its purge reaches the writer. Reattach
  rows are born condemned (their insert writes the change-lane purge mark,
  only an epoch-checked commit releases it), and a live `PersistEstablished`
  carries an `EstablishedStamp` (walk fence plus lifecycle epoch) the writer
  checks before its settle and at the store write
  (`crates/sync/src/engine/writer/provisional.rs`). Two windows remain, each
  leaving a durable unmarked row the queued purge must delete, kept by a
  process exit in between: a retirement landing while the write (or an
  acknowledgement's, or a commit's pardon) is inside the store, which has no
  durable ordering point under the current retirement ordering; and, for a
  deletion that took no pending mark (one raised through a consumer-built
  `ReopenSender`), a retirement whose epoch bump preceded `run_establish`'s
  epoch sample (`crates/sync/src/engine/establish.rs`) but whose fence raise
  is delayed past the write. A marked deletion no longer opens the second:
  the fresh live establishment declines while the mark is held. The unmarked
  case closes if the callers that own the walk's baseline epoch
  (`establish_if_absent` in `crates/sync/src/engine/recovery/scoped.rs`)
  pass it in instead of `run_establish` sampling its own. Moving the
  retirement's commit point ahead of in-store writes is a separate, unruled
  design.
- **A reattach awaits the replacement's open with no bound and no shutdown
  arm, and its discovery and membership read with no time bound.**
  `open_replacement_admitted` (`crates/sync/src/engine/reattach/transaction.rs`)
  awaits `ctx.factory.open` under the reopen guard. It cannot simply be
  abandoned: the open would then run outside the lock that orders it against
  `remove_account`'s `forget_account`, and a factory may record per-account
  state while it opens (JMAP's refusal history), so a late open could
  repopulate forgotten state, or a late cleanup forget a successor's. It needs
  a factory contract first: an open that can be abandoned, or a publication
  fenced against a forget. The discovery and membership read now end on
  detach's shutdown token, but while the slot stays attached a provider that
  never answers either still holds the serial reopen listener (and every
  queued provider deletion and restart of the account). A time bound needs a
  ruling on a preparation budget, which is how long the engine will block
  other work rather than how long a healthy discovery takes, or preparation
  moved outside the lock with a fenced publication. Not established whether
  each provider's own transport timeouts already bound these calls.
- **Writer waits under the reopen lock that are still unbounded.** A
  reattach's provisional inserts (`crates/sync/src/engine/reattach/transaction.rs`,
  `insert_deadline`), rollback and commit (`reattach/guard.rs`) are bounded by
  the close budget, but every other writer wait under the same lock is not, so
  a stalled checkpoint store still holds the reopen listener, detach's lock
  wait and `restart_account`. (1) `run_establish`'s requests
  (`crates/sync/src/engine/establish.rs`: the claiming read and its verdict
  flush, lineage load and begin, `ReattachConfirm`, `persist_established_at`,
  restart resets), shared with every scoped repair and the discovery
  revalidation. (2) The scoped repairs' own requests
  (`engine/recovery/scoped.rs`: `establish_if_absent`'s read and restart reset,
  quarantine's `Disable`), schema recovery's account reset
  (`engine/recovery/schema.rs`), and `handle_deletion`'s two-lane reset
  (`engine/supervisor.rs`). (3) The post-cutover vanished-scope
  `reset_scope_for_disable` loop (`reattach/transaction.rs`). A timeout on the
  reply is not enough: an enqueued request runs whether or not its caller still
  waits, so each mutating request needs a contract for landing after its caller
  gave up, and moving the wait into a task that keeps the lock only hides the
  stall. For `Disable` that contract must protect a newer incarnation of the
  scope through the whole writer operation, not only at dequeue: it forgets the
  scope's durable backfill lanes, runs two publication invalidation passes, and
  can turn a recorded backfill loss into an owed backfill purge
  (`engine/writer/reset.rs`), none of which FIFO orders against a successor, so
  bounding it needs a conditional cleanup fenced to the retired state. The
  contracts live in `engine/writer/`.
- **Push registration work declares no throttle keys.** `ThrottleWork`
  (`crates/types/src/error/recovery.rs`) has no push-subscribe variant, so
  `SyncEngine::subscribe_push` honours only the account-wide hold and the
  account-wide or budget holds its own account id's push refusals named
  (`PushAskAdmission`, `crates/sync/src/push/subscription.rs`). A budget a
  sibling account recorded that a push registration also consumes (Graph's
  EWS push uses the Graph budget for id translation on primary-mailbox
  scopes; webhook create and renew are unmetered) is not consulted. The fix
  is a `ThrottleWork` variant for push registration, declared per provider,
  read through `declared_keys` at admission. Scope keys are the wrong
  substitute: they describe polling and would refuse a webhook on a
  mailbox-budget hold it never consumes.
- **Two standalone `InventoryFusion` walks of one scope can overwrite each
  other's terminal cursor.** `crates/sync/src/multiplexer/fusion.rs` (`run`,
  `run_with_broadcast`, `run_resume_with_broadcast` take no establishment
  owner). The engine's own callers hold `PendingCoverage::establishment_owner`
  around a walk; a caller building fusions directly over a shared publisher and
  registry can run two concurrently, and when neither begins a lineage (both
  select the current generation) neither moves the fence, so the older walk's
  terminal cursor can land after the newer one's. Predates scope lineages;
  reported by a cold review of the lineage change. Either take the owner
  inside the public entry points or narrow them.

- **`HydratedObjectKind::FlagsOnly` has no carrier for a server version.**
  A flags-only hydration (`crates/jmap/src/sync/hydrate.rs`) cannot return the
  `Email/get` state its flags came from, because the shared
  `bifrost-types::HydratedObjectKind::FlagsOnly` holds only a `FlagSet`. A
  consumer refreshing flags before a caller-versioned flag write must use
  `Metadata` to get a token from the same response. Closing it needs a shared
  version carrier on the flags-only kind in bifrost-types, which every
  provider's hydration then fills.
  Design sparred (2026-12-06): reshape to `FlagsOnly { flags, version:
  ServerVersion }`, `version` being a precondition for exactly the flags
  returned. JMAP: the same `StateAt` its Metadata arm builds from that
  `Email/get`. IMAP: a `ModSeq` only when it provably came with the returned
  FLAGS under usable CONDSTORE, else `Unavailable`. Graph REST: the validator
  `inventory.rs` already extracts from the same body (`@odata.etag`, else the
  changeKey fallback). Gmail and Graph EWS public folders: `Unavailable` (no
  caller-versioned door enforces them). Graph's lenient degrade arms must
  carry `Unavailable` or validate complete flags first. Blocked only on
  ownership: the sync read-back match (`crates/sync/src/mutation/readback.rs`)
  and three sync test constructions must change to the struct variant.
- **IMAP FETCH fold can pair a newer MODSEQ with older FLAGS.**
  `FetchResponse::merge` (`crates/imap/src/types/fetch.rs`) takes `flags` and
  `mod_seq` independently, so a later row carrying MODSEQ without FLAGS yields
  a guard newer than the flags it sits beside. The Metadata fingerprint takes
  that folded MODSEQ today, so a caller passing it to `UID STORE
  (UNCHANGEDSINCE)` can have a write admitted on stale flags. Fix: drop or
  downgrade a MODSEQ not observed with the FLAGS it is paired with.

- **`record_proof` still scans within one bucket** (low, performance). Both
  halves are indexed now (`ProofIndex` for discharge, the target index for
  retention), but a target can still scan its whole bucket (same scope, same
  coordinate kind, same UIDVALIDITY for UIDs), and
  the retention sweep's `PageRange` / `ProviderRegion` arms scan their scope's
  targets. Fine while one scope holds few same-kind proofs; revisit if a
  provider makes one bucket large.
- **A Graph webhook subscribe transaction holds the factory-wide exchange
  across its own network calls.** `create_and_register`
  (`crates/graph/src/account/push/webhook.rs`) holds the one exchange every
  account of a factory shares through every create, recovery PATCH, unowned
  DELETE and rollback of a multi-resource subscribe, and the renewal step
  holds it through its PATCH or recreate. A RECREATE ask the engine abandoned
  keeps running in its owned task, so a slow create for resource X still
  stalls row work for unrelated resources Y. Releases no longer hold it
  across their DELETE. The structural fix is per-resource lifecycle
  ownership (lock the resources a transaction names, in sorted order, or a
  per-row state with waiters), keeping the whole-transaction rollback
  invariant. Cold review of the release change also noted a cost it accepted:
  a subscribe for the SAME resource as an in-flight release now sends its own
  DELETE under the exchange, and if that one stalls it holds the exchange
  although the first release may already have proof the row is gone.
- **Concurrent Graph webhook releases of one row each send a DELETE**
  (low). `WebhookStore::begin_release`
  (`crates/graph/src/account/push/registry.rs`) keeps no claim on an
  in-flight DELETE, so a second `push_unsubscribe`, or `close()`'s walk,
  meeting a row already being deleted sends its own; serially in the walk, a
  slow redundant one spends close budget other rows need. A plain skip-claim
  was tried and refused by cold review: it reported success to the second
  caller for a DELETE that could still fail and left a skipped close nothing
  to retry. A fix needs a shared completion each caller awaits outside the
  exchange, with retry on failure.
- **A failed DELETE of a handle-only webhook id leaves no retry record.**
  `plan_release` (`crates/graph/src/account/push/webhook.rs`) deletes the ids
  a handle names when no row holds them (an orphan of an earlier process).
  A failure is returned to the `push_unsubscribe` caller, but nothing in the
  store records the id, so `close()`'s sweep never retries it. Fix shape: a
  store-side debt list of bare server ids that the close sweep drains.
- **Graph push teardown tests leave three completion boundaries unpinned**
  (low, test bite). In `crates/graph/src/account/ews_stream/tests/session.rs`
  the abandoned-Subscribe ordering test answers its Unsubscribe at once, so an
  implementation that freed the subscribe turn before the Unsubscribe
  answered would still pass; gate the Unsubscribe and assert no second
  Subscribe meanwhile. In `push/tests/webhook.rs` the exchange-free release
  test ends before its DELETE settles, so dropping the server-id check from
  `WebhookStore::finish_release` passes; install a replacement row mid-DELETE,
  then settle and assert it survives. And
  `retiring_all_subscriptions_cancels_the_shutdown_token_first` drives a
  test-only wrapper that cancels the token itself; drive production `close()`
  with the walk blocked on the exchange and assert the cancel landed first.
  The retirement plan's per-server-id dedupe and the session dropping its
  handoff ends before a terminal yield have no test of their own either, and
  `close_waits_for_a_subscribe_in_flight_and_its_release` answers its
  Unsubscribe at once, so it does not show close waiting for that response.
- **A webhook subscribe parked across `close()` can return a dead handle.**
  `run_subscribe` (`crates/graph/src/account/push/webhook.rs`) stops waiting
  for the caller's ack once the shutdown token fires (so an unpolled waiter
  cannot hold `close()`), and the close walk then deletes the committed
  lease. A caller that polls its parked `push_subscribe` future afterwards
  still takes the queued success and acks it, holding a handle whose rows
  are gone. Opened by the GPUSH close-certification change and found by its
  eighth cold-review round; the handoff needs a shutdown check on the waiter
  side that turns a queued success into `AccountClosed` (the walk already
  released it) while keeping a queued error.
- **A dropped EWS session loses a queued uncertain Subscribe failure** (low).
  `subscribe_task` (`crates/graph/src/account/ews_stream.rs`) logs a failed
  Subscribe only when its answer cannot be sent; a session dropped after the
  send but before its next poll discards it unread, losing the diagnostic for
  a subscription that may occupy a mailbox slot under an unknown id. A
  stopped-and-polled session drains it. Fix shape: log uncertain failures in
  the task whenever no ack-equivalent receipt arrives.
- **An ended EWS session stream keeps its lane lease until dropped** (low).
  `ews_session` (`crates/graph/src/account/ews_stream.rs`) holds the
  `LaneLeaseGuard` across its terminal yield, so a consumer that keeps the
  ended stream while opening a replacement session gets a terminal "already
  driven" error. The engine supervisor drops the stream first; release the
  guard before the terminal yield to stop relying on that.
- **A retired EWS ledger forgets an id whose Unsubscribe failed.**
  `EwsRegistry::release` (`crates/graph/src/account/ews_stream.rs`) removes
  the entry on any failure once the ledger is retired, so a transient failure
  of a late Subscribe answer's release, or of a release already running at
  close, leaves a known id nothing retries; `close()` still certifies the
  attempt as settled. Keeping it as debt a repeated close retries would need
  the retired path to keep failed entries `Orphaned` and the retirement root
  to release them.
- **EWS Subscribe keeps only the first returned subscription id.**
  `subscribe` (`crates/graph/src/account/ews_stream.rs`) takes the first id
  `parse_subscribe_response` returns. A response carrying more than one would
  leave the rest live and unreleasable until Exchange times them out. Either
  release every id beyond the first or refuse the response shape after
  releasing all of them.

- **Pending scheduled sends have no listing door.** JMAP ids are now
  owner-qualified and an unqualified `ScheduledSendHandle` is refused
  `NotFound` (see "Owner-qualified ids" in `reference/jmap.md`), so a send
  scheduled before that change can no longer be cancelled or rescheduled
  through bifrost; it still goes out. The consumer cannot re-key the handle
  because no `Account` door lists pending sends. JMAP could serve one from
  `EmailSubmission/query` (`undoStatus: pending`) plus `/get` (`emailId`,
  `sendAt`); it is a new cross-provider capability (Graph and Gmail semantics
  differ), so it was filed rather than built inside the id change.
- **JMAP attachment handles trust their source account without checking
  it.** `pim/body.rs::copy_attachment_blob` sends `Blob/copy` from the
  handle's decoded source account without asking whether this session still
  holds that account, so a handle uploaded before a share was revoked goes to
  the wire instead of answering a local `NotFound` like every other id with
  no usable route. And `pim/drafts.rs::attachment_upload` stamps the
  requested account onto the handle without checking the `accountId` the
  upload response names (`blob/upload.rs`); a server answering for another
  account would mint a handle whose blob id is then used in the wrong
  account. Found reviewing the owner-qualified id change; both predate it.
- **A JMAP mail search cursor does not bind its criteria.**
  `page_cursor::encode_search` pins the account, position and `queryState`
  but not the filter or `collapseThreads`, so a cursor replayed with a
  different search in the same account pages that search by the first one's
  offsets and can skip or duplicate hits. The anchored contact and calendar
  walks already bind a criteria digest (`walk_criteria`); mail search should
  do the same. Found during the owner-qualified id change, not caused by it.
- **bifrost-sync: a payload-level schema refusal is met only after
  establishment.** Attach preflight checks the outer cursor envelope alone
  (`engine_errors::classify_envelope`), so a provider's
  `SchemaIncompatible` (JMAP's v2-to-v3 id change, or a `Type(_)` cursor
  bound to an account that is no longer primary) arrives at `changes_stream`
  after the scope was established; the clear then re-establishes from a
  fresh probe and the inventory re-walk waits for the next attach, so the
  new primary's unchanged mail is missing for the rest of that session. A
  store holding only completion markers (no change cursor) is never cleared
  by such a refusal at all. Either the engine re-walks inventory after a
  mid-session schema clear, or providers get a preflight door that judges
  their payload before establishment.
- **JMAP cancel and reschedule are gated by the session's scheduling
  window.** `cancel_scheduled_send` and `reschedule_send` route a handle to
  the account that minted it, but refuse `ScheduledSendUnavailable` first
  whenever the session's Submission primary advertises a zero
  `maxDelayedSend` (`pim_methods.scheduled_send` off), as every capability
  flag gates its doors. An Outlook user whose window was reduced to zero
  after scheduling would expect to still cancel the pending send; cancel
  needs no window, only the owner's Submission. Decide whether cancel gets
  its own capability flag or leaves the `scheduled_send` gate.
- **Lateral findings from the review of the design-hunt batch, unverified.**
  Each wants its own check and, where marked, a ruling.
  - sync: the operator-override warning moved from `user_safe` to
    `support_only` (ruling). **Recommendation (yardstick, not a ruling):** keep `support_only`. An
    operator override is admin configuration; an enterprise user is not shown
    their IT department's tuning, and support is.

- **Graph range reads can miss an all-day row from a far-off calendar
  zone.** `EventRange` now carries a required viewer zone, and Graph's
  `calendarView` and the EWS public `CalendarView` receive the viewer's timed
  window only (`graph_range_window`). If Graph selects all-day items by the
  calendar's own midnights, as Google documents for itself, a June 2 all-day
  item on a calendar more than a day's offset from the viewer falls outside
  the viewer's June 2 query (unverified for Graph). bifrost-google closes the
  same gap with a covering query (`google_range_cover`) plus label pruning;
  Graph cannot copy it yet because `event_from_graph` takes an all-day row's
  dates from the UTC clock it requests (`converted(true)` of the returned
  clock, `originalEndTimeZone` not selected), so its labels cannot back the
  pruning, and EWS splits windows and caps requests before hydration, so a
  blind 28-hour widening can turn a short query into a limit error. Needs
  Graph's all-day selection semantics established, authoritative all-day
  labels on the REST projection, then the cover.

- **A range continuation does not bind the window on CalDAV and Graph.**
  JMAP's range cursor hashes the filter, the viewer zone and the planned
  window; CalDAV's href watermark and Graph's `nextLink` / EWS position do
  not, so a caller reusing a cursor with a different viewer zone or bounds
  continues a different walk (CalDAV can skip newly eligible resources, Graph
  keeps fetching the old interval). Pre-existing for bounds; the viewer zone
  adds one more input.

- **CalDAV event writes emit a one-offset VTIMEZONE.** `push_vtimezones`
  writes a single STANDARD block at the event's own offset (documented
  limit in `reference/caldav.md`), so a server that trusts the supplied
  component misreads a recurring event across a DST change.
  `viewer_timezone_calendar` (the range query's VTIMEZONE) now builds the
  zone's full transition history from jiff; the writer could use the same
  builder.

- **No persistence contract for a `ChangeCursor` held outside the engine.**
  bifrost#3 offered it as the alternative to the UID polling surface; the
  surface landed instead. The cursor codec lives in bifrost-sync and nothing
  documents how a direct `Account` consumer persists and migrates a cursor.
  Design work, no consumer asking today.

- **Consumer-injected terminations cannot be attributed to an incarnation.**
  `InvalidationSink::push` (`route_watch_event` in
  `crates/sync/src/push/mod.rs`) sends `ReopenRequest::Recovery` with
  `Stamp::Unattributed` by policy, so a delayed termination from an obsolete
  external watch (a webhook or Pub/Sub subscription the consumer runs) still
  restarts, resets or disables the replacement after a reattach. Closing it
  needs optional incarnation attribution on the consumer-facing push API
  (`WatchEvent` or `SinkPush` side) while keeping the unattributed door;
  sampling the current generation at push time was rejected, since it labels
  an old event with the new identity.
- **A deletion purge is lost at detach when the store refuses every write.**
  The deletion attempts both deletes even when its ledger write fails (and
  from an unloaded writer), writes the ledger once more to release the
  confirmed lanes and retry the marks, and the writer's drain at detach
  writes any still-owed mark once more. What remains: all of those writes
  and a delete refused hands the next attachment the surviving row with no
  mark. A store whose ledger and rows live in different backends, one failed,
  is the plausible shape. Closing it needs a durable record outside the
  ledger write path that the next attachment honours before any read (a
  tombstone with its own `CheckpointStore` method), which only helps a
  backend whose failure modes are independent of the ledger's; a 2026-09-06
  ruling declined a new store method for a neighbouring detach loss. A
  restart's change-lane mark has the same residue.
- **A restart refused by an unloaded ledger does not fence its condemned
  walk.** `Writer::dispatch` (`crates/sync/src/engine/writer/mod.rs`) latches
  a refused `Restart`'s change mark but does not `invalidate_scope` the
  scope's publications, as the loaded `reset_scope` does before its first
  await. If the ledger loads later in the same attachment, an acknowledgement
  of a publication from the condemned walk can settle the mark (deleting the
  row) and then write the condemned position. Found while sparring the
  parked-restart mark below; not reproduced by a test.
- **No operator action releases a barrier block without waiving the loss.**
  `OperatorDecision` has `Block` and `Waive` only. A block on a region that
  has since vanished (deleted mail, or an account schema reset that re-minted
  ids) can only be lifted by declaring accepted loss, though the replacement
  walk might find no loss at all. A "re-observe" decision that returns the
  incident to `Undecided` would let the walk run without waiving anything.
- **A terminal checkpoint and the announcement before it are still two
  records.** The live drive's pair now goes out in one fenced send under one
  delivery lock (`crates/sync/src/delivery/mod.rs`
  `publish_inventory_if_fence` with an announcement), which closes the
  subscribe-between-sends race. What remains: a lagging receiver can lose the
  announcement off the broadcast ring and still read the `Done` checkpoint;
  and fusion's terminal pair (`crates/sync/src/multiplexer/fusion.rs`, the
  empty announcement page then `publish_page_claimed`) is still two sends, so
  a receiver joining between them acknowledges the checkpoint without the
  announcement. Folding fusion's lead into its terminal send would mint a
  receipt even when the lead reached nobody (today it returns `Undelivered`
  first), so it was not done. The consumer keeps stale rows until the next
  live publication repeats the announcement. The indivisible fix is a terminal
  record that carries items (a `SyncEvent::Done` with items, or a new terminal
  shape, in `crates/types/src/events.rs`), which changes the consumer
  contract; a terminal `Batch` plus `Done(None)` was considered and rejected,
  since the unacked `Done(None)` can itself evict the batch from a small ring.
- **`ChangeDelivery::new` takes a cloneable `broadcast::Sender`, so a caller
  keeping a clone bypasses every send guard.** `crates/sync/src/delivery/mod.rs`.
  A raw send on a kept clone skips registration, the ledger pairing and the
  retirement refusal; the type doc and `reference/sync.md` now say the guards
  rest on the caller keeping no clone. The fix is `new` taking a capacity and
  building the channel itself, with the engine's sentinel receiver obtained
  from the gate (`engine/attach.rs` keeps it on the slot so the channel never
  closes while subscribers come and go). It touches `engine/attach.rs`, about
  35 call sites across `crates/sync/src` and `crates/sync/tests` (many read
  events straight from the receiver they built, and
  `a_ledger_cannot_share_receiver_numbers_between_delivery_gates` builds two
  gates over one sender on purpose), so it was left for a pass that owns the
  engine. The same correct-by-construction pass could replace `subscribe`'s
  separate `control` and `coverage` arguments (now checked to match) with a
  door that derives the ledger from the control.

## Coverage gaps from the October 2026 hunt

Not findings; areas the hunt did not reach in depth, for the next pass.

- Graph: public-folder EWS, autodiscover, cloud upload and search.
- Sync: `cursor/coverage.rs`, `cursor/ledger.rs`, `cursor/ledger_envelope.rs`,
  `backfill/*`, `engine/lane.rs` and `repair.rs`, the largest files.

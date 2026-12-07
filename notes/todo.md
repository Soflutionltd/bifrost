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

- **A lost ingress retirement is not rediscovered.** Process exit before an
  ingress retirement is durable is an accepted limit of the current lifecycle
  feed (documented at `SyncControl::retire_at_ingress` and in
  `reference/sync.md`). The recoverable residue: a recreated scope with a
  reused id resumes from the deleted scope's orphaned rows (closable by
  validating scope identity on resume where the provider exposes a reliable
  one), and a lost classified restart is decided again only if the provider
  rejects the old row again (closable only by a replayable lifecycle feed
  whose durable position advances after the effect is durable).
- **One-shot establishments do not yield to a pending schema clear.** The
  `ParkedRepair` arm (`crates/sync/src/engine/supervisor.rs`) now re-arms
  instead of establishing while a clear is pending, but `EstablishIfAbsent`,
  `ScopeCreated` and `revalidate_discovery` still establish a cursorless
  scope ahead of a queued `SchemaReset` wake. Cost is the same spare walk and
  brief old-row visibility, never a lost scope. Yielding needs the one-shot
  recorded in the scope table first (a `Restart` record needs the
  establishment owner, as `condemn_absent` takes it). Filed by the SYNCRES8
  pass.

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

- **EWS: does an occurrence's `ChangeKey` equal its recurring master's?**
  Microsoft's `RecurringMasterItemId` page says a master and a single
  occurrence share the change key. If a live server confirms it (and says
  what exceptions do, and whether a series-zone edit changes it), public
  calendar hydration (`crates/graph/src/account/calendar_public.rs`
  `hydrate` and `get`) could detect an instance and master read across a
  series edit and retry once; today that race is an accepted limit.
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

- **Google `originalStartTime` with an offset and no `timeZone` is keyed on
  that offset.** `recurrence_id` (`crates/google/src/account/calendar.rs`)
  puts such a value on its own fixed-offset clock. If Google ever omits
  `timeZone` here while serializing the offset in UTC (`07:00Z` for the Oslo
  series' 09:00 slot), the key names 07:00 on a clock the series is not on.
  Probe: a recurring Oslo event's moved and cancelled instances, recording
  whether `originalStartTime.timeZone` is always present and which offset
  `dateTime` carries.

## 4. Product and design work

Product, API-shape and error-model work. None is a live defect on its face.
All of it is ruled (see "Rulings, 2026-12-06" above): decide open questions
by the yardstick, then build.

### Recurrence date keys

- **Live probe: which clock Exchange expands a Graph series on when its
  range zone and creation zone differ.** `event_from_graph`
  (`crates/graph/src/account/calendar.rs`) projects a timed master in
  `recurrenceTimeZone`, else `originalStartTimeZone`, and keys occurrences on
  `originalStartTimeZone` (they carry no range). When both resolve and differ
  the master and its exceptions' keys are on different clocks; this is an
  accepted limit in `reference/graph.md`. Probe: create a series, move it to
  another zone so `recurrenceTimeZone` diverges, read the server-expanded
  `originalStart` values across a DST boundary and a date boundary. If master
  metadata decides the right key, hydrate the master by `seriesMasterId`
  (not selected today). Also check whether an echoed projected start, now an
  IANA-named wall clock, round-trips through the restart path without
  rewriting the range.
- **ratatoskr cannot yet suppress a Graph exception's slot.** Consumer side,
  for the ratatoskr repository: its override matching pairs by shared UID,
  while bifrost-graph sets `uid` to each row's own event id and links an
  occurrence by `recurrence_id` alone; and its `event_time_to_epoch` treats an
  unrecognised zone name as UTC. bifrost now projects a Graph master on an
  IANA-named series clock with the instant attached, so the zone half is
  served; the linkage (series id or shared uid on occurrence rows) is not.
- **The Graph Search API lane's series clock is assumed, not pinned.**
  `search_with_graph_api` (`crates/graph/src/account/calendar.rs`) sends no
  `Prefer`, and `occurrence_key` and the series-zone master projection assume
  its rows arrive on the clock the code comment and `reference/graph.md` name
  ("the zone Graph sent on the Search path"). No test drives a Search-lane
  master or occurrence with an `originalStart`, so a Search hit on a
  non-UTC series could key off its master unnoticed. Needs a live check of
  what the Search API returns, then a scripted test. (GRAPHMASTER accounting.)
- **A CalDAV copy of a series under a redefined tz-database name moves the
  occurrences where the definitions disagree.** Ruled: a create reads a
  tz-database name by the tz database, and a copied bound whose
  resource-given instant the tz database would move is refused
  `ZONE_DEFINITION` (pinned by
  `a_copied_bound_under_a_redefined_tz_database_name_is_refused_on_create`).
  Residue: a series anchored where both agree (January start under a
  single-offset `Europe/Oslo` block) passes every create check and its
  summer occurrences land an hour from the source's. `EventCreate` carries
  only the name, so the create cannot tell that copy from a genuine Oslo
  series; a fix needs the source definition on the copy path (a field on
  `EventCreate`, or a copy operation reading the source's `raw_ical`).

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
- **A JMAP cancel cannot say "cancelled, draft restoration unconfirmed".**
  The JMAP side is built: `cancel_held`
  (`crates/jmap/src/sync/pim/submission.rs`) classifies the restore riding
  on the cancel into `held_send::Restore` (restored, gone, refused,
  unconfirmed, or no restore attached), and `cancel_scheduled_send` drops
  it. Residue: a cancel receipt on the `Account` trait carrying that state,
  threaded through `SyncEngine::cancel_scheduled_send`
  (`crates/sync/src/engine/passthrough.rs`) and every implementer and test
  double; `Ok` stays tied to the proven withdrawal.
- **A JMAP filed reschedule has no pending row between its cancel and its
  replacement.** Even with the generic doors refusing Emails a pending
  submission names, a filed (Sent copy) schedule being rescheduled has only
  a canceled row in that window, so an expunge or move can strand it. Needs
  a transient, operation-specific claim the mutation doors check, for both
  kinds of schedule. Filed by JMAPHELD3 (spar finding).
- **A cancelled JMAP filed schedule stays in Sent.** An Outlook user expects
  a withdrawn message back in Drafts; the held restore cannot do that for a
  filed copy, which needs a mailbox transition and a rule for other
  memberships and for schedules another client created. Filed by JMAPHELD3
  (spar finding).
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

### Engine behaviour

- **A transient ledger failure can lose a successful cutover's commit
  verdict.** If the store rejects the write that removes a reattach's
  attempt-owned undo records, `pardon_rows`
  (`crates/sync/src/engine/writer/provisional.rs`) logs the failure and drops
  the verdict, and ordinary ledger writes carry the undo records forward. If
  the attachment ends before a qualifying replacement row is persisted, the
  next writer treats the cutover as abandoned and restores the old priors.
  Keeping the verdict for retry after reconciliation and through detach
  drain would close it; that is a durability guarantee the REBASERES2 design
  did not rule. (REBASERES2 green cold review 01a25081-be3d-7452-9014-
  f3ebde37cc14, P2, filed per the scope-fence rule.)

- **A panic inside a reattach's commit hook can abort a committed cut.**
  `replace_topology_committing`'s hook (`engine/reattach/transaction.rs`)
  swaps the account and marks the attempt cut, then fences scopes and
  installs the topology; `guard.swapped` runs only after the hook returns. If
  the hook unwinds in between, the guard still sees `rollback_owed` and posts
  an abort for a cutover that happened, undoing the replacement's staged
  demands. The same ambiguity exists for the account swap itself. Fix by
  moving the guard's commit-ownership transition (and `admitted`) into the
  hook at the swap. Found by the REBASERES2 link 5 spar
  (01a25086-9aa3-78f0-a668-09f74683d5f7), not reproduced.

- **A public folder that loses continuity after the account demand cleared
  gets no repair.** Once the account rebaseline demand is settled, a later
  `Account::cursor_continuity_lost` verdict on a public folder re-raises
  nothing (by design: the demand was a finite sweep, pinned by
  `a_loss_after_the_parent_cleared_leaves_it_settled`). But the loss is real
  for live sync: an over-cap poll can drop the tracked id of a message the
  consumer holds, and its later deletion then goes unreported; shrinking
  below the cap cannot rebuild the id. Whether a loss owes its own scope
  repair outside an account demand is a live-sync policy question, and the
  answer must not depend on store latency (a loss landing during the
  clearing write behaves as a post-clear one). Found by the REBASERES2 link 2
  spar (01a25057-95f1-7153-a0b1-eaab8b436f3f).

- **An EWS public-folder certificate cannot see a read toggle the consumer
  hydrated inside.** A hydration that returns an intermediate read state,
  reverted before the next scan under an unchanged ChangeKey, leaves the
  cursor baseline and the listing equal, so a certifying cycle announces
  nothing while the consumer shows the intermediate state. The certificate
  is now documented as covering the scan-based reconciliation only
  (`reduce_public_folder_poll` doc, reference/graph.md certification text).
  Closes for this case if the live-verification entry shows EWS moves the
  ChangeKey on per-user read state across a read/unread round trip, in both
  the listing and the flag read-back. Otherwise it needs a consumer apply
  fence: the consumer acknowledging which observation it applied, tied to
  the checkpoint, with older hydration and write results fenced out; that
  is a bifrost-types / bifrost-sync contract change. Rejected in Graph: an
  account-side hydration ledger (records fetches, not application; a
  dropped stream or reordered result defeats it) and re-announcing every
  observed item at each certifying scan (a full-folder refresh every scan
  interval). A narrower mitigation, forcing a refresh only for ids whose
  hydrated state differed from the baseline, was judged a mitigation, not
  a proof. Found by the PROBEKEPT spar; settled by the PFFLAGS spar
  (01a250b7-820a-78f1-9684-1b8b42f8d969).

- **CaughtUp's documented meaning is wider than an EWS public folder can
  deliver.** The bifrost-types `CaughtUp` / `LiveFrontier` docs and the
  rebaseline children proof in reference/sync.md read as "the consumer holds
  everything through the frontier"; the Graph public-folder lane now states
  it certifies scan-based reconciliation only (entry above). The shared
  docs should say which of the two the engine's proof relies on. Lateral
  from the PFFLAGS spar (01a250b7-820a-78f1-9684-1b8b42f8d969).

- **Rebaseline attempts are not drained before detach closes the
  provider.** The repair worker's `JoinSet` aborts its attempt tasks when the
  worker returns, but nothing waits for those children to drop their provider
  streams, drive leases and establishment owners, so the worker's exit is not
  a witness that they are gone. If teardown relies on that witness before
  closing the account, it needs a child-drain path or direct ownership of the
  attempts. Found by the REBASERES2 spar (01a2503e-2748-7b91-abfc-40389799dff3),
  not reproduced.

- **Graph EWS public-folder repair refuses every folder over 1,000 items.**
  `fetch_rebaseline_items` needs one exhausted FindItem response, now asked
  at Exchange's 1,000-row default limit, because a repair must list the
  membership at one state and no multi-request read proves that (offset reads
  shift; the live keyset walk misses rows moved in behind its frontier; point
  reads cannot find unlisted ids). Lifting it needs a folder-wide fence read
  before and after an ordinary walk. Candidates from MS-OXCFXICS,
  `PidTagLocalCommitTimeMax` plus `PidTagDeletedCountTotal` via EWS
  ExtendedFieldURI on GetFolder, are unverified: nothing documents that their
  equality certifies an unchanged mail projection on a public folder, or that
  EWS returns them there. Needs a live Exchange probe before it can be built.

- **A backfill after a fresh baseline can materialize a created-and-deleted
  object.** With no repair running, an ordinary inventory walk that lists X
  after a change cursor R was installed, where X is created after R and
  deleted before the first live observation, gives the consumer X while a
  snapshot diff from R never mentions it. The general inventory/live race;
  explicitly not closed by the rebaseline observation gate (same spar).

- **A DeliveryGap demand for a scope with no installed cursor waits for
  ever.** Live exposure and gaps survive fences on purpose (a fence proves no
  absence), so a provider-deleted or quarantined folder that lost live data
  just before it went gets a `DeliveryGap` scope demand the repair drive can
  never sweep (it needs an installed cursor): it retries `NotReady` every 2 s
  and holds any account demand, until the scope returns or a topology
  absence resolves it. Same shape as the entry below; whatever rediscovery
  rule closes that one should cover this. (LIVEGAP spar
  01a250e0-3d4f-7820-9fc2-7a790799fd32.)

- **A live delivery gap is lost if the process ends before the writer
  records it.** `cursor::delivery_gap` keeps detected gaps in memory until
  the repair worker (woken at once), the next change row of the scope, or the
  detach drain writes the demand; a crash in between loses it, even with no
  later acknowledgement (a snapshot-diff provider then never re-reports the
  deletion). Closing it needs a durable exposure marker armed before live
  data is sent, amortized over an epoch so it does not cost a store write per
  batch. Documented as a limit in `reference/sync.md` ("Live delivery
  gaps"). (LIVEGAP spar 01a250e0-3d4f-7820-9fc2-7a790799fd32.)

- **A provider-deleted folder holds the account rebaseline demand until the
  next cutover.** Discovery lists folders A and B; the consumer answers
  `Reconciled`; the provider deletes B before its sweep. The deletion removes
  B's cursor and purges its lanes but leaves B's scope demand and the
  installed discovery as they were, so the repair drive (which needs an
  installed cursor) never sweeps B and the account demand keeps seeing B as
  an unproven discovered child. It resolves at the next attach or cutover,
  whose fresh discovery makes B absent; nothing on a healthy attachment
  triggers one. Disappearing children are meant to resolve from fresh
  topology evidence and never block forever (`reference/sync.md`). Proposed: a
  provider deletion of a scope that has an outstanding child, while an
  account demand is outstanding, requests a rediscovery. (CONSUMERSIG link 4c
  cold review 01a24ed8-128d-7303-8688-6f67b40a93a3.)

- **A reattach during cold start walks every remaining folder serially under
  the reopen lock.** `reattach/transaction.rs` runs `run_establish` inline,
  in discovery order, for each discovered scope without a cursor, so a reopen
  mid cold start (a token or connection loss) turns the deferred worker's
  concurrent establishment back into one walk at a time with the reopen lock
  held. Handing cursorless scopes to a deferred worker of the replacement
  would need its own staging rules. (ESTAB spar, filed not built.)

- **The backfill orchestrator walks Ready scopes in registry hash order.**
  `engine/backfill.rs` scans `HashMap` keys, so the JMAP and Gmail cold-start
  lane has no Inbox-first or viewed-first order, unlike deferred
  establishment, which follows discovery order. JMAP and Google discovery do
  not put Inbox first either. (ESTAB spar.)

- **Scope re-establishment's membership refresh pairs its fence by a lock,
  not by its signature.** `engine/recovery/scoped.rs` loads its account
  handle long before calling `link_discovered_memberships`, which samples
  the topology generation at entry. Sound today only because the caller
  holds `reopen_lock` from account load through the refresh and reattach
  takes that lock before cutover. Sample the generation with the account
  load (`CursorRegistry::topology_generation_with`) and call
  `link_discovered_memberships_at`, so the pairing does not rest on a lock
  the signature cannot express. Hardening, no live defect. (ENGINEMISC spar.)

- **Drive and push retries still take a zero or elapsed hint as no wait.**
  `recovery::retry_delay` returns the hint's remainder, zero once elapsed,
  for its non-campaign readers (`multiplexer/mod.rs` drive retry,
  `push/supervisor.rs`, `multiplexer/lifecycle.rs`). The campaign now floors
  its writes at `HINTLESS_RETRY_WAIT`; whether a read retry needs the same
  floor, or its poll cadence already spaces it, was not checked. (ENGINEMISC.)

- **The observer lag warning tells a consumer to reconcile from a durable
  checkpoint an observer does not hold.** `ChangesReceiver` observer lag
  (`crates/sync/src/delivery/mod.rs`, the lag warning text) says "reconcile
  from its last durable checkpoint" and names no door that does it. Numbered
  receivers can no longer lag, so only observers read it; reword it for a
  lossy tap (re-read from the store) or drop the recovery advice. (TLAG scout
  lateral L3.) Correction found by the accountant at b5772ac4: the observer
  lag text is now plain ("observer stream lagged and lost N batches", no
  advice). The advice without a door lives in the departure warning instead
  (`ChangesReceiver` drop: the tracing line "the consumer should reconcile
  from its last durable checkpoint" and the `next_action` "re-read from the
  last durable checkpoint", `crates/sync/src/delivery/mod.rs`); reword that
  one, and the observer half of this entry is moot.

- **A stored backfill completion marker can hide debt a prior attachment's
  change receipt reopens.** After any completion marker exists, a change
  receipt minted by an earlier attachment can import coverage debt onto the
  scope, but a backfill scan that has already settled does not reopen on that
  debt, so the marker keeps the scope from being walked again. This already
  applied to markers the backfill orchestrator writes; fused scopes now earn
  a marker too (`Writer::record_fused_completion`,
  `crates/sync/src/engine/writer/acknowledge.rs`), where the old second walk
  used to repair it by accident. (TDOUBLE implementer lateral.)

- **A cursorless scope can hold a bounded push slot a healthy sibling
  wanted, and nothing re-admits push between reopens.** Reattach asks push for
  every discovered intent scope, including one its establishment skipped
  (`crates/sync/src/engine/reattach/transaction.rs`, the RECREATE / RETRY
  asks), because withdrawing it would lose push for good on establishment
  paths that never call `push_restore_scope`. Under IMAP's IDLE budget that
  scope can take the slot a later healthy scope needed, which then polls.
  Separately, a refused or vanished intent scope, and coverage a degraded
  restart attempt left owed (including a RECREATE ask withheld by a pending
  registration hold, which degrades on every attempt, so a short hold
  leaves push polled until the next reopen though the hold has expired),
  is asked again only by a reopen: a scope that returns, or a provider that stops refusing, during a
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
  since within one generation. The consumer's attributed push
  (`InvalidationSink::push_attributed`) has the same limit: its stamp is the
  account generation, not a scope identity.

### New capability

- **Link webhook intake to coalesced push reconciliation.** Explore bounded
  local tracing links from contributing webhook spans to a reconcile under
  the attachment. The reconcile remains independent of consumer W3C header
  propagation when multiple hints coalesce.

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
- **`event_update` does not return a moved event's id.** A CalDAV move to
  another calendar gives the event a new resource URL (its `EventId`), and
  Google's `events.move` inside `event_update` can too; the trait returns
  `()`, so the consumer learns the new id only through sync as a destroy plus
  a create. `contact_update` now returns `ContactUpdated` with the post-update
  id, and the shared `DavCollectionAccount::relocate` already returns the URL
  the resource landed at (CalDAV discards it in `relocate_event`). Build: the
  event twin of `ContactUpdated`, with the same unidentified-success rule.
- **Google `updateContact` answer with a non-string `resourceName` fails the
  decode.** `contact_update` treats an absent or empty answered name as an
  unidentified success, but `Person.resource_name` is `Option<String>`, so a
  wrong-typed value fails the whole decode and reports an error for an edit
  that was stored. Decode the identity loosely (as Graph's `usable_string`
  does) so it reaches the unidentified path.

- **Detach can discard completed bulk verdicts a provider already holds.**
  The engine stops polling a bulk stream on detach shutdown (ruled: no drain,
  so no further targets are fed). But Gmail can hold a completed item batch
  behind a downgrade warning for the next poll
  (`crates/google/src/account/mutation.rs`, pending events), and IMAP can have
  completed batches queued in its output channel
  (`crates/imap/src/account/mutate.rs`); detach turns those into
  `Unconfirmed`, losing e.g. a move's replacement id. A fix needs a
  provider-side dispatch fence plus a bounded verdict-only drain coordinated
  with provider close; cutting the engine's input stream alone cannot tell
  buffered, preflight and dispatched work apart (JMAP route buffers, Graph EWS
  per-item loop, IMAP multi-command groups such as expunge after `\Deleted`).

- **No-UIDPLUS permanent delete can remove another client's `\Deleted`
  message: owner question.** `expunge_uids_or_fall_back`
  (`account/mutate.rs`) runs `UID SEARCH DELETED` then a mailbox-wide
  `EXPUNGE`; a message another client marks `\Deleted` between the two goes
  with ours. IMAP has no target-scoped expunge without UIDPLUS (RFC 4315's
  clear-expunge-restore fallback still races, and a failure before the
  restore changes other users' flags durably), so the race cannot be closed.
  What now holds: a survivor probe reports a target another client
  un-deleted as `ConcurrencyConflict`, a failed probe reports the removal
  uncertain, and every plain EXPUNGE wakes the folder so the collateral
  removal reaches sync. Residue is a capability ruling: keep best-effort
  permanent delete on such servers (the user's message goes; a message its
  owner already asked to be removed at the next expunge may go early), or
  withdraw permanent delete there.

## 5. Low priority

- **The shared contract still says `EventRecurrence::incomplete` is
  ignored on writes.** `crates/types/src/calendar.rs` (field doc, and
  `RecurrenceEdit`) and `reference/types.md` "Recurrence patches" say the
  flag is ignored and that a `Set` with a rule or dates is a schedule write
  even when copied from an incomplete read. Graph, Google, JMAP and CalDAV now read
  the flag: an incomplete `Set` is refused unless the provider proves it an
  echo or range edit (Graph). The types text should say so. Related, from
  the same spar: `EventCreate` carrying an incomplete recurrence is not
  refused anywhere; and an explicit rule-only or range-only edit (keep the
  stored dates, change the rule or end) would let a consumer change the
  schedule of a series read incomplete, which the refusals now block on
  Google and JMAP for a series incomplete only through aliased keys. The
  field doc also lists only date causes; Google now sets the flag for a
  second RRULE, an EXRULE, a line of another name and a repeated or listed
  `TZID`/`VALUE` on a date line (the shown schedule may not be the
  series'), so the doc should name schedule loss generally. The JMAP
  refusal message still says "drop the dates the read lost". Whether the
  CalDAV, JMAP and Graph readers mark a second RRULE or EXRULE `incomplete`
  was not checked.

- **A Graph all-day patch mixing a copied bound with an edit writes the
  projected date.** Graph `update` reads under the UTC `Prefer`, so an
  all-day start shown as June 1 may be June 2 civil (a calendar in UTC+14).
  An editor copying that start and extending the end sends both, the copied
  start as June 1 midnight, moving the event a day under a valid `If-Match`.
  Copies alone are now left off the wire (`drop_unwritable_echoes`); the
  mixed case needs the untouched bound's civil date from a reliable source
  (a read under the calendar's zone) or refusal.

- **A representable Graph timed copy restates its zone.** A one-off read on
  the UTC clock and written back whole sends `timeZone: UTC` and `isAllDay`
  beside the same instants, so a title edit from a full copy rewrites the
  event's stored zone. Leaving every copied bound off the wire (not only
  those a wall clock cannot carry) is the candidate; it needs the mixed
  copied-plus-edited pair settled with it.

- **A Graph event delete with no change key is unconditional.**
  `delete_if_version` with no caller version reads the event and sends a
  plain DELETE when the read carried no version, the same shape the update
  path now refuses for schedule edits. Whether a delete should refuse or
  proceed (an Outlook user deleting expects it gone) was not decided.

- **An id named both as an entry and as a removal on one inventory page has
  no order.** `publish_inventory` lays entries before removals; Graph delta
  splits values and tombstones into separate vectors
  (`crates/graph/src/account/delta.rs`), so provider order between the two
  is lost. The consumer contract (reference/sync.md, "Inventory entries")
  now says the layout is not evidence; preserving provider order, or
  reconciling the conflict at the producer, would make it so. Found by the
  inventory-content spar.

- **A pause-declined directive restart is forgotten at detach.** A
  `RestartScope` (or a downgrade's restart) of a cursorless scope declined
  by capacity while the account runs now cuts its row durably before it
  parks (`condemn_absent` with `Condemn::Directive`,
  `crates/sync/src/engine/recovery/scoped.rs`). One declined under a pause
  cannot: a repair reaching a paused account deletes nothing
  (`crates/sync/tests/scope_repair_pause.rs`), so its condemnation lives
  only in `DeferredScopeRepairs` and a detach before resume hands the next
  attachment the rejected row. Closing it needs a durable restart INTENT in
  the ledger (not a purge mark: no row may be cut while paused), written for
  directive restarts only, which the successor turns into the existing
  classified retirement once it runs, and which a committed purge,
  deletion or account clear discharges. Ledger code (`crates/sync/src/cursor/`)
  was another agent's when this was narrowed. The establishment family
  (`ScopeCreated`, discovery revalidation, recorded obligations) keeps a
  memory-only record by design (see `Condemn::Record`).
- **A restart of a cursorless scope is dropped when an install lands before
  its decision.** A cursor installed between a walk's `RestartScope` and the
  recovery decision under the scope owner is dropped by the declined paths
  (capacity branch of `defer_or_park`, pause branch of `repair_or_park`),
  while the admitted path (`restart_scope_admitted`, walk recovery carries no
  failed drive or presence) restarts over it, whatever its ancestry. Neither
  is right without provenance, and the scope fence is not provenance: an equal
  fence admits a fresh `Ready` install (`run_establish`) and a
  `put_with_generation` replacement, and a legacy row's non-deleting lineage
  bootstrap (`ready_lineage`, `begin_lineage(.., false, ..)`) moves the fence
  while putting the same row back. Closing it needs explicit lineage
  provenance (what the walk rejected, what the install continues, fresh start
  and non-deleting adoption marked) carried from fusion and the registry to
  the cut, checked atomically with it under the registry lock; then a
  pause-held registered descendant needs the same durable intent as the entry
  above at cutover. An account-stamped request samples a fresh epoch and
  carries no evidence about an earlier lifecycle; it means "repair the
  current scope" and is not part of this. Found by the SYNCPARKED spar.

Narrow edge cases, audits with no known defect, and design work.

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
- **A stalled checkpoint store, through writer waits under the reopen lock,
  holds work that needs no writer.** Per-request reply timeouts were refused
  (the reasons are at `run_establish` in `crates/sync/src/engine/establish.rs`
  and in `reference/sync.md` on writer waits under the lock; detach is already
  bounded without them). What the inline waits still hold: (a)
  `subscribe_push` / `unsubscribe_push` (`engine/mod.rs`), which take the lock
  unbounded and make no writer request; (b) writer-free lifecycle work queued
  behind the listener's current dispatch, such as a registered retirement's
  local `handle_deletion` work (`engine/supervisor.rs`); (c) past a cutover,
  the old account's push drain and close, which wait behind
  `activate_topology` and the vanished-scope `reset_scope_for_disable` loop
  (`reattach/transaction.rs`). Releasing the mutex while the dispatch still
  waits inline frees only (a); (b) needs the dispatch to end or suspend with a
  safe hand-off. Direction from the spar: pre-cutover work that waits off the
  lock carries an attempt identity and revalidates incarnation, scope epochs
  and subscription state before publication; post-cutover obligations transfer
  to the writer while the old account retires independently, with the retired
  scope's identity carried through `Disable`'s lane forget, both invalidation
  passes and `carry_backfill_loss` (`engine/writer/reset.rs`) so it cannot act
  on a successor. A bounded lock wait in the push controls alone is a valid
  smaller step if it distinguishes a timeout before the lock from one after
  provider deletes began.
- **A bandwidth cap set during a reopen's cutover window never reaches the
  replacement, and cap writes are not fenced by attachment** (sync). The
  priority is now replayed after the cutover in `reattach_phased`; the cap is
  deliberately not, because provider cap setters (Google forwards to
  `AccountNet`, which writes the `BandwidthBudget` shared by account id) are
  not owned by one attachment: a reopen stalled past detach's `reopen_lock`
  timeout, or the pre-discovery `apply_to(next, None)`, or a control applier
  mid-apply, can overwrite the cap a fresh same-id attach just reset to
  `None`. Fix: an attachment-ownership fence where the shared budget is
  mutated, then replay the cap at the cutover beside the priority. Found by
  spar on the priority replay (codex session 01a251a6).
- **One injected Graph `AccountNet` opened under two engine ids moves its
  registration between them** (graph). With `with_account_net` there is no
  parent `Net`, so `GraphClient::open_transport` retags the template handle;
  a seed used for A then B, followed by a reopen of A (even one that fails),
  retags B's live registration back to A. Deciding whether an injected seed
  binds to its first engine id and refuses another is a product ruling.

- **`record_proof` still scans within one bucket** (low, performance). Both
  halves are indexed now (`ProofIndex` for discharge, the target index for
  retention), but a target can still scan its whole bucket (same scope, same
  coordinate kind, same UIDVALIDITY for UIDs), and
  the retention sweep's `PageRange` / `ProviderRegion` arms scan their scope's
  targets. Fine while one scope holds few same-kind proofs; revisit if a
  provider makes one bucket large.
- **`reference/sync.md` says `close()` deletes no server-side
  subscriptions** (low, docs). Its reopen-teardown paragraph states that
  `close()` does not delete server-side subscriptions, so a forgotten handle
  is an orphan until the provider expires it, while Graph's `close()`
  retires its webhook rows and EWS ids (`reference/graph.md`, "`close()`
  certifies push cleanup"). Whether the sentence is meant generically needs
  rewording at the sync side. Found by the GRAPHEWS scout.
- **Graph does not list scheduled sends.** `Account::scheduled_sends_list`
  is served by JMAP and forwarded by `SyncEngine::scheduled_sends_list`;
  IMAP, Gmail and DAV refuse it by the trait default, which is correct (no
  queue they can list). Graph still inherits the refusal: listing the
  Outbox's deferred-send messages waits on its handle being a confirmed queue
  identity (see the Graph scheduled-send entry, owner-deferred).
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

- **No persistence contract for a `ChangeCursor` held outside the engine.**
  bifrost#3 offered it as the alternative to the UID polling surface; the
  surface landed instead. The cursor codec lives in bifrost-sync and nothing
  documents how a direct `Account` consumer persists and migrates a cursor.
  Design work, no consumer asking today.

- **The push sink admits pushes for an account whose detach has begun.**
  `SyncEngine::detach` removes the slot from `accounts` before
  `SlotRegistrations` unregisters the sink entry at the end of teardown, so
  in between `InvalidationSink::push` and `push_attributed` still route to
  the detaching target and can report `Accepted` for an invalidation its
  stopping reconciler never acts on, or queue a directive its listener never
  reads. Retire sink admission when detach begins (or have the detaching
  target refuse). Found while sparring consumer push attribution.
- **A restart refused by an unloaded ledger does not fence its condemned
  walk.** `Writer::dispatch` (`crates/sync/src/engine/writer/mod.rs`) latches
  a refused `Restart`'s change mark but does not `invalidate_scope` the
  scope's publications, as the loaded `reset_scope` does before its first
  await. If the ledger loads later in the same attachment, an acknowledgement
  of a publication from the condemned walk can settle the mark (deleting the
  row) and then write the condemned position. Found while sparring the
  parked-restart mark below; not reproduced by a test.
- **A barrier over a region that emptied or was re-minted is never cleared by
  proof.** `SyncEngine::release_barrier` lets the walk look again, but the
  incident only leaves the ledger through a covering proof or a waiver. A
  backfill partition with no data page publishes no terminal proof
  (`crates/sync/src/backfill/runner.rs`, the held-page terminal claim), so a
  region whose mail was all deleted stays `Undecided` and withholds completion
  for ever; after a schema reset the incident's old domain (a UID range under
  the old UIDVALIDITY, say) cannot be covered by any new proof at all. An empty
  covered extent needs to be able to prove, and a re-minted domain needs a
  rule for when a fresh complete walk supersedes it.
- **Crossing reads a waiver from the entry map over a current incident's
  policy, and a block overwrites a waiver.** `cross_waived_barriers`
  (`crates/sync/src/cursor/ledger.rs`) accepts a same-key entry's waiver even
  when the live incident is `Undecided` or `OperatorBlocked`, so a released or
  blocked incident can still be crossed; the reverse mix (waived incident,
  blocked entry) crosses and stores the entry's block. `DebtLedger::block`
  overwrites `Waived` on both maps although a waiver is documented as the
  terminal policy. The current incident should be authoritative for crossing,
  and the conversion should carry the waiver that authorized it.
- **A re-hit barrier marks the backfill state `OperatorBlocked` whatever its
  policy.** `engine/backfill.rs` calls `scan.mark_operator_blocked` on every
  `StopScopeWalk`, so an `Undecided` (never blocked, or released) incident is
  reported to the UI as an operator block while retries stay enabled.
- **A released barrier does not reschedule a finished deferred fusion.**
  Deferred fusion treats a barrier's `NoCursor` as finished
  (`engine/attach.rs`), and a resumed fusion publishes debt-only coverage even
  on a clean finish, so a release reaches only the orchestrated backfill; a
  fusion-owned scope gets no retry from it.
- **A terminal checkpoint and the announcement before it are still two
  records.** The live drive's pair now goes out in one fenced send under one
  delivery lock (`crates/sync/src/delivery/mod.rs`
  `publish_inventory_if_fence` with an announcement), which closes the
  subscribe-between-sends race. What remains (a numbered receiver can no longer lose the
  announcement to lag, its queue is lossless): fusion's terminal pair (`crates/sync/src/multiplexer/fusion.rs`, the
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
- **The raw-sender `ChangeDelivery` constructors (`new`, `with_numbered_capacity`)
  still exist, so a caller keeping a clone bypasses every send guard.**
  `crates/sync/src/delivery/mod.rs`. The owning constructors
  `with_ring_capacity(ring)` and `with_capacities(ring, numbered)` build the
  channel inside the gate; a sentinel or test reader is `observe()`. Remaining
  raw-sender callers to migrate, then delete the two old doors and rename the
  owning ones to `new` / `with_numbered_capacity`: `engine/attach.rs` (pass
  `changes_capacity` to BOTH arguments, and change `SlotContext::_sentinel_rx`
  in `engine/context.rs` to a `ChangesReceiver` from `observe()` before any
  producer can publish, with its fixture in `engine/parking_tests.rs`),
  `multiplexer/` (changes, disturbance_tests, drive_tests, fusion,
  lifecycle_tests, lineage_tests, tests), `push/` (mod, reconciler,
  supervisor_tests), `inventory_walk.rs`, `engine/writer/tests.rs`,
  `engine/writer/repair_publication_tests.rs`, and `cursor/coverage.rs`, whose
  `a_ledger_cannot_share_receiver_numbers_between_delivery_gates` should become
  two independently built gates (it never subscribes or publishes, so the
  shared sender adds no coverage). A reader that polls an `observe()` receiver
  gets `Ok(ChangeStreamLagged)` where a raw one got `Err(Lagged)`, so a
  `while let Ok(..) = rx.try_recv()` loop migrated from a raw receiver must be
  checked for overflow. The same pass could replace `subscribe`'s separate
  `control` and `coverage` arguments (checked to match) with a door that
  derives the ledger from the control.

## Coverage gaps from the October 2026 hunt

Not findings; areas the hunt did not reach in depth, for the next pass.

- Graph: public-folder EWS, autodiscover, cloud upload and search.
- Sync: `cursor/coverage.rs`, `cursor/ledger.rs`, `cursor/ledger_envelope.rs`,
  `backfill/*`, `engine/lane.rs` and `repair.rs`, the largest files.

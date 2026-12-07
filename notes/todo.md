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

- **Automatic account replacement has no general consumer notification.**
  `crates/sync/src/engine/reattach/transaction.rs` advances the account
  generation watch for internal workers on every committed replacement.
  `AccountControl::CapabilitiesChanged` only fires when capabilities differ.
  A consumer that keeps a folder open through automatic recovery therefore
  has no general cutover signal on which to reconsider its view against the
  replacement topology. The next explicit view update still takes effect.
  Decide separately whether to expose replacement to consumers and what
  topology information should accompany it.
- **A crash before an inventory establishment's `Done` is durable leaves
  ghosts on every inventory-established provider.** The consumer commits a
  fusion walk (IMAP folders, Graph scopes), the process dies before the
  `Done` acknowledgement lands, and an object is deleted on the server
  meanwhile: the next attach walks the scope again, and the new inventory
  never names, so never removes, the object the consumer holds. Not
  snapshot-diff specific, and attach-time adoption of saved tokens cannot
  help (no durable row to descend from). A related coverage gap: when the
  walk's final page was acknowledged but not its `Done`, the page's row is
  not the live chain's depth 0 (`cursor::chain`), so a saved live token of
  the next batches is not adoptable either. Needs an authoritative-membership
  sweep on re-establishment (the reconciliation walk BUG-549 also asks for),
  or a chain link for a final page whose checkpoint the provider guarantees
  equal to its `Done` (IMAP `finish_inventory`, the DAV kernel). Filed from
  the snapshot-diff ghost work (`crates/sync/tests/snapshot_diff_ghost.rs`).
- **A registry replacement under an unchanged drive generation is not fenced
  per publication.** Public `Multiplexer::register_cursor` overwrites a
  scope's registry entry (`CursorRegistry::put_with_generation`) without the
  drive lease, a drive-generation advance or cancelling the drive token, and
  `publish_if_drive_generation_gated` checks only topology and delete
  generations. A live drive parked in scheduler admission across such a
  replacement still holds the leased entry's lane authority
  (`multiplexer/changes.rs` confirms the leased entry is still registered only
  at drive start) and can install over the replacement. Needs a per-scope
  entry revision checked under the registry lock at publication, advanced by
  the drive's own installs (codex spar, 2026-12-07). Engine paths are safe
  because deletion, classified restart and reattach cutover advance the drive
  or topology generation before store work; keep that ordering when wiring
  any new classified-restart ingress.
- **A retried acknowledgement from before a rootless chain restart can still
  rewind.** The lost-reply retry guard (`stored_row_covers`,
  `crates/sync/src/engine/writer/acknowledge.rs`) orders a retry only against
  a stored row of its own chain. A drive that steps past changes no receiver
  took starts a rootless chain, so a retry of a position from the old chain
  after a row of the new one committed carries no order and is written.
- **Process exit between an ingress retirement's registration and any durable
  effect** loses the retirement; no design closes it yet.
- **Retirement drains serialize every op on the writer.** `drain_retirements`
  (`crates/sync/src/engine/writer/retirements.rs`) resolves all registered
  ops in one writer turn, on the posted wake, the timed retry and at close, so
  one op whose store call hangs holds every other op and every queued request
  (cold review lateral, 2026-12-07). Per-op scheduling, or a bound on the
  invalidation await, would isolate a folder whose store call never answers.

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
- **A CalDAV patch moving a bound to a zone the body has no VTIMEZONE for
  writes a TZID nothing in the body defines.** `patch_to_ical`
  (`crates/caldav/src/ical.rs`) splices only VEVENT lines, so a start
  patched from Oslo to `America/New_York` is written
  `DTSTART;TZID=America/New_York` with no VTIMEZONE of that name (RFC 5545
  section 3.2.19 requires one); a server that does not know the name reads it
  by a guess. The writer's own check resolves it by the tz database. Fix:
  splice a `vtimezone_component` for a newly named zone the tz database
  knows (and decide what an unknown one gets). A bound keeping its own clock
  is not affected: it is written under the stored spelling. (CALDAVZONE
  spar.)
- **JMAP keeps stored recurrence keys across a named-zone series move.** A
  start that names a zone passes `refuse_rekeyed_overrides`
  (`crates/jmap/src/sync/calendar_mapping.rs`) whatever it changes, so a
  daily series moved from `09:00 Europe/Paris` to `10:00 America/New_York`
  (or from `09:00` to `10:00` within Paris) keeps its stored
  `recurrenceOverrides` / `excludedDates` keys and `until` as LocalDateTimes
  that may now name no occurrence: a cancelled meeting comes back, a kept
  inclusion adds one. Decide whether a kept key must follow the series (and
  be rewritten) or the write be refused unless the recurrence is restated.
  (JMAPRESCHED spar.)
- **A zoneless offset start's rule is refused wherever UTC changes its
  meaning; writing the offset as a zone would keep it.** JMAP and CalDAV
  write a zoneless offset start in UTC and now refuse a rule not proven to
  expand alike there (`rule_survives_rekey`), so `BYDAY=MO` from Monday
  `00:30+01:00` cannot be saved without a zone. A fixed-offset clock on the
  wire would carry it losslessly: a synthetic fixed-offset VTIMEZONE in CalDAV
  (the reader must then resolve it from the resource, which `parse_vevents`
  does not read today), `Etc/GMT-N` in JMAP for whole-hour offsets (fractional
  offsets have no IANA zone and JSCalendarbis drops custom `timeZones`). It
  reverses the "written in UTC" choice the keys and `UNTIL` conversion rely
  on, so it is a design change, not a fix.
- **A JMAP split-off's midnight key is typed by the row, not the series.**
  Accepted limit in `reference/types.md`: `recurrence_from_jmap` types a
  midnight `recurrenceId` by the split-off row's `showWithoutTime`, wrong when
  the instance's all-day mode differs from its series'. Closing it needs the
  base event's `showWithoutTime` (a lookup by `uid` the projection does not
  make).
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
- **A JMAP no-Sent-copy schedule cannot be rescheduled.** With
  `save_to_sent = Some(false)`, RFC 8621 s7.5 runs `onSuccessDestroyEmail`
  when the submission is created, so the schedule has no Email to resubmit;
  `reschedule_send` refuses it `Unsupported(RescheduleSend)` / `RequestShape`
  (still queued, still cancellable), and the `SendRequest::scheduled` doc
  tells a caller so before queueing. An Outlook user still expects to move
  the send time without keeping a Sent copy. Delivering both needs a durable
  owner of the scheduled payload (exact MIME, account, identity, envelope)
  until the schedule resolves - a consumer-owned store or a server-side
  holding mailbox somebody durably cleans up - so a reschedule can prepare a
  replacement Email before cancelling, and recover a confirmed cancel
  followed by a refused or uncertain replacement.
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

- **An account reset carries no consumer rebaseline requirement.** Both
  account-wide clears at attach (an unreadable cursor row, and since
  LEDGERWEDGE an unreadable ledger row) delete every snapshot baseline and
  saved-receipt root, so an object deleted on the server while the consumer
  still holds it is never reported: a fresh snapshot has no reason to emit
  the deletion. A successful attach does not certify the consumer's
  projection was rebuilt. Needs a durable "rebaseline owed" signal that
  survives a lost reply or a failed attach after the clear committed, and
  covers scopes no longer discovered. (LEDGERWEDGE spar.)

- **Receipt replay after a ledger discard can reopen operator decisions.**
  After attach discards an unreadable ledger, a saved change receipt handed to
  `attach_resuming` (or a later `SyncEngine::ack`) for a lineage-free scope
  imports its old observation as fresh unresolved debt, without the waiver or
  block an operator may have recorded on it. Documented at the attach heal and
  in `reference/sync.md`, not pinned by a test. Related: the receipt import's
  walk-generation floor raise (`raise_generation_floor`) has no overflow guard
  like the decoder's `GENERATION_CEILING`, so a receipt carrying a generation
  near `u64::MAX` can panic the next walk; it should be refused before it
  merges. (LEDGERWEDGE spar.)

- **An IMAP open can still wait behind a missing-UIDNEXT ceiling search, and
  fresh capacity is not ranked.** (The one-shot UIDNOTSTICKY walk is settled
  as a recorded limit: it spills rather than wait on its consumer, see
  `walk_held`.) Two residues, both designed in the IMAPWALK2 spar and not
  built:
  - `run_inventory` (`imap/src/account/inventory.rs`) runs the `UID SEARCH`
    series before `WalkSession` exists. A one-command `UID FETCH * (UID)`
    probe is the better shape, but the buffered `FetchConsumer` keeps every
    row for a `*` operand, so the probe needs its own consumer that takes the
    ceiling and routes flag-bearing rows to selection evidence (also on a
    refusal); a concurrent append makes the result a conservative ceiling,
    not the exact maximum; and an empty answer certifies zero only against
    an explicit empty-mailbox observation (SELECT's `EXISTS 0`), else fail
    or fall back to the search.
  - Fresh capacity (`pool.rs` `acquire_member`) is the FIFO tokio semaphore.
    Keeping the dialing caller queued and handing its dial to the best
    waiter inverts (a member returned to a waiter busy dialing strands in
    its inbox; `take_handoff` removes the waiter; `reserve_fresh` retires
    what it receives, so a dial handed to it cycles). The workable shape:
    the pool owns pending permit acquisitions and in-flight dials, waiters
    stay eligible for returns meanwhile, a completed dial goes to the best
    eligible waiter, reuse and reclaim are separate requests, failed dials
    are not retried on behalf of others. Cross-pool order (siblings, push,
    replacement) stays FIFO unless the arbiter moves to the shared budget.

- **A retained inventory walk holds its selection's gate while it waits on
  its consumer.** `walk_held` on a retained selection sends with a plain
  `tx.send().await` holding its lease (a read guard on the entry's gate).
  A hydration of an id the walk just emitted pins the entry, a hierarchy
  removal queues the retirement writer, and the hydration's read then waits
  behind that writer (tokio's lock is write-preferring), which waits for the
  walk, which waits for the consumer. Releasing the lease when blocked is
  not enough on its own: the walk must keep an independent minting pin
  taken before the lease drops (a `Redeem(Some(generation))` lease is not
  minting, so rotation could expire the entry between groups), and its
  terminal publication must commit at a point serialized with
  unpublication (reserve channel room with the gate released, then check
  the generation is still published and usable and enqueue Final and Done
  synchronously), else a send that resumes after an expiry publishes a dead
  generation's cursor. Lease admission racing removal (a redeemer queued
  behind a retirement writer for a generation already known dead) is a
  separate fairness gap. (IMAPWALK2 spar.)

- **A request's concurrency claim is held through credential waits and
  absorbed retry sleeps.** `net/src/request.rs` takes claims once before the
  first attempt and keeps them through token lookup and Retry-After waits up
  to `max_absorbed_wait`, so backfill can sit on a slot without wire progress.
  The Interactive reserve bounds the effect on opens; reacquiring per attempt
  would remove it but reshapes the deadline, refund and attempt-evidence
  contracts the RETRY item settled. Shared credential refresh is likewise a
  dependency outside the admission queues: an open can wait on a refresh a
  backfill request started. (PRIO spar.)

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

- **A membership refresh can relink an edge to a scope deleted meanwhile.**
  `link_discovered_memberships` snapshots the stream, then links: a scope
  deletion between the two removes the scope and its edges, and the refresh
  adds the edge back; an old incarnation's refresh can also link into the
  live registry after a cutover. Linking should be conditional on the source
  generation and target scope incarnation under the registry update boundary.
  Pre-existing; the deferred worker serializes its own refreshes. (ESTAB spar.)

- **A resumed fusion walk's barrier records no resume position.** Fusion
  starts `InventoryWalk` with no accepted position even when it was handed a
  durable resume cursor, so a barrier on the first resumed page records
  `resume_from: None` despite the acknowledged prefix (`multiplexer/fusion.rs`,
  `inventory_walk.rs`). Seed the bookkeeping from the admitted cursor, without
  granting completion proof. Costs repair work, loses nothing. (ESTAB spar.)

- **Net takes a request's concurrency claim before its first hold check.**
  `crates/net/src/request.rs` acquires the logical request's concurrency
  permits before the attempt loop reaches the `absorb_short_holds` check, so a
  known-held Graph `$batch` envelope can queue for mailbox capacity before it
  refuses, or sleep a short hold while holding capacity. It never dispatches
  into the hold. Deciding a known hold before claim acquisition, keeping the
  late dispatch check, would close it. (GRAPHHOLD2 spar.)

- **A mutation campaign can resubmit at once after a zero or elapsed hint.**
  Net floors its own waits at local backoff, but the terminal attempt does not
  sleep, and the campaign's `retry_delay` with an elapsed hint is zero
  (`crates/sync/src/recovery/plan.rs`, `mutation/campaign.rs`). A campaign
  floor (later of local backoff and the server deadline) would space
  resubmissions. (RETRY spar.)

- **Push-ask admission loses the refusal's budget identity.**
  `PushAskAdmission::refused_until` (`crates/sync/src/push/subscription.rs`)
  keeps the max of account and budget deadlines, so a refusal from budget A
  blocks a later ask that consumes budget B. Declaring the budgets a push ask
  consumes would allow keyed admission; keep the reservation and late-refusal
  ordering. (RETRY spar; the three throttle stores themselves were kept.)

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

### New capability

- **Observability residue (OBSERV, 2026-12-07).** Spans, events, trace
  context and the `metrics` feature landed (reference/net.md Trace context and
  Request telemetry, reference/sync.md Spans and metrics). Not built, each a
  product decision: (a) queued mutations and other work handed to an engine
  task do not carry the consumer's ambient `TraceContext` (it would need
  capture into the operation envelope at submission); (b) a recording hook so
  a consumer tracer creates bifrost's attempt spans and exports a real child
  tree (today bifrost forwards the consumer context as a non-recording
  intermediary); (c) a streamed response body's end (EOF, error, drop) is
  counted by no metric, only buffered drains are; (d) no sync counter for
  change batches published or backfill pages durably acknowledged: delivery
  has many publish doors and a page published is not a page acknowledged, so a
  correct count needs its own design; (e) IMAP and SMTP have no
  per-connection span (the socket protocols send no trace header but their
  sessions could still nest); (f) a consumer's `subscribe_push` and passthrough
  doors run in the consumer's task, so provider work they spawn nests under
  the consumer's span, not the account's.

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

- **A legacy IMAP switch away from a read-write selection still loses the
  previous mailbox's evidence.** Account SELECTs now leave the previous
  mailbox first (`ImapConnection::deselect_before_switch`: UNSELECT, else
  CLOSE after an EXAMINE). What remains ambiguous: a read-write selection
  (after a mutation lane) on a server with neither UNSELECT nor
  CONDSTORE/QRESYNC/IMAP4rev2, and a refused deselection. Replacing the
  member (`PooledConn::replace_selected_member`) would close it but was not
  built: it leaves the checkout empty when the replacement fails (callers
  read `conn.connection()` after a SELECT error, `get.rs` and
  `retained.rs`), and callers that sampled `bytes_in()` before the SELECT
  would subtract the old connection's counter from the new one. A
  preparation step that takes the checkout by value after the retained
  rechecks and returns a usable checkout or an account-side acquisition
  error is the shape. The alternative is conservative reconciliation of
  both candidate folders (explicit flag checks under each one's epoch).
  (IMAPWALK2 spar.)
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

- **An id named both as an entry and as a removal on one inventory page has
  no order.** `publish_inventory` lays entries before removals; Graph delta
  splits values and tombstones into separate vectors
  (`crates/graph/src/account/delta.rs`), so provider order between the two
  is lost. The consumer contract (reference/sync.md, "Inventory entries")
  now says the layout is not evidence; preserving provider order, or
  reconciling the conflict at the producer, would make it so. Found by the
  inventory-content spar.

- **Raw IMAP submission ignores `Resent-*` routing.** The envelope comes from
  From/Sender/To/Cc/Bcc (`HeaderMap::submission_envelope`) even when the raw
  message carries a resent block (RFC 5322 section 3.6.6), so a resend goes
  to the original recipients. Raw submission is an original submission today
  (reference/imap.md, Submission); supporting resend means routing from the
  newest resent block only. `Resent-Bcc` is already stripped from the wire
  copy. Found by the spar on the Bcc-stripping entry.
- **Coalesced acks can make an incomplete baseline durable.** A consumer that
  acknowledges a later change page without committing a walk's earlier pages
  can leave the store holding a cursor past rows it never committed, so the
  next attach adopts that baseline as complete. This affects every walk, not
  only reattach. Needs a ruling on whether an ack covers the pages before it,
  or whether the engine must refuse a later ack until the earlier pages are
  committed.
- **A parked, unclassified restart condemnation is forgotten at detach.**
  A classified restart now retires the change lane durably at ingress
  (`invalidate_scope` under a retirement op), so only a `Restart` parked
  under a pause or capacity decline that never ran before the detach still
  lives only in the slot's memory (`DeferredScopeRepairs` in
  `crates/sync/src/engine/recovery/parked.rs`) and hands the next attachment
  the condemned row to resume. It cannot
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
- **`HealAccount`'s `bad_boundary_batches` and `live_checkpoint_batch` knobs
  are now set by no test.** `crates/sync/tests/common/recovery.rs`: the two
  external tests that enabled them moved in-crate
  (`crates/sync/src/multiplexer/drive_tests.rs`) when the public
  `drive_changes_stream` was removed, so every constructor passes `None` /
  `false`. Delete the knobs and their stream arms. (NARROW lateral.)

- **`record_proof` still scans within one bucket** (low, performance). Both
  halves are indexed now (`ProofIndex` for discharge, the target index for
  retention), but a target can still scan its whole bucket (same scope, same
  coordinate kind, same UIDVALIDITY for UIDs), and
  the retention sweep's `PageRange` / `ProviderRegion` arms scan their scope's
  targets. Fine while one scope holds few same-kind proofs; revisit if a
  provider makes one bucket large.
- **EWS folds `ErrorInternalServerTransientError` into a streaming-named
  code for every operation** (low). `SoapFaultCode::parse`
  (`crates/graph/src/ews/mod.rs`) maps it to
  `ErrorStreamingSubscriptionInvalid`, and the shared `check_response_error`
  / `check_soap_fault` scans apply to FindFolder, FindItem, GetFolder,
  GetItem and the writes too, so a transient server error on any of them
  reaches the account boundary under a variant documented as "the worker
  reconnects and creates a fresh subscription". The resulting
  `Server(Unavailable)` is retryable either way; the naming and the
  classification's evidence are what is wrong. Found by the GRAPHEWS scout.
- **A failed disposal DELETE of a withdrawal pass waits for another
  subscribe or close** (low). When a restoring withdrawal pass's install is
  refused (superseded or retired) and the DELETE of the row it created
  fails, the row stays as unleased debt (`reconcile_scopes`,
  `crates/graph/src/account/push/webhook.rs`). The pass's own retry walks
  intents and no longer sees it, so it waits for the next subscribe of the
  resource or any close of the factory, exactly like a subscribe's failed
  rollback. Whether an open account should sweep unleased debt on its own
  timer is a separate decision. Raised by the GRAPHEWS cold review.
- **`subscribing_on_a_closed_account_creates_nothing` does not pin its
  guard** (low, test bite). Removing the early `shutdown` refusal in
  `subscribe_graph` still passes: `create_and_register` refuses on the token
  after taking the locks, with the same zero wire attempts. The test pins the
  no-I/O outcome, not refusal before the lock wait. Raised by the GRAPHEWS
  cold review.
- **`reference/sync.md` says `close()` deletes no server-side
  subscriptions** (low, docs). Its reopen-teardown paragraph states that
  `close()` does not delete server-side subscriptions, so a forgotten handle
  is an orphan until the provider expires it, while Graph's `close()`
  retires its webhook rows and EWS ids (`reference/graph.md`, "`close()`
  certifies push cleanup"). Whether the sentence is meant generically needs
  rewording at the sync side. Found by the GRAPHEWS scout.
- **Other crates hold the push lane lease across the terminal yield.**
  `crates/jmap/src/sync/push.rs`, `crates/google/src/account/push.rs` and
  `crates/imap/src/account/push.rs` each keep `_lease` from
  `LaneLease::try_claim` for the whole `stream!` body, so a consumer that
  keeps an ended session stream while opening its replacement gets "already
  driven". Graph now runs its sessions through `push::leased_session`, which
  drops the body and then the lease before yielding the terminal item; the
  helper could move to bifrost-types and serve all four.

- **`scheduled_sends_list` is served by JMAP only.** The door exists on
  `Account` (default `Unsupported(ScheduledSendsList)`, no capability flag)
  and JMAP walks every Submission owner (`reference/jmap.md`). Still to do:
  Graph (the Outbox's deferred-send messages, once its handle is a confirmed
  queue identity, see the Graph scheduled-send entry), IMAP (no listing for
  FUTURERELEASE; refusal is correct) and Gmail (no scheduled send); and a
  `SyncEngine` passthrough in `crates/sync/src/engine/passthrough.rs`, which
  forwards no new trait method automatically. The passthrough must land with
  a ledger vocabulary bump: `AccountOperation::ScheduledSendsList` took
  ledger tag 83 without advancing `wire::ledger::VOCABULARY_VERSION` (19) or
  gating its decode, because the bump forces the sync ledger version
  (compile-time assert in crates/sync). No engine path records the operation
  today, so the tag cannot reach a stored ledger yet. The graph, google and imap
  capability contract tests still assert `scheduled_send` gates cancel and
  reschedule; that holds for their implementations but is no longer the
  shared contract (`PimMethodSupport::scheduled_send` doc), so their comments
  want rewording.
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
- **JMAP scheduled sends could recover an unnamed submission id from
  `createdIds`.** Both send doors now ask for `createdIds` and read the
  Email's entry (`submitted_email_id`, `crates/jmap/src/sync/pim/submission.rs`),
  but a scheduled send whose submission create answered no id is still
  `ScheduledUnidentified`, though the map's `submit0` entry could name the
  handle the user needs to cancel or reschedule it. Same contradiction rules
  as the Email entry. (JMAPRESCHED.)
- **JMAP failure records could name the staged Email from `createdIds`.** A
  send whose submission went unanswered or was refused builds its record from
  the create answer alone (`email_leg`); when that answer named no id, the
  map's entry could identify the Email the user may need to find in Drafts.
  A refused submission's cleanup destroy needs its own proof this request
  created that Email before it trusts the map. (JMAPRESCHED spar.)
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

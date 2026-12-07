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

- **A DAV server with counter sync tokens may resume a recreated collection
  from its orphaned row.** A lost ingress retirement leaves the deleted
  scope's row; IMAP (UIDVALIDITY) and the never-reusing id providers reject
  or never meet it (`SyncControl::retire_at_ingress`), and a DAV server is
  meant to reject a token it did not issue for the collection (RFC 6578). A
  server whose tokens are a per-collection counter restarted by a recreate
  (suspected of SabreDAV-family servers, not verified) may instead answer an
  old token newer than its own with an empty change set, so the recreated
  calendar or address book would sync nothing until its counter passes the
  old one. Needs a live check against such a server; a fix would compare the
  collection's current `DAV:sync-token` to the cursor's on resume where the
  server's tokens are known to be ordered.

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

- **EWS public folders: does `FindItem` page on the internet article
  number?** A dense window (1,000+ rows of one segment stamped within one
  second, as bulk imports and migrations do) is read on
  `PR_INTERNET_ARTICLE_NUMBER` (`0x0E23`, `window_walk` in
  `crates/graph/src/account/public_folder.rs`). On a live public folder,
  including a bulk-imported one: does every item carry it, unique within the
  folder and fixed while the item stays; does `FindItem` project it as an
  `Integer` extended property, sort on it and restrict on it with
  `IsGreaterThanOrEqualTo` and `Exists`; and does a negated `>=` on a sort
  time complement the same `>=` exactly? A no anywhere leaves a dense window
  at the crate's limit (fail-safe, not a skip), and the walk then needs
  another unique key.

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
- **Graph EWS public-folder keyset walk: unverified server assumptions.**
  Repair, establishment and the full scan of a public mail folder now read by
  keyset (`keyset_walk`, reference/graph.md "EWS public-folder rebaseline"),
  resting on: every item carries `DateTimeCreated`; neither
  `DateTimeReceived` nor `DateTimeCreated` changes while a row stays in the
  folder, and a row never gains or loses `DateTimeReceived`; an ascending
  sort with a `>=` restriction on either is consistent across queries within
  the one-second step-back (no rendering that rounds up by more); a
  cross-folder move gives the item a new `ItemId`. Probe each on a live
  Exchange Online and on-premises public folder. The older fence idea
  (`PidTagLocalCommitTimeMax` plus `PidTagDeletedCountTotal` via
  ExtendedFieldURI on GetFolder, equal before and after a walk) would let a
  repair claim one state; whether EWS returns them on a public folder and
  whether equality certifies an unchanged mail projection are also unprobed.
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

### Engine behaviour

- **A cursorless scope can hold a bounded push slot a healthy sibling
  wanted, and push re-admission has no trigger for scopes that gain a cursor,
  return, or stop being refused.** Reattach asks push for every discovered
  intent scope, including one its establishment skipped
  (`crates/sync/src/engine/reattach/transaction.rs`, the RECREATE / RETRY
  asks), because withdrawing it would lose push for good on establishment
  paths that never call `push_restore_scope`. Under IMAP's IDLE budget that
  scope can take the slot a later healthy scope needed, which then polls.
  Push re-admission (`engine/reattach/readmit.rs`) now re-asks owed coverage
  and held or stalled RETRY scopes between reopens when the reopen knows when
  to ask again, but only scopes that have a live cursor at that moment; a scope
  that gains a cursor later, one that returns to discovery during a steady
  attachment, and one refused with no hold are asked again only by a reopen.
  Withdrawing cursorless scopes from the asks becomes safe once every
  establishment path that installs a live cursor wakes re-admission; that
  hook (and a definitive-refusal eligibility rule) is the remaining work.

### New capability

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

## 5. Low priority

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

- **A live change-cursor write already inside the store can outlast a
  scope retirement.** Where retirement has no durable ingress ordering point,
  a live establishment or acknowledgement write, or a reattach commit's
  pardon, can already be inside the store when the scope retires in memory.
  A process exit before the queued purge is durable can leave an unmarked row.
  Closing this window requires ordering retirement durably against in-flight
  store writes. The caller's baseline epoch fences writes that have yet to
  enter the store.
- **Graph does not list scheduled sends.** `Account::scheduled_sends_list`
  is served by JMAP and forwarded by `SyncEngine::scheduled_sends_list`;
  IMAP, Gmail and DAV refuse it by the trait default, which is correct (no
  queue they can list). Graph still inherits the refusal: listing the
  Outbox's deferred-send messages waits on its handle being a confirmed queue
  identity (see the Graph scheduled-send entry, owner-deferred).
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

## Coverage gaps from the October 2026 hunt

Not findings; areas the hunt did not reach in depth, for the next pass.

- Graph: public-folder EWS, autodiscover, cloud upload and search.
- Sync: `cursor/coverage.rs`, `cursor/ledger.rs`, `cursor/ledger_envelope.rs`,
  `backfill/*`, `engine/lane.rs` and `repair.rs`, the largest files.

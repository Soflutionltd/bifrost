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

## 3. Blocked on downstream

- **Retire `RATATOSKR_TEST_GCAL_ENDPOINT`.**
  `GoogleAccountFactory::with_calendar_api_base` exists and takes precedence.
  The environment variable was KEPT on purpose: `ratatoskr` and `sæhrimnir`
  both set it, and deleting it would not fail their builds - it would silently
  point their test traffic at the real Google Calendar API. Once both have
  migrated, delete `default_calendar_base` and have the constructors take
  `CALENDAR_API_BASE` directly. That removes the last `std::env::var` read in
  the workspace and the last place a bifrost crate names a downstream
  consumer.

## 4. Owner rulings

Product, API-shape and error-model decisions. None is a live defect on its
face.

### Recurrence date keys

- **`EventRecurrence::rdate` / `exdate` have no defined syntax or clock.**
  `crates/types/src/calendar.rs` documents them as RFC 5545 text forms
  (`20260603T090000`), but JMAP reads and writes them as JSCalendar
  LocalDateTime override keys (`2026-06-03T09:00:00`) copied verbatim
  (`recurrence_overrides_from_shared`), and neither side says whose wall clock
  a key is in. A start written on another clock than the caller spelled (an
  offset start projected into its zone or `Etc/UTC`) is therefore refused
  while keys ride with it (`refuse_rekeyed_overrides`), rather than rekeyed.
  Ruling wanted: the key syntax and clock basis across providers, after which
  JMAP can rekey instead of refusing.

### Search semantics

- **Gmail `Body` is free text, wider than the shared contract.**
  `crates/google/src/account/query.rs`. Gmail has no body-only operator, so
  `SearchFilter::Body` (and a stored `FilterCondition::Body`) is a quoted-if-
  needed bare term, which Gmail also matches against headers such as the
  subject. A subject-only hit satisfies `Body("invoice")`, and beneath `Not` it
  drops a message the user expected; a stored rule can fire on it.
  `crates/types/src/search.rs` says a leaf is "never approximated by a search
  over a different field". Kept because refusing would remove body search from
  Gmail accounts (a capability removal) and Gmail's own UI searches message
  text the same way; documented in `reference/google.md`. Ruling wanted:
  keep and amend the shared contract, refuse `Body` on Gmail (raw queries
  still reach Gmail-wide text), or refuse only beneath `Not` and in stored
  rules.

### Error model and published surface

- **Whether "maybe sent" becomes an `Ok` receipt state for all providers.**
  Today every provider returns `Err` for a send of unknown acceptance (IMAP's
  SMTP facade with a per-recipient target-local partial-commit record, Graph
  through `send_progress_error`). An `Ok` "acceptance uncertain" receipt would
  be a cross-provider `SendReceipt` change; unbuilt unless the consumer wants
  that UI state.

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
- **Send-path preflight reads carry non-idempotent recovery.** `role_mailboxes`
  (`crates/jmap/src/sync/pim/containers.rs`) runs its `Mailbox/get` stamped
  with the send's own operation (`Send`, `DraftSend`), so an unanswered or
  transport-dropped read before any submission derives the reconcile-first
  recovery of a possibly completed send, though retrying is safe. Found by the
  cold review of the typed receipt id; pre-existing.
- **Decide how JMAP should support rescheduling without a Sent copy.**
  Verified in `crates/jmap/src/sync/pim/submission.rs`. With
  `save_to_sent = Some(false)`, RFC 8621 section 7.5 applies
  `onSuccessDestroyEmail` when the submission is created. The queued
  submission survives and can be canceled. Reschedule requires a readable
  Email to create a replacement, so an explicit Email miss fails preflight
  before canceling the original. The existing send and reschedule tests pin
  those two wire behaviors. An Outlook user expects to move the send time
  without keeping a Sent copy. Supporting both requires deciding where to
  retain the Email and how to durably establish when to clean it up, including
  when the provider removes the submission record. The alternative is to
  expose a cancel-only schedule on the receipt while preserving its cancel
  capability. The current behavior remains pending that decision.
- **A JMAP send's leftover staging Email has no routable handle on the
  receipt.** When the implicit `Email/set` refuses or does not confirm the
  Sent move, the created/imported Email (or, for `draft_send`, the submitted
  draft, which now looks sendable) may remain in Drafts with `$draft`; when it
  refuses or does not confirm the `save_to_sent = false` destroy, the staging
  Email may survive. The receipt says
  `NotFiled` / `Uncertain` / `NotRequested` and the destroy case is only logged
  (`implicit_sent_copy` in `crates/jmap/src/sync/pim/submission.rs`). The
  receipt id is `SubmissionRef::Message` of that Email in those cases, so a
  primary-account consumer can address it, but nothing says it needs cleanup. Reusing `DraftDiscardFailure` was rejected:
  no discard was attempted on the move path, and `draft_discard` routes only
  through the primary draft account, so a foreign send-as staging Email cannot
  be addressed by a `DraftHandle`. Decide whether `SendReceipt` grows a field
  naming the retained or possibly retained Email with an owner-preserving
  handle, distinguishing refused, uncertain and failed-destroy.
  **Recommendation (owner unsure, not endorsed; not a ruling):** an optional
  `SendReceipt` field naming the leftover Email by a properly typed,
  owner-preserving handle (typed like `bifrost_types::SubmissionRef`'s
  members, no implicit conversion to `ObjectId`), with state
  `Retained` / `PossiblyRetained` / `DestroyFailed`, so a sent message never
  sits sendable in Drafts unseen. The low-priority `.ok()` staging-Email entry
  would fold in as the same record on the failure path. Revisit with the owner.
- **A forward-proxy 407 does not latch, so plain-http automatic callers can
  still re-send the refused proxy password.** Net now latches a CONNECT-refused
  proxy credential (`crates/net/src/proxy.rs`, `Routing`), which holds every
  automatic caller sharing the Net on HTTPS routes and upgrades. A 407 that
  arrives as a response to a plain-http request (`Error::ProxyAuthenticationResponse`)
  stops that request but deliberately does not latch: a proxy chain can relay
  a 407 for one destination while the first hop accepts the credential, so it
  cannot be attributed to the credential net sent. The orphan retrier,
  Registration lane reruns and reopen can therefore re-send the password on a
  plain-http route at their own cadence. Closing it needs either an explicit
  deployment contract ("this forward proxy is the only authenticator") or
  transport-level attribution of the challenge. Plain-http mail origins are
  rare in enterprise deployments; weigh before building.
- **Moves, copies and renames still derive DedupeByClientId on a
  PartialResponse.** The destroy family dropped it
  (`AccountOperation::reconcile_dedupes_by_client_id`); `BulkMove`,
  `MoveThread`, `AddToContainer`, `RemoveFromContainer`, `ContainerRename` and
  `ContainerMove` kept it, so an ambiguous move is still never reasserted.
  Some of these can duplicate (IMAP's COPY-based move fallback), others
  cannot (label add/remove, rename by id). Decide per operation; the
  predicate is the one place to change.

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

- **JMAP `draft_send` refuses an origination instant.** `Account::draft_send`
  takes one and IMAP and Gmail honour it, but JMAP refuses a `Some` as
  `Unsupported(RequestShape)` because the stored Email's `sentAt` is
  immutable. Honouring it needs a replacement-Email design: create a copy
  with the queued `sentAt`, submit that, and decide what happens to the
  original draft (destroy after a confirmed submission, or keep it until
  then) and how a failure between the legs is recorded and recovered.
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

- **Graph bulk mutation streams lose acknowledged per-item outcomes on drop.**
  `bulk_mutation_stream` yields a chunk's outcomes only after `submit_batch`
  returns. For the per-item EWS writes (public flags, destroy, moves) a
  stream dropped after item A's write was acknowledged but before the chunk
  finishes loses A's verdict; a mixed move into a Graph mailbox widens the
  window past the last write by the optional replacement translation. The
  REST `$batch` lane has the same shape at chunk granularity. A fix changes
  the chunk contract (one Batch per chunk, metering) for every bulk op, so it
  needs its own ruling. Surfaced by the link 4 mixed-move spar.

- **IMAP data-session event queues are never drained.** Only push sessions
  read `ImapConnection::next_event`; on a pooled data session or a retained
  selection every response a consumer declines (an unsolicited EXPUNGE during
  a SEARCH, a FETCH during NOOP) fills the 256-slot channel and is then counted
  into a `QueueOverflow` nobody reads. Draining at checkin was refused under
  bz bifrost#9: nothing records which selection a queued response belongs to,
  and a SELECT flattens the old mailbox's pre-`[CLOSED]` data into the same
  queue as the new one's (an `A` FETCH before `[CLOSED]` and a `B` VANISHED
  after it would both be woken as `B`). Building it needs per-response
  selection provenance at the driver's response router, then a sink like
  `account/wakes.rs` with the same per-folder spacing; EXISTS and RECENT
  would need a guard against servers that send them on every command, or
  every sync pass would wake its own folder.
- **Basic folders could verify flags on attributable evidence.** A Basic
  changes pass reads flags only from SELECT's opportunistic FETCH rows, so an
  out-of-operand FETCH that wakes a Basic folder (`account/wakes.rs`) brings
  forward a pass that cannot see the flag change. A request-to-verify bound to
  the folder incarnation and UIDVALIDITY, kept pending until a successful pass
  fetches FLAGS for the named live UIDs, would surface it without building an
  `Updated` from an uncertain UID (which `basic_updated_change` turns into a
  cursor invalidation). New capability on top of the documented Basic
  limitation; needs a ruling.

## 5. Low priority

- **The Gmail container-query test exists twice.**
  `container_queries_share_case_insensitive_system_vocabulary` is defined
  byte for byte in both `crates/google/src/account/pim/search.rs` and
  `crates/google/src/account/filters.rs`, while `container_query` lives in
  `crates/google/src/account/query.rs`. One copy beside the function it pins
  is enough; the other only doubles the edit when the label encoding changes.
- **The shared calendar rights fields carry no meaning.**
  `Calendar::can_create_events`, `can_update_events` and `can_delete_events`
  (`crates/types/src/calendar.rs`) have no doc comment. JMAP now derives all
  three from the event write rights and keeps `mayDelete` (deleting the
  calendar itself) out of them; nothing in the shared type says that a
  provider's calendar-delete right is not an event-delete right, so a
  provider mapping could repeat the old JMAP mistake unchallenged.
- **IMAP out-of-operand evidence is lost when its command fails.** Every
  successful data command now wakes on out-of-operand rows (reference/imap.md
  "Scope wakes from data commands"). Two failure shapes still drop it: a
  native `UID MOVE` or a `UID EXPUNGE` that reports removals and then a tagged
  `NO` surrenders them to the undrained event queue (the same attribution
  decision as the queue-drain entry above; carrying them out beside the
  refusal would need `Finalized::failure` to return data), and a no-MOVE
  fallback whose STORE succeeded but whose `UID EXPUNGE` failed returns
  `Error::MoveFallbackIncomplete`, which does not carry the STORE's rows.
  Both fall back to ordinary polling. The `draft_send` draft FETCH
  (`account/compose/mod.rs`) now wakes too, but no transcript pins it: the
  scripted draft-send helper hard-codes its FETCH answer.
- **An IMAP DKIM-signed draft whose signature covers Bcc breaks on send.**
  `draft_send` finalization leaves a `DKIM-Signature` draft verbatim, but the
  SMTP copy still has its Bcc stripped (`strip_bcc_header` in
  `crates/imap/src/account/compose/headers.rs`), which invalidates a signature
  whose `h=` covers a present Bcc field. The same holds on the raw lane. Needs
  a ruling: keep stripping (privacy wins, signature breaks), refuse such a
  message, or send it with the Bcc field intact.
- **Two header splitters still run their own blank-line scan.**
  `bifrost_mime::split_header_block` is now the submission split, but
  `split_entity` (`crates/mime/src/wire.rs`) repeats the tolerant parser's
  rule and `splice_headers` (`crates/jmap/src/sync/pim/draft_edit.rs`) walks
  lines itself, as does Gmail's date restamper
  (`crates/google/src/account/pim/compose.rs`), which refuses an unsigned
  draft without a real LF or CRLF separator. Each has its own policy for a
  missing separator; folding them onto the shared scan needs those policies
  stated first.
- **bifrost-smtp and bifrost-mime mint Message-IDs under different literal
  policies.** The smtp builder fails `InvalidInput` for a domain-literal author
  unless the caller supplies `message_id_domain`; `generate_message_id` falls
  through to the account default, then `localhost`. Pick one rule for a
  literal author, or state why the builder, with no account default, differs.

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
- **A Graph webhook release holding the factory-shared exchange can stall a
  reopen's RECREATE ask.** Graph runs a delete in a spawned task holding the
  webhook exchange every account from the factory shares
  (`crates/graph/src/account/push/webhook.rs`), so a delete the reattach
  stopped waiting for can still hold it when the retry's RECREATE ask needs
  it. The ask is now bounded, so this costs an aborted attempt (and holds the
  account's ask slot until the subscribe answers) rather than a wedged reopen;
  if the old-handle teardown also needs the exchange, a restart can still
  exhaust and pause. The fix is Graph's: not holding the shared exchange across
  a release the engine no longer waits for.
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

- **`record_proof` still scans within one bucket** (low, performance). Both
  halves are indexed now (`ProofIndex` for discharge, the target index for
  retention), but a target can still scan its whole bucket (same scope, same
  coordinate kind, same UIDVALIDITY for UIDs), and
  the retention sweep's `PageRange` / `ProviderRegion` arms scan their scope's
  targets. Fine while one scope holds few same-kind proofs; revisit if a
  provider makes one bucket large.
- **Graph `close` cannot certify late EWS releases.** A `PushTasks::join`
  covers the tasks tracked when it starts and gives up waiting after five
  seconds while the tasks keep running; a Subscribe answered after close
  tracks its release later, collected only by a later close. Certifying all
  account cleanup would need Graph to own admitted subscription creation
  through release, plus an explicit timeout outcome. Rule on whether that is
  wanted.

- **JMAP bare ids follow whichever account is primary at open, for mail and
  PIM alike.** A bare id means "the family primary" (`Registry::object` for
  mail, `sync/pim_route.rs` for contacts and calendars), resolved against the
  primary of the current open. If a reopen finds a different primary, a
  persisted bare id names an object in the new account; on a native-id
  collision it is a different object, and a version minted by that read then
  passes a versioned write too. Fix shape: owner-qualify every id, primary
  included, resolve qualified ids against the current primary plus held
  shares (so a demoted former primary still routes if access remains), and
  invalidate legacy bare ids rather than guess. This re-keys every id a
  consumer has stored, so it wants its own ruling. Documented as a known limit
  in `reference/jmap.md` ("Shared address books and calendars") and at
  `pim_route.rs`. New Email ids returned from a separate Submission account
  carry that owner. Older bare receipt ids still follow primary Mail.
- **Lateral findings from the review of the design-hunt batch, unverified.**
  Each wants its own check and, where marked, a ruling.
  - SMTP: a rejected batch DATA reports per-recipient RCPT rejections. Batch
    sends have no BDAT entry point (ruling).
    **Recommendation (yardstick, not a ruling):** batch DATA rejection is
    reported against every recipient of that batch as a message rejection,
    not as their RCPT results. BDAT for batches: build when CHUNKING is
    advertised (it is the better path for large mail).
  - sync: the operator-override warning moved from `user_safe` to
    `support_only` (ruling). **Recommendation (yardstick, not a ruling):** keep `support_only`. An
    operator override is admin configuration; an enterprise user is not shown
    their IT department's tuning, and support is.

- **Calendar range reads have no viewer timezone.** Now that CalDAV and JMAP
  project floating (and JMAP zoned) times as bare wall clocks, a range query
  still selects floating events against UTC: CalDAV sends no
  `CALDAV:timezone` in the calendar-query (RFC 4791 s7.3), and JMAP sends
  `after`/`before` under the default `Etc/UTC` query `timeZone`
  (`jmap_utc_filter_time`), so a zoneless or zoned caller bound is read as
  UTC wall clock. A floating 23:30 event can be selected into, or out of, the
  wrong day for a non-UTC viewer, and the post-hydration range guard cannot
  recover a row the server excluded. Wants a viewer-timezone input on
  `EventRange` (or the range call) threaded into both queries.

- **No persistence contract for a `ChangeCursor` held outside the engine.**
  bifrost#3 offered it as the alternative to the UID polling surface; the
  surface landed instead. The cursor codec lives in bifrost-sync and nothing
  documents how a direct `Account` consumer persists and migrates a cursor.
  Design work, no consumer asking today.

- **A refused JMAP send drops an unanswered Email create or import.** In
  `send_message` / `send_raw_message` the failure branch reads the Email
  result with `.ok()`, so an Email create answered in neither map, beside a
  proven submission refusal, becomes `email: None` and `failed_submission`
  returns the bare refusal: nothing records that a staging Email may exist.
  The same `.ok()` swallows an Email created with no usable id (the
  `require_created_email_id` MissingField leaf), where the Email certainly
  exists.
  Recording it needs an uncertain, unidentified staging-Email step, which sits
  next to the owner-ruling entry on leftover staging Emails having no
  routable handle.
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

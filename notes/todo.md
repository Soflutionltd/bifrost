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

- **A reattach guard dropped off-runtime restores orphans without the lock
  even when a runtime exists.** `crates/sync/src/engine/reattach/guard.rs`,
  `ReattachGuard`'s `Drop`. It picks the no-runtime branch with
  `Handle::try_current()`, which only says whether the DROPPING thread has a
  runtime entered. A guard dropped on a plain thread while the engine's
  runtime is live (a future moved to and dropped on a non-runtime thread)
  skips the deletes and the owed close, and restores the handles unlocked, so
  a reattach on the runtime between its snapshot and its `replace` can erase
  them. The branch's comment assumes no runtime means nothing concurrent. A
  fix would capture the runtime `Handle` when the guard is built (always
  inside the reattach's async body) and always spawn on it.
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
- **A prior attachment's change receipt replayed after a newer persist can
  rewind the durable cursor (unverified, reported by a review).**
  `crates/sync/src/cursor/coverage.rs` (receipt replay fallback) and
  `crates/sync/src/engine/writer/acknowledge.rs`. Claimed shape: two cursor
  positions p1 and p2 of one scope, a receipt for p1 retained from a prior
  attachment, p2 persisted by a fresh attachment, then p1 replayed before any
  fence the fresh attachment raises; the replay lookup deliberately does not
  apply the fresh attachment's persisted watermark to a foreign receipt, so
  the writer's fallback can persist p1 over p2. Across a scope lineage begin
  the replay is now refused (`AckRejection::RetiredLineage`); within one
  lineage it is still open, and a same-identity restart keeps its lineage. Verify
  with a hermetic writer test before fixing; if real, the durable write needs a
  position bound within the lineage (or the receipt an attachment-epoch bound
  the store compares).
- **A reattach makes a freshly established cursor durable before the
  consumer commits the walk that produced it.** `crates/sync/src/engine/reattach/transaction.rs`
  (`newly_established` -> `ReattachInsert`) and `crates/sync/src/multiplexer/fusion.rs`
  (`finalize` installs the terminal cursor once its publication reached a
  numbered receiver). The staged cursor is written through the writer before
  the consumer acknowledges the inventory pages it concludes; a process exit in
  between leaves a stored cursor the next attach adopts as `Ready`, past a
  baseline the consumer never committed. Predates scope lineages; since they
  landed the stored cursor also matches its lineage, so nothing condemns it.
  Reported by a cold review of the lineage change; verify with a hermetic
  test (insert, crash before the terminal ack, reattach) before fixing.
- **Graph push expiry figure is unverified.** `reference/sync.md` (push
  section: up to seven days for Graph basic notifications) and
  `notes/bugs.md` BUG-190 ("seven-day expiry we request"). The engine comment
  that said 24h no longer states a figure. Check Graph's current subscription
  lifetime limits against what `crates/graph` actually requests, and reword
  the reference so the figure is not hard-coded where it can drift.

## 2. Blocked on a live probe

Nothing hermetic can settle these.

- **Graph REST move: does `ErrorItemNotFound` name the source only?**
  `crates/graph/src/account/mutate.rs` `skips_absent_write` files a move
  answered with native `ErrorItemNotFound` as `Skipped` (subject gone), on the
  premise that only the source's absence produces that code and a missing
  destination answers otherwise. If Graph answers `ErrorItemNotFound` for a
  destination folder that does not exist (or is not addressable, such as a
  public folder's bare EWS id sent to REST), a move into it reports a false
  "already gone" and the message stays where it was. Surfaced by the
  public-folder write spar. Needs a live probe of `/messages/{id}/move` against
  a deleted destination; if it fires, absence needs independent source
  evidence (a by-id read) before `Skipped`.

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

### Error model and published surface

- **Whether "maybe sent" becomes an `Ok` receipt state for all providers.**
  Today every provider returns `Err` for a send of unknown acceptance (IMAP's
  SMTP facade with a per-recipient target-local partial-commit record, Graph
  through `send_progress_error`). An `Ok` "acceptance uncertain" receipt would
  be a cross-provider `SendReceipt` change; unbuilt unless the consumer wants
  that UI state.

- **JMAP send ids are bare when the Submission account is not the primary Mail
  account.** All three sends (and `draft_*`) run on the session's primary
  Submission account, but hand back bare native ids: `SendReceipt::id`
  (`SubmissionRef::Message`), `SentCopy::Filed`, and the draft handles. Id-only
  readers route a bare id to the primary Mail account (`Registry::object` in
  `crates/jmap/src/sync/registry.rs`), so where the two primaries differ a
  lookup misses the Email or, on a native-id collision, finds another message.
  `reference/jmap.md` already notes draft editing follows the Submission
  account to match `draft_send`'s bare namespace. Decide whether such ids get
  an owner qualification the registry can route (the Submission account is not
  a `shared` slot today, so foreign encoding alone would route it `Departed`).
  Found by the cold review of the typed receipt id; pre-existing.
- **JMAP `draft_send` submits any Email its handle names.** JMAP accepts a
  submission of any Email (RFC 8621 s7.1) and a successful `draft_send` keeps
  the Email id while moving it to Sent, so a stale handle re-sends a message
  already sent; IMAP refuses non-Drafts handles (`reference/imap.md`). A
  sparred fix: read the handle's `keywords` first and refuse
  `Request(Malformed)` without `$draft` (case-insensitive, failing closed on a
  server that drops it), `NotFound` when absent, with the read's errors
  stamped `idempotency_override(true)` since nothing was written. It cannot
  stop two concurrent sends of one draft (JMAP cannot condition the submission
  on the read), nor a later send after a filing that left `$draft` set.
  Found by the cold review of the typed receipt id.
- **JMAP `draft_send` cannot honour a declined Sent copy.** The per-call
  `save_to_sent = Some(false)` is a documented provider limit on JMAP
  `draft_send` (the draft is filed anyway; `reference/jmap.md`), because the
  decline means destroying the caller's own Email. Doing it safely needs: the
  `$draft` preflight above; destroy only when Drafts is the Email's only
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
  filed, in which case the DELETE removes a Sent item or 404s). Decide what
  evidence cancel needs (MS-OXOMSG queued-submission semantics) and whether
  the handle should be re-read after send. Pre-existing; the typed handle only
  made it visible. Found by the cold review of the typed receipt id.
- **Smaller receipt-id edges.** A JMAP Sent move answered `notFound` yields
  `SubmissionRef::Correlation` (the Email is gone) while `implicit_sent_copy`
  still says `NotFiled { MoveRefused }` with a "may remain in Drafts" warning
  (`crates/jmap/src/sync/pim/submission.rs`), so the receipt contradicts
  itself. And Gmail's send paths wrap any response id, including `""`, in
  `SubmissionRef::Message` (`provider_managed` in
  `crates/google/src/account/mod.rs`) without the empty-id check other create
  paths apply. Found by the cold review of the typed receipt id.
- **Send-path preflight reads carry non-idempotent recovery.** `role_mailboxes`
  (`crates/jmap/src/sync/pim/containers.rs`) runs its `Mailbox/get` stamped
  with the send's own operation (`Send`, `DraftSend`), so an unanswered or
  transport-dropped read before any submission derives the reconcile-first
  recovery of a possibly completed send, though retrying is safe. Found by the
  cold review of the typed receipt id; pre-existing.
- **A JMAP scheduled send that declines the Sent copy cannot be rescheduled.**
  With `save_to_sent = Some(false)` the scheduled submission carries
  `onSuccessDestroyEmail`, so the Email is destroyed when the submission is
  created, not when it is delivered (RFC 8621 s7.5 leaves the queued
  submission in place). `reschedule_send` needs that Email to recreate the
  submission, so its preflight refuses (`reschedule_not_found` in
  `crates/jmap/src/sync/pim/submission.rs`; documented in `reference/jmap.md`)
  while `cancel_scheduled_send` still works. An Outlook user who schedules a
  send without keeping a copy would expect to move its send time. Decide
  whether a scheduled send keeps its Email until delivery and cleans it up
  afterwards, or whether the receipt or capabilities should say the schedule
  is cancel-only. Found while typing the scheduled-send handle.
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
- **A rejected proxy password has no latch; automatic callers re-send it at
  their own cadence.** A CONNECT 407 now classifies as the terminal
  `ProxyCredentialsRejected` on every HTTP path, polling scopes park on it,
  and a parked push connection lane waits for its generation. What still
  re-sends the same proxy credentials without a user act: the orphan
  teardown retrier (`crates/sync/src/engine/orphan_teardown.rs`, every
  interval, a teardown request through the same proxy); Registration push
  lanes, which back off and rerun on a terminal failure instead of parking
  (`crates/sync/src/push/supervisor.rs`); the automatic `RestartAccount`
  reopen loop (`crates/sync/src/engine/reattach/transaction.rs`), which can
  retry `factory.open` and installs a replacement generation that redials;
  and the OAuth refresher (`crates/net/src/auth.rs`), where the terminal
  pacing is a quiet interval for one coordinator, not a minimum gap: a
  forced refresh after an origin 401 bypasses `refresh_not_before`, token
  expiry ends the fallback deferral early, and several coordinators can share
  one proxy. A latch keyed to the effective proxy route and credentials,
  owned where the routing snapshot lives (net's `proxy::Routing`), with a
  reset when the issuer transport is rebuilt, would close all of them; no
  such reset signal exists today, and a latch without one strands a consumer
  that reuses a token source across a `Net` rebuild. Enterprise expectation:
  surface the proxy-settings problem once and keep paths that bypass the
  proxy working, without re-sending a directory password into a lockout.
- **A forced refresh joining a failing proactive flight is handed the token
  the origin just rejected.** `crates/net/src/auth.rs`, `drive_refresh`: the
  flight's initiator decides whether a fallback token exists and the driver
  fans one result out to every waiter. A request that got a 401 calls
  `refresh_if_unchanged` with the rejected token; if it joins a proactive
  refresh whose issuer call fails transiently (or with a proxy 407), it
  receives the cached fallback - the same rejected token - spends its auth
  retry on it, and the second 401 reports `AuthLost`, a reauthorization
  prompt for what was an issuer outage or a proxy refusal. A forced waiter
  needs the flight's failure, not the fallback. Independent of proxies.
- **A 407 arriving as a response is not classified as a proxy refusal.** A
  plain-http origin reached through a forward proxy gets the proxy's 407 as
  an ordinary response, which `classify_status` sends to
  `Server(Error { status: 407 })`. Mapping 407 to
  `Transport(ProxyAuthentication)` in the status table is not the fix: every
  response path stamps `Attempt(Acknowledged)`, which the builder refuses with
  a Transport kind (`TransportAcknowledged`, and net's `finish` panics). It
  also needs provenance - a 407 over a direct or already-tunnelled connection
  does not prove the configured proxy refused - and it must be intercepted
  before the retry loop (`RetryPolicy.statuses` is configurable) and before
  DAV's 4xx-as-data pass-through. Needs the request's routing decision at the
  response site.
- **Moves, copies and renames still derive DedupeByClientId on a
  PartialResponse.** The destroy family dropped it
  (`AccountOperation::reconcile_dedupes_by_client_id`); `BulkMove`,
  `MoveThread`, `AddToContainer`, `RemoveFromContainer`, `ContainerRename` and
  `ContainerMove` kept it, so an ambiguous move is still never reasserted.
  Some of these can duplicate (IMAP's COPY-based move fallback), others
  cannot (label add/remove, rename by id). Decide per operation; the
  predicate is the one place to change.

### Write outcomes and compensation

- **JMAP reschedule leg classifier misjudges two error shapes.**
  `reschedule_leg_error` in `crates/jmap/src/sync/pim/submission.rs`, shared
  by the cancel and replacement-create legs, raises every
  `Error::Transport` without a local failure to `Uncertain`, so a plain HTTP
  429 (acknowledged, explicitly throttled, nothing committed) becomes an
  uncertain cancel or create that gates on CheckTarget. Conversely
  `Error::UnexpectedMethodResponse` (a matching call id answered by the wrong
  method, so no usable answer) is not in the raisable list and falls to
  `Application::from_leaf`, reading as `NotApplied` although the write may
  have landed. Both predate the cancel leg's record; found in its spar.

- **EWS release treats a subscription ownership denial as retryable cleanup.**
  In `crates/graph/src/account/ews_stream.rs`, a buffered Unsubscribe that
  returns `ErrorSubscriptionAccessDenied` leaves the release entry Orphaned
  just like a transient failure. The next session and account close can
  retry that same ID under the same account. Decide how release should retire
  a permanently denied ID while preserving transient cleanup retries.
- **IMAP `draft_create` is frozen at open while Drafts resolves live.**
  `capabilities.rs` sets `draft_create: has_drafts` from the open-time
  registry, but the door resolves `role_entry(Drafts)` at call time. A Drafts
  folder created or gaining `\Drafts` mid-session stays refused by the flag
  until reopen; one that vanishes is refused at runtime with
  `MissingMailboxRole`, which is fine. Found in the UIDPLUS-gate spar.
- **JMAP activation-only filter_update reports a clean enable for a missing
  script.** An activation-only `SieveScript/set` sends no update map and
  relies on `onSuccessActivateScript`; draft 14 has the server ignore an id
  that names no script, so the answer carries no `notUpdated` and
  `filters::update` (`crates/jmap/src/sync/filters.rs`) returns an empty
  `Updated`. Create already checks `isActive` in `created`; update does not
  look for activation evidence in `updated`. Found while sparring the IMAP
  ManageSieve filter doors; not verified against a server.
- **Partial-commit records on ManageSieve writes cannot name the script.**
  `ErrorScope` has no filter or script variant, so the staged-create records
  in `crates/imap/src/account/sieve.rs` use `StepTargets::unknown()`: a
  caller learns a staging script may be left but not which one. A
  `ErrorScope::Filter` variant would let the record carry the staging and
  destination names. Also a ledger wire-tag addition.
- **IMAP registry readers outside the container doors ignore the stale
  mark.** A failed post-write re-LIST marks `FolderRegistry` stale, and
  `containers_list` plus the name-resolving container doors re-LIST first
  (`crates/imap/src/account/containers.rs`, `reconcile_if_stale`). Scope
  discovery (`scopes.rs`) and Sent / Drafts / Trash role resolution read the
  registry directly, so until someone lists folders they can use pre-edit
  names, e.g. filing a Sent copy into a mailbox recreated under an old name.
  The same staleness existed when the door returned the refresh failure as
  `Err`. Found in the container-refresh spar.
- **IMAP `container_create` returns the requested name, not the server's.**
  The id is built from the CREATE argument. An IMAP4rev2 server can normalize
  the name and report the stored one via LIST `OLDNAME`; the returned
  `Created::identified` then names a mailbox that does not exist, on the
  success path as well as after a failed re-LIST. Mapping the re-LIST's
  answer back to the created mailbox, or returning `Created` without an id
  when it cannot be established, would fix it.
- **`replace_personal` keeps stale shared rows after a shared-folder edit.**
  A rename or delete of a folder under a foreign namespace succeeds, and the
  successful personal re-LIST retains every shared entry it did not list
  (`FolderRegistry::replace_personal`), so the old shared row survives until
  reopen. The container doors do not restrict operands to personal folders.
- **A Graph send whose draft create lost its id still has no resume handle.**
  A refused Graph send now names its draft by a handle `draft_send` takes
  back, so retries leave one draft (reference/graph.md, "Partial commitment
  of direct writes"). A create answered without a usable id, or whose answer
  was lost, leaves a draft nothing names, and a consumer that answers that
  state with another `send_message` adds one draft per attempt. Closing it
  needs a recoverable per-send marker on the created message (for example a
  single-value extended property carrying a client token) that a retry can
  look up before creating again; `send_raw_message`'s MIME import path would
  need its own check.
- **JMAP `draft_send` refuses a schedule.** `pim_methods.scheduled_draft_send`
  is false on JMAP although `scheduled_send` is true: a held
  `EmailSubmission` needs an explicit envelope from the identity, which
  `send_message` builds and `draft_send` does not. Building that envelope
  from the draft's own headers would let JMAP resume a scheduled send on its
  draft the way Graph does.
- **Submission legs read `NotApplied` on a decoded failure that does not prove
  refusal.** `Application::from_leaf` classifies anything without InFlight,
  unreadable-success or Reconcile evidence as `NotApplied`, so a decoded 5xx
  answer to Graph `/send` (and the equivalent leg on every provider) records
  a `Submitted` primary as definitely not applied, although the server may
  have queued the message. A consumer that resumes on that evidence can
  submit twice. The question is cross-provider: should a submission leg read
  `Uncertain` unless the answer proves refusal (a 4xx naming the request)?
- **A campaign target's failure carries no error of its own.**
  `MutationReport::targets` names each target's outcome, but a
  `FailedTerminal` or `BlockedByEngine` row has no `AccountError`: the
  campaign keeps only the first error (`MutationReport::error`) and the
  partial-commit records. A client that wants to say why one message of forty
  failed (permission denied versus unsupported) cannot. The fix would retain
  the latest classified error per target in the row; the cost is one
  `AccountError` per failed target.
- **The public read-back guards still report counts only.**
  `run_readback_guard`, `run_move_readback_guard` and
  `run_destroy_readback_guard` (`crates/sync/src/mutation/readback.rs`)
  return `ReadbackOutcome { skipped, still_failed, uncertain }` as bare
  counts, while the campaign that uses the same observations now reports
  per target. A consumer driving the guards directly cannot tell which ids
  were reconciled.

### Engine behaviour

- **`PauseReason::TenantThrottle` has no producer.** `crates/sync/src/consumer.rs`
  documents it as "Engine paused this account because a tenant-level throttle
  covers it. Resumes automatically once the throttle clears", but nothing in
  the workspace constructs it, and no engine path auto-resumes a pause.
  Tenant throttles are honoured today as throttle holds, not as a boundary
  pause. Either an engine path pauses and auto-resumes on a tenant hold (and
  must then not be undone by a consumer `resume`), or the variant promises a
  behaviour nobody implements.
- **Graph and JMAP keep the no-op `push_withdraw_scope`.** `DisableScope` now
  calls `Account::push_withdraw_scope` and re-establishment calls
  `push_restore_scope`; only IMAP implements them. Graph webhook: a withdrawn
  shared folder's row stays leased and renewed; renewal can PATCH or recreate
  it after 404/410, a nonterminal failure feeds `UnitFailed` and an
  `Incomplete` renewal-lane end, and a throttle hold checked per row can delay
  siblings in the same pass (`crates/graph/src/account/push/renewal.rs`). A fix
  withdraws the scope from this incarnation's lease scope sets under the
  exchange lock, releases the row's current server id when its last live
  lease leaves, and keeps a failed DELETE as condemned cleanup debt retried
  apart from the live group. Graph EWS: drop the folder from the registered
  sets and bump topology. JMAP (`crates/jmap/src/sync/push.rs`): narrow the
  WebSocket data-type union when the withdrawn scope was the last user of a
  type. Google's mailbox-wide `users.watch` correctly stays a no-op.
- **Reattach loses or over-asks push intent.** `crates/sync/src/engine/reattach/transaction.rs`
  recreation re-subscribes `record.scopes` filtered by raw discovery and
  writes back only what the replacement accepted, dropping a record whose
  filtered list is empty. So a scope absent from one reopen and back in the
  next never rejoins push, a scope discovered but refused push is lost from
  intent, and a scope skipped after a scope-local establishment failure is
  still asked for. Deciding it needs consumer intent kept separately from a
  handle's accepted scopes, with `unsubscribe_push` clearing it.
- **A queued `DisableScope` can quarantine a cursor restored since.**
  `crates/sync/src/push/supervisor.rs` queues a push `UnitFailed`'s directive
  as `ReopenRequest::Recovery` stamped only with the incarnation; a poll
  source does the same. If an establish-if-absent re-establishes the scope
  first, the queued directive passes the incarnation check and deletes the
  fresh cursor (and now withdraws push again). IMAP drops a refusal whose own
  attempt spans a withdraw or restore, but cannot see the queue. Closing it
  needs the scope's lifecycle epoch carried in the directive and checked at
  dispatch under the reopen lock. Neighbour of the section 5 entry on
  consumer-injected terminations lacking incarnation attribution.
- **IMAP NOTIFY refusals are pinned on the selected folder.**
  `crates/imap/src/account/push.rs`, `push_stream`: a `NOTIFY SET` naming
  several mailboxes that fails with `DisableScope` is classified through
  `notify_failure(e, &folder, ..)` and excludes the SELECTed folder, whichever
  listed mailbox the server actually objected to. Check whether the response
  identifies the mailbox, and attribute to it when it does.
- **A campaign whose forwarded directive pauses the account parks before
  read-back.** In `run_bulk_pipeline` (`crates/sync/src/engine/bulk.rs`) the
  loop checks `aborting()` and awaits `wait_until_running` before reaching
  `prepare_cleanup`; an engine block alone is not aborting. When a forwarded
  `OperatorOverrideRequired` takes effect first, the call waits for resume or
  shutdown before observing anything or returning counters. This predates the
  uncertain-item forwarding but that made it reachable for an item whose own
  possibly-landed write still needs observation. Decide whether an
  engine-blocked campaign returns partial counters when a pause prevents
  observation.

### New capability

- **`draft_send` carries no origination date.** `send_message` now honors
  `SendRequest::origination_date`, but an outbox that queues a `DraftHandle`
  has no door for it: IMAP `draft_send` restamps `Date` with the replay time
  (and keeps a DKIM-signed draft's `Date` verbatim), JMAP submits the stored
  Email whose immutable `sentAt` was fixed at draft creation (honoring it
  would mean creating a replacement Email), and Gmail sends the stored draft
  as-is. Decide whether `draft_send` gains a per-call origination instant.
  **Recommendation (yardstick, not a ruling):** build it alongside the
  per-call `save_to_sent`; Outlook keeps the press-Send time whichever way the
  message was queued.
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

- **Check permission-masked EWS item absence in public flag and destroy writes.**
  The single-source UpdateItem and DeleteItem verdict maps ErrorItemNotFound
  to Skipped. Microsoft's response-code contract also allows that response
  for denied access. Establish whether an item the user can still read can
  receive this code on a write before trusting the skip in that case. The
  MoveItem path retains the refusal.
  [Microsoft EWS response codes](https://learn.microsoft.com/en-us/exchange/client-developer/web-service-reference/responsecode)

- **Reconcile the Graph EWS flag judge reference with the bulk writer.**
  The flag judge section in `reference/graph.md` still says EWS can only judge
  seen because there is no EWS flag writer. Link 2 shipped the shared flag
  projection and the public FlagsOnly verdict now uses that projection.

- **A Graph move whose destination vanishes mid-flight is filed `Skipped`.**
  Moves now prove the destination before sending, but a folder deleted
  between that proof and the `$batch` move still answers `ErrorItemNotFound`,
  which both the bulk classifier (`skips_absent_write`) and the typed path
  read as subject absence, so the message is reported vanished while it sits
  in its source folder. Predates the public-folder chain and affects every
  folder. Candidate fix (sparred, not built): on an ambiguous move 404,
  check the source directly; only a confirmed-absent source is `Skipped`,
  otherwise keep `Failed`. Mind the typed progress ledger, which drops
  skipped legs.

- **Admit Graph rule destinations by mail-folder namespace.**
  `account/filters.rs` copies `FilterAction::MoveTo` directly into the
  Graph rule's `moveToFolder` field. A public container selected from
  discovery would send an EWS folder ID in the Graph rule request. Check
  both create and update and refuse public destinations before REST. This
  is outside the public-folder mail mutation doors.

- **Require source-correlated absence evidence from EWS mail hydration.**
  EWS single-item reads still use the shared error scan. It can classify an
  ErrorItemNotFound from a different response message as the requested
  item's NotFound. A bare EWS endpoint HTTP 404 also inherits the message
  resource from the request scope through net's status fallback. Both
  currently look like acknowledged message absence to destroy read-back.
  Tighten GetItem failure correlation and keep endpoint 404 separate from
  item absence. The Link 2 write verdict already requires a source-bound
  response before it skips a write.

## 5. Low priority

Narrow edge cases, audits with no known defect, and design work.

- **A fusion page checkpoint naming another scope is published before any
  scope check.** `crates/sync/src/multiplexer/fusion.rs` (the page arm checks
  only the envelope; `finalize` checks the terminal cursor's scope after its
  publication) and `crates/sync/src/delivery/mod.rs` (`publish_page_claimed`
  registers under the checkpoint's own scope). A provider walking scope A that
  returns an envelope-valid change cursor for scope B gets B's checkpoint
  registered, and `WriterHandle::ack` routes by the receipt's checkpoint scope,
  so B's cursor can become durable from A's walk. Predates scope lineages;
  reported by a cold review of the lineage change. Refuse a page checkpoint
  whose scope is not the walk's before registering it. The live drive has the
  same hole: `crates/sync/src/multiplexer/changes.rs` `drive_changes_stream`
  registers and installs a checkpoint under that checkpoint's own scope (the
  registry's `put_locked` keys by `cursor.scope`), so A's drive can advance B.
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
- **A reattach can insert and install a staged cursor after a provider
  deletion fenced its scope.** `crates/sync/src/multiplexer/lifecycle.rs`
  (the lifecycle reader raises the scope fence without the reopen lock),
  `crates/sync/src/engine/reattach/transaction.rs` (`ReattachInsert`, then
  cutover with no fence recheck) and `crates/sync/src/engine/supervisor.rs`
  (the durable purge queues behind the reopen lock). The insert's lineage
  check passes, since deletion does not move the lineage; the queued purge
  normally cleans up, but a process exit before it leaves the row durable.
  Predates scope lineages; reported by a cold review of the lineage change.
  Recheck each staged scope's fence before its insert and at cutover.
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
- **A control's durable-checkpoint snapshot can name rows a lineage begin
  deleted.** `crates/sync/src/control.rs` (the acknowledged-checkpoint set
  `pause` and `checkpoint_now` report) and `crates/sync/src/engine/writer/lineage.rs`
  (`begin_lineage` purges the scope's cursor and backfill rows). After G
  checkpoints are acknowledged and a begin moves the scope to H, a pause before
  the first H acknowledgement reports the deleted G change cursor and backfill
  partitions as durable, and partitions absent from H can linger in the
  snapshot after H acknowledges. Reported by a cold review of the lineage
  change; drop the scope's entries when a begin commits.

- **IMAP `PartSpec::verify_uidvalidity` has only test callers.**
  `crates/imap/src/account/parts.rs` keeps a stale-generation check that no
  production lane calls (live part reads go through `message.rs`
  `valid_uids`), and it compares by equality alone, so it does not follow the
  UIDNOTSTICKY admission rule (`admits_earlier_handle`). Either route it
  through the rule or delete it with its `parts_tests.rs` cases.
- **No test drives the windowless IMAP inventory walk on a UIDNOTSTICKY
  folder.** `run_inventory` in `crates/imap/src/account/inventory.rs` takes
  `ceiling = None` and one `1:*` FETCH loop for a not-sticky selection without
  a partition window, as `reference/imap.md` documents; only the windowed
  refusal is pinned (`scripted/inventory.rs` partition tests).
- **A bare `[UIDNOTSTICKY]` code in a failure classifies as cursor state.**
  `crates/imap/src/account/error.rs` maps `ResponseCode::UidNotSticky` to
  `cursor_state(true)`. The code is selection metadata, not a failure reason;
  check whether any server attaches it to a tagged NO and what recovery that
  would wrongly request.

- **`PushDisconnected` can misstate a partial registration failure.** A
  Registration lane whose maintenance pass ends `Incomplete` (Graph renewal
  retiring one row while siblings stay live) goes `Down` through the generic
  arm of `drive_lane` in `crates/sync/src/push/supervisor.rs`, and the first
  down edge broadcasts "push transport disconnected" although the transport
  and the other registrations are fine. The edge fires only on the aggregate
  first-down transition, so consumers cannot pair it with a preceding
  `PushDegraded`. A truthful wording, or a distinct notice for "maintenance
  backing off", would fix it.
- **JMAP `Projection::FlagsOnly` drops the Email state its flags came from.**
  `crates/jmap/src/sync/hydrate.rs` mints `fingerprint.server_version` from the
  `Email/get` state on `Projection::Metadata`, but the flags-only result
  discards it, so a consumer that refreshes flags before a caller-versioned
  flag write must use `Metadata` to get a token from the same response. Every
  advertised JMAP door does have a usable read-side version; this is a
  projection gap, not an unusable door. Decide whether `FlagsOnly` carries the
  state too.

- **SMTP submission `SubmissionStatus::Empty` returns `Ok` with nothing
  accepted.** `Submission::submit` (`crates/smtp/src/submission.rs`) maps a
  batch whose lanes are all empty to `Ok(SubmissionReceipt)` carrying only the
  locally failed recipients, so a send that reached no recipient would read as
  sent. It needs a non-empty wire recipient list, so it is reachable only if
  the transport resolves a non-empty batch to zero lanes; not shown reachable.
  If it is, it should be an `Err` (an invariant violation from the transport).

- **`record_proof` still scans within one bucket** (low, performance). Both
  halves are indexed now (`ProofIndex` for discharge, the target index for
  retention), but a target can still scan its whole bucket (same scope, same
  coordinate kind, same UIDVALIDITY for UIDs), and
  the retention sweep's `PageRange` / `ProviderRegion` arms scan their scope's
  targets. Fine while one scope holds few same-kind proofs; revisit if a
  provider makes one bucket large.
- **Restart can reissue a generation an outstanding receipt already carries**
  (medium, latent). `PendingCoverage::from_durable_ledger` seeds the next
  generation from `DebtLedger::latest_generation`, the max over durable rows.
  `record_proof` drops a proof with no open target, which can be the only
  holder of the highest generation, and generations minted but never
  acknowledged are in no row at all. After restart a fresh walk can be issued a
  generation at or below one a saved acknowledgement token carries; replaying
  that token (a replayable change receipt carrying a covering proof) uses its
  original generation, so its proof can outrank, and discharge, debt raised by
  the newer walk. Persisting a maximum only when the
  ledger is written does not close it: every generation a receipt carries must
  be covered by a durable high-water mark before the receipt can escape, or
  generations must be ordered by a durable attachment epoch. Found while ruling
  that repair mutators do not prune proofs (which would widen this).
- **A residual child can be discharged by a retained union containing the
  split's own proofs** (medium, latent; no bundled provider emits
  `Partitioned`). `replace_obligation` records the split's `proved` domains,
  then inserts children with the PARENT's domain and the split's generation.
  If another open target in the scope keeps those proofs (plus an earlier
  proof that fills the split's gap) alive, the next unrelated `record_proof`
  discharges the child by that union, though the split reported it owed.
  Neither `classify_progress` nor the swap relates proved domains to residual
  children spatially. Reproduction: parent `[0,10)` and another target
  `[0,20)` open; accept `[0,5)` at a generation at least the split's captured
  one; split the parent proving `[5,10)` with an object child observed in
  `[0,5)`; record an unrelated proof.

- **Two outbound-relevant address-list parsers remain** (medium).
  `bifrost-mime`'s tolerant `parse_address_list(_checked)` and smtp's nom
  `Mailbox` / `Mailboxes` `FromStr` (all-or-nothing, validated through
  `email_address` plus IDNA) have different contracts (tolerant inbound
  versus validated construction). Whether they should share a grammar is a
  separate question from the now-unified writer.

- **Graph `close` cannot certify late EWS releases.** A `PushTasks::join`
  covers the tasks tracked when it starts and gives up waiting after five
  seconds while the tasks keep running; a Subscribe answered after close
  tracks its release later, collected only by a later close. Certifying all
  account cleanup would need Graph to own admitted subscription creation
  through release, plus an explicit timeout outcome. Rule on whether that is
  wanted.

- **Lateral findings from the review of the primary-cause builder rewrite.**
  - Several producers mint a scope-directed state cause with a placeholder
    `CursorScope` and rely on a later `.scope(ErrorScope::Cursor(_))` to rebind
    it (Gmail's history arms use `CursorScope::Account`). Where the context
    carries no cursor scope the placeholder now routes recovery silently; the
    old builder rejected that shape. Correct for Gmail history today, but the
    placeholder pattern hides a missing scope elsewhere.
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
  `pim_route.rs`. Related: "JMAP send ids are bare when the Submission account
  is not the primary Mail account" above.
- **JMAP RSVP on the user's own calendar falls back to the sole attendee.**
  `calendar_mapping::rsvp_participant_id` answers for the only non-owner
  participant with an email when no `self_emails` address matches. That one
  attendee may be someone else (an organizer opening their own meeting, or a
  self_emails lookup that found nothing), so the user's RSVP rewrites another
  person's status on the user's copy (no reply goes out for a guessed
  participant). Shared calendars no longer take this path (they match the
  owner's `ParticipantIdentity` addresses only). Candidate fix: match
  `calendarAddress` against the primary account's `ParticipantIdentity`
  addresses as the delegate path does, and refuse rather than guess.

- **Sync reference names retired warning kinds for incomplete pages and
  operator overrides.** `reference/sync.md` describes both as
  `OperatorAttentionNeeded`. In `crates/sync/src/engine/passthrough.rs`,
  `announce_page_loss` emits `WarningKind::Engine(EngineNotice::IncompletePage)`
  with both lane counts. In `crates/sync/src/engine/recovery/dispatch.rs`,
  `operator_override_warning` emits
  `WarningKind::Engine(EngineNotice::OperatorOverrideRequired(reason))` with
  support-only detail. Update the reference and check related API docs.

- **Lateral findings from the review of the design-hunt batch, unverified.**
  Each wants its own check and, where marked, a ruling.
  - SMTP: a rejected batch DATA reports per-recipient RCPT rejections. Batch
    sends have no BDAT entry point (ruling). Header lines are settled: the
    builder now writes through the shared `bifrost-mime` writer, which
    encodes where RFC 2047 is legal and refuses an indivisible token past
    998 octets. What remains open is body lines: a caller `7bit`/`8bit`
    body line past 998 octets is not re-encoded or refused.
    **Recommendation (yardstick, not a ruling):** batch DATA rejection is
    reported against every recipient of that batch as a message rejection,
    not as their RCPT results. BDAT for batches: build when CHUNKING is
    advertised (it is the better path for large mail). 998 octets: encode an
    over-long body line (quoted-printable or base64) rather than refuse it;
    servers silently mangle or
    bounce over-long lines, which a user sees as a broken message.
  - sync: the operator-override warning moved from `user_safe` to
    `support_only` (ruling). **Recommendation (yardstick, not a ruling):** keep `support_only`. An
    operator override is admin configuration; an enterprise user is not shown
    their IT department's tuning, and support is.
  - Calendars: CalDAV and JMAP normalize floating times to UTC.
    **Recommendation (yardstick, not a ruling):** a defect. A floating 09:00 event must show at
    09:00 wherever the user is, as Outlook does; preserve `Floating` end to
    end (the shared `EventTime` already models it).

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
- **IMAP literals are not emitted incrementally.** FETCH body and binary
  literals are `Bytes` slices of the framed response, but a FETCH response is
  fully framed and parsed before delivery. Standalone parsers without an owned
  backing still copy, generic string fields still parse owned, and non-literal
  syntax and parser overhead are outside the literal ceiling. Incremental
  delivery needs a chunk-aware parser and dispatch contract: design work,
  suggested for the technical-specification track.
- **Ledger-held barrier incidents survive an account schema reset unchanged.**
  The writer now refuses `RecordBarrier` / `CrossWaivedBarriers` from a walk a
  reset replaced, but an incident admitted before the reset stays in the ledger
  the reset keeps (`reset_account_for_schema_recovery` in
  `crates/sync/src/engine/writer/reset.rs` clears rows, keeps the ledger). Its
  key may name an id in the old encoding, its `resume_from` names a position
  under rows the reset deleted, and an `OperatorBlocked` policy on it parks the
  replacement backfill before any provider call. Needs a policy for what a
  reset does to ledger-held incidents (keep the operator's decision, drop the
  old domain and resume position?), distinct from the debt-survives rule.
- **A failed provider-deletion purge leaves the old backfill rows readable.**
  `reset_scope_for_deletion` can fail at its ledger write or its
  `delete_backfill`; the supervisor (`crates/sync/src/engine/supervisor.rs`,
  deletion arm) logs and continues. Consumer backfill permits issued before it
  are revoked at admission, but every later reader - a fresh
  `backfill_checkpoint_writer`, the orchestrator's `get_backfill` - sees the
  old resume row, possibly a completion marker, for a folder recreated under
  the same id. A counter cannot express "refuse until the purge succeeds";
  that needs per-scope purge-owed state in the writer.
- **A barrier from a walk a lost-page discard replaced is still accepted.**
  The walk stamp is the scope fence; a discard moves only the backfill receipt
  fence (`fenced_backfill`), so the runner's `RecordBarrier` queued behind a
  discard passes. Stamping the runner with its backfill attempt's validity
  (fusion stays on the scope fence) would close it. Low impact: the discarded
  attempt's retry re-meets any real barrier.
- **A barrier incident the store refused stays in the writer's ledger.**
  `Writer::record_barrier` (`crates/sync/src/engine/writer/ledger_ops.rs`)
  applies the incident in place through `ledger.accrue()` before
  `persist_ledger_only`, so when `put_ledger` fails the walk is told the
  barrier was not recorded while the in-memory ledger keeps it; the next
  unrelated ledger write persists it, and `scope_barrier_blocked` and
  completion checks see it meanwhile. Its siblings `cross_waived_barriers` and
  `operator_decision` stage and commit only after persistence. reference/sync.md
  ("An incident the store refused is not an incident") covers only the
  announcement. Likely low impact (the walk retries and re-records
  idempotently), but staging it would make the writer state match the answer.

## Coverage gaps from the October 2026 hunt

Not findings; areas the hunt did not reach in depth, for the next pass.

- Graph: public-folder EWS, autodiscover, cloud upload and search.
- Sync: `cursor/coverage.rs`, `cursor/ledger.rs`, `cursor/ledger_envelope.rs`,
  `backfill/*`, `engine/lane.rs` and `repair.rs`, the largest files.

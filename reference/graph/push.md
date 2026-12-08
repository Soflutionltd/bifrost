# bifrost-graph push

This page covers Graph push: the subscribe and unsubscribe doors and their
outcome lanes, webhook mode with its factory-shared subscription rows,
renewal and cleanup debt, EWS streaming mode with its release ledger and
REST-to-EWS id translation, and what `close()` certifies about push cleanup.
Engine pacing, reopen asks and degraded polling are in
[sync/push.md](../sync/push.md).

Push has two modes, chosen on the factory (see
[account.md "Factory configuration"](account.md#factory-configuration)):
`Webhook` (out of process, one Registration lane) and `EwsStreaming` (in
process, one Connection lane). Sessions report every classified failure to
the engine; providers perform no failure backoff and route no directives.

## Push outcome lanes

`push/dispatch.rs` owns the two `Account` doors. `push_subscribe` refuses an
empty scope list as `Request(Malformed)` before mode dispatch: a subscription
covering nothing could never be retired and would keep the renewal lane
believing it had a registration. `PushSubscription::outcomes()` uses the
shared three-lane batch contract, and its optional handle covers only the
succeeded scopes. One bad scope never disables push for its valid siblings.

These go to the failed lane, per scope, in both modes:

- a poll-only public folder (`Unsupported(PushSubscribe)` with the
  `CursorScope`);
- a scope with no Graph subscription resource;
- on EWS, a foreign-mailbox or non-`FolderType` scope;
- a stale shared-mailbox owner;
- a webhook create refused as `Authorization(PermissionDenied)`;
- an id translation Graph refused with a code or message.

A request whose every scope is refused for such a standing reason is `Ok`
with no handle: an enterprise user expects those folders shown as polled,
and the engine keeps the request as push intent without aborting a reopen.
`Err` is reserved for whole-request faults:

- an empty scope list;
- push not configured (`Unsupported(PushSubscribe)` with
  `UnsupportedReason::ConfigurationUnavailable`, answered before any scope is
  judged, so the answer does not depend on the shapes asked);
- a closed account (`AccountClosed`, terminal `Cancelled`, account scope);
- a transient create failure, which rolls back what it created;
- an operational fault on any scope.

An operational fault is decided where the failure is filed, never read back
off a `RecoveryClass`: the EWS translation reports the positions it filed for
a failed chunk POST or for an answer Graph owed and did not give. When one
exists the arm answers `Err` built by `push/common.rs operational_push_fault`
and registers nothing, even if other scopes translated. An outage answered
with `Ok` would let a reopen's recreate ask, which reads only the handle,
commit with push silently degraded and no sign-in prompt or pacing, where a
user who lost the network or their sign-in expects a retry. The cost: a chunk
Graph keeps failing denies push to its translated siblings until it clears;
the engine bounds that by committing a restart's final attempt with push
polled.

`operational_push_fault` promotes one failure verbatim and appends every
other entry's causes as secondary evidence. It picks (`promotion_rank`,
lowest submission position among equals):

1. a failure the user must act on (`AuthLost` severity and above);
2. one with a throttle hold, longest remaining wait first
   (`RetryHint::remaining` against one sample of both clocks; each hint was anchored when its own
   chunk answered);
3. plain `RecoveryClass::severity`.

The engine paces only from the promoted error's hold, so every other
operational throttle hold is carried on it as `displaced_throttle` (see
[error-model.md](../error-model.md)); a 429 outranked by lost authorization
still paces the next attempt. A standing refusal displaces nothing.

Each arm closes its ledger (`finalize_push_outcomes`) and builds its
`PushSubscription` itself, before it commits a lease, installs a scope or
wakes a session, and the dispatcher returns that answer unchanged. Every arm
files each position once from its own scope list and looks up server answers
by key, so a `finalize` failure is `Internal(InvariantViolated)`, raised
while nothing is live. Finalizing after publication would return an error
without a handle over subscriptions the renewer keeps renewing and no caller
can name.

## Webhook mode

`push_subscribe` groups scopes by Graph subscription resource and leases one
server subscription (a row) per resource. `GraphScope::subscription_resource`
maps a mail scope to `{prefix}/mailFolders/{native}/messages`, every calendar
scope to `{prefix}/events` and every contact scope to `{prefix}/contacts`:
Graph's [change-notification resources](https://learn.microsoft.com/en-us/graph/api/resources/change-notifications-api-overview)
document only those mailbox-wide resources, and a rejected create rolls back
the whole group, mail included. A notification on `/events` or `/contacts` is
evidence for every calendar or contact scope that subscription covers, so the
receiver should invalidate each of them or send an unscoped hint. A foreign
subscription is routed through `client_for_scope` and the native folder id,
never percent-encoding a raw separator.

The receiver is not in this crate: consumers mount an HTTPS endpoint at
`PushEndpoint::webhook_url` and feed invalidations into the engine
`InvalidationSink`. Subscriptions carry the configured `clientState`.

### Subscription rows

Graph refuses a second subscription with the same `resource` and
`changeType` with 409
([duplicate subscriptions](https://learn.microsoft.com/en-us/graph/api/subscription-post-subscriptions)),
and every create here uses one `changeType`, so a resource has one row and
every consumer shares it. Two consumers meet routinely: a reopen subscribes
on the replacement account before tearing down the old account's handles, so
an aborted swap leaves the old account installed, and two subscribes sharing
a resource meet on one account. Rows are therefore owned by one
`WebhookStore` per `GraphAccountFactory`, shared by every account it opens;
one factory per account is the contract, and two factories do not share
rows.

A row is `{server_id, generation, expiry, terminated, leases}`; a handle
holds a lease per row, `{account instance, covered scopes, condemned}`. A
lease is live only while not condemned, its account is alive (the store holds
accounts weakly), and it covers at least one scope the account has not
withdrawn. Generations come from one store-wide counter that never resets, so
an event queued against `(resource, generation)` never matches a later
incarnation.

Subscribe, per resource:

| Row state | Action |
|---|---|
| Healthy with a live lease | attach, no request |
| Terminated | recover first (PATCH; on 404 or 410 a fresh create), since a lease must not receive coverage nobody renews |
| No live lease (only condemned leases, or rollback debt) | condemn every lease, DELETE through the ledger, then create; creating beside it would 409 |
| Absent | create |

A multi-resource subscribe plans first: under its whole lock set it
classifies every row in one store step, and if any must be deleted first it
claims or joins those DELETEs, drops the set, awaits them, retakes the set and
plans again, so one row's slow DELETE never holds another row's lock. Attempt
ownership is by server id: an own failure ends the request, a joined failure
earns one pass that claims its own, a second joined failure on that id ends
the request. After four passes any remaining debt is deleted under the set.
The plan then executes as pinned. A withdrawal pass re-acquiring a row
deletes debt with its lock dropped and re-decides the same way. Every fresh
server write of a subscribe or withdrawal pass is skipped when the shutdown
token is already cancelled as the step starts; a write already started runs
to its answer, and what it introduced is disposed of if the install is
refused.

Only a POST refused as `Authorization(PermissionDenied)` is laned (for
example a token with `Calendars.ReadBasic` but not the `Calendars.Read` an
`/events` subscription needs), because it stays true until consent changes
and an Outlook user missing calendar consent still expects live mail. A
transient failure filed per lane would drop those scopes from the accepted
push set with nothing to retry them. A failed prerequisite (an unowned row's
DELETE, a terminated row's PATCH) is whole-request. A 409 is whole-request
too: rows are shared, so a 409 means a row this store does not know, and
failing keeps the caller's earlier coverage installed.

The handle token is minted before the first create: `new_handle_token` is
fallible (a failed entropy source is `Internal(RuntimeFailure)`), and minted
after a create the same failure would orphan live subscriptions until
expiry. The commit records one lease per row and bumps the account's topology.
A condemned lease is never renewed, attributed or counted as keeping a row
alive.

### Release and the DELETE ledger

Release (`push_unsubscribe`, `close()`, a withdrawal pass): a row another
live lease holds only loses this lease. A row with no other live holder has
every lease condemned under its lifecycle lock, and its DELETE is claimed in
the ledger and run in its own task without any lock (404 and 410 count as
gone). The release is what the engine most often stops waiting for, and a
lock held across the DELETE would stall the replacement's recreate. A
`push_unsubscribe` locks every resource the handle holds a lease on and every
resource any account keeps an intent for under it, re-checks that set in the
step that revokes the intent, and retries if it grew, so a withdrawal pass
cannot install a lease after the release. Every row is attempted and the
first failure returned.

The DELETE ledger, keyed by server id, is the one place a release-shaped
DELETE is claimed: by a release, a withdrawal pass, the close walk, a
subscribe's prerequisite, or a handle-only id. A caller meeting an in-flight
DELETE joins it and gets its real verdict, so concurrent releases send one
DELETE and nobody reports success for a DELETE that might still fail. The
attempt settles its claim exactly once, also if its task panicked or was
dropped unpolled (as a failure). Success forgets the row only if it still
names the deleted id. Failure clears the claim and leaves the debt: a row's
condemned leases, or a bare entry for a handle-only id.

A subscribe or withdrawal pass that leaves without committing disposes of
every server id it introduced through the ledger: re-decided under the row's
lock, the row stays if a live lease holds it, otherwise it is condemned and
its DELETE claimed, all tickets planned before any is awaited. A renewal
recreate whose holders all left mid-create goes the same way
(`WebhookStore::commit_recreate`): one store step records the replacement id,
condemns every lease and claims the DELETE. A scope restoration therefore
lands before the decision and gets the replacement with its gap, or after it
and reacquires coverage; it never revives a lease onto an id being deleted.

An open account sweeps debt on its own timer (`webhook::ensure_debt_sweeper`):
an enterprise user who turns push off for a folder expects the server side to
stop while the client stays open, and Graph otherwise keeps posting until
expiry. Every push entry point starts the one sweeper before it can leave
debt; it scans before it first waits, and wakes on the store's debt signal,
which `settle_delete` publishes whenever an owned claim fails. It sweeps only
pure debt: rows whose leases are all condemned or that have none, with no
DELETE in flight, and unclaimed bare ids. Passes are paced factory-wide, one
`RENEWAL_CHECK_INTERVAL` after debt is first waited on, one at a time. The
sweeper holds no strong account reference and ends on the shutdown token or
when the account is dropped.

### Withdrawal and lifecycle locks

Withdrawal masks the scope at once for this incarnation. An account-owned
pass, one resource lock at a time, removes it from the live lease and deletes
the server subscription if no other live lease covers the row; a failed
DELETE stays condemned debt. A withdrawal pass re-checks its handle's wanted
scopes and revision under the store lock, and its re-acquiring install
(`set_live_scopes`) re-checks the account's retirement, revision and wanted
scopes, refusing if any moved; a refused restoring pass disposes of the row it
created. Restoration reuses the handle's accepted intent, attaches to or
acquires a row and queues a gap; unsubscribe clears the intent. Outlook users
expect a disabled folder to stop burdening push for their other folders.

Every row-lifecycle network effect (a subscribe transaction, a release, a
renewal step, a recreate) runs in an account-owned task. All but the release
hold the lifecycle locks of their resources through their local commit;
prerequisite and disposal DELETEs run with locks dropped and the step
re-plans after. Locks are per resource, taken as a whole set in sorted order,
and nothing holding a set acquires another, so a slow request for one
resource stalls only its own transaction's set. A dropped caller cannot
leave a server effect unrecorded, and two effects on one live row never
interleave.

### Handles

Handles are self-describing so a teardown retried on a newer instance works.
Within one factory the store still knows the handle's leases; a handle from a
previous process is unknown to it.

| Handle | Shape | Teardown |
|---|---|---|
| Webhook, bound | `graph2:<hex token>:<hex account>:<id>,<id>,...` | ids not held in the store are deleted only if the account matches this instance |
| Webhook, unbound | `graph1:<hex token>:<id>,...` (minted with no `AccountNet`) | decoded ids deleted on any account |
| EWS | `ews1:<hex token>` | no-op if unknown: the subscription belongs to the session and the ledger |

Subscription ids are server-global per tenant, so the account binding stops
a handle from another account in the same tenant deleting that account's
subscriptions; the engine reopens under the same `AccountId`, so a genuine
orphan always matches. `push_unsubscribe` routes by the decoded handle, not
the instance's push mode (a reopen may switch modes), and falls back to the
mode for neither shape. A handle with a lease takes the release path, which
reaches the row's current id, including one a renewal recreated. A handle
with no lease deletes its decoded ids, skipping any a row still holds (404
and 410 count as gone), attempts every id and returns the first failure so the
engine keeps the orphan. Decoding is all-or-nothing with an id allowlist
(alphanumerics, `-`, `_`), so a malformed handle deletes nothing and cannot
inject path or query text. Renewal and deletion encode ids as single path
components.

Known limits: the store is process-local, so a handle outliving the process
reaches only the ids it was minted with; a recreated subscription it does not
name lives until Graph expires it, and a subscribe for that resource answers
409 until then.

### Renewal sessions

Webhook mode exposes one Registration lane when an endpoint is configured;
subscribe spawns no worker. A session claims the lane lease, marks topology
seen before reading events and rows, delivers queued events, and parks while
the account holds no healthy row. It scans due rows at once, then every ten
minutes after fully successful passes, and on topology changes. It renews
only rows its account holds live, inside thirty minutes of expiry, after
`PushGate::clear`. Create and renew request the
[lifetime cap for Outlook resources](https://learn.microsoft.com/en-us/graph/api/resources/subscription?view=graph-rest-1.0#subscription-lifetime);
the response supplies the actual expiry.

During a reopen both accounts may hold a row, so each renewal step runs in an
account-owned task under the row's lifecycle lock: it re-reads the row (same
id and generation, still held live, still due) and only then PATCHes,
committing before it lets go. The second account finds the fresh expiry and
sends nothing.

| Outcome | Effect |
|---|---|
| Non-terminal failure | `UnitFailed`, attributed to the scope when this account's live leases on the row cover exactly one; pass ends `Incomplete` |
| Terminal failure (auth lost, permission revoked) | row flagged `terminated`, generation bumped, verdict queued to every account holding it live, each delivering `UnitFailed` on its current live scopes (dropped if the row moved on) and ending `Incomplete` |
| Gone (404, 410) | recreated in the same step; the install queues a gap for every live lease's scopes |
| All rows healthy | `Healthy` |

A terminated row is never renewed again but stays for release and close;
forgetting it would take it out of `close()`'s reach while Graph keeps
delivering until expiry. Recreate admission is "the row still has a live
lease" of any account, never the initiating account's shutdown, so a recreate
begun by a reopen's old account still installs for the replacement. Graph
does not replay the missing window, hence the gap. Sessions pop and yield one
event at a time, so a dropped session loses no obligation. The engine owns
recovery, ten-minute failure pacing and lane health; a registration
established at session start never clears a prior Down state.

### Subscription expiry

Expiry stays server text in `SubscriptionResponse` and
`GraphSubscriptionState`. A missing, null or non-string `expirationDateTime`
decodes to empty invalid text, independently of the required id, so create
and recreate keep cleanup ownership of the decoded id; rejecting the response
would lose its rollback, unsubscribe and close. `parse_iso8601_to_unix`
(`jiff`) is fallible; the renewal pass treats unreadable text as due and
warns once per row, and one successful renewal replaces it with the expiry
Graph granted. A typed expiry would have to keep the id through its failure
lane.

### Cancellation safety

`subscribe_graph` does its synchronous work inline (endpoint check,
grouping, handle mint, closed-account refusal) and hands row steps, rollback,
ledger close and lease commit to a spawned task (`run_subscribe`,
`create_and_register`) that the caller only awaits. The task releases its
locks before waiting for the caller's ack. Dropping the caller cannot skip a
rollback or die between commit and return, and nothing is spawned before the
first poll.

The result hand-off is two-phase: a successful `oneshot::send` is not
receipt, so the waiter acks in the step that takes the result, and a failed
send or missing ack releases the handle through `unsubscribe_graph` (a failed
DELETE condemns the lease for `close()`). The ack wait yields to the shutdown
token, since the close walk owns a committed lease. The waiter reads the
token when it takes a successful result with a handle: after the cancel it is
refused as `AccountClosed` and not acked, since the walk releases those
leases. That read is the linearization point.

A subscribe checks the token after taking its locks and before its commit;
the authoritative fence is `commit_leases`, refused once the walk retired the
instance under the store lock it enumerates under. Release, disposal and the
renewal recreate never consult the token. A subscribe on a closed account is
refused before its first request, and its task is admitted through the push
registry, which refuses once sealed.

Every renewal step runs in a task tracked in `push_tasks`, holding the row's
lock through its commit; an undo's ledger DELETE starts as its own tracked
task after the lock is dropped. A dropped session cannot cancel the task or
erase a committed gap or verdict.

Not made safe: a create or recreate whose response never arrived may have
succeeded, but its id exists only in the unread response, so it lives until
Graph's expiry. Listing `/subscriptions` to find it could delete another
process's identical subscription.

## EWS streaming mode

EWS mode exposes one Connection lane with 5s to 320s engine backoff and
quarter jitter. `push_subscribe` translates REST ids, commits scopes and
bumps `ews_topology` with no await after the commit; it creates no EWS
subscription and starts no worker. It refuses a closed account before the
translation request and re-checks under the registration lock for a close
that began meanwhile, so a dead account gains no registration.

Only a primary-mailbox `FolderType` scope is accepted
(`ews_subscribable_folder_id`, which returns the scope's native `restId` so
check and extraction are one step). A non-folder scope would add an empty
`FolderIds`, which EWS rejects, and a foreign folder needs its mailbox's
routing headers while Subscribe sends `EwsHeaders::default()`, so its id
would resolve in the primary namespace. The synthetic default contact book
cannot be translated and is polled.

A session claims the lane lease and parks without scopes. It subscribes to
the deduplicated folder union, yields `Established`, and long-polls
`GetStreamingEvents`:

| Event | Session item |
|---|---|
| Completed poll | `Healthy` |
| Notification | invalidations of the registered scopes |
| Classified error (`ErrorAccessDenied` and the like inside the stream) | `Failed` with its classification |
| Malformed or truncated frame | `Lost` |
| Topology change | `Reconfigure` |
| Stop | `Stopped` |

Every terminal item follows release of the known subscription id. Withdraw
and restore update the scope mask and bump topology; the next session
subscribes to the filtered union and routing uses the same filter. Original
translated ids stay with their handles for restoration.

EWS reads are `Idempotent`. Streaming reads disable net network retries, so
a lost stream ends its session and the engine's lane backoff paces the next.
Subscribe is `Never`. `GetStreamingEvents` uses a chunked response seam and
frames each complete response message before parsing, so notifications
arrive while Exchange keeps the outer response open. Framing keys on the
element's local name, never a serialized `m:` prefix, which is a
writer-chosen alias. Frames have a 1 MiB limit; the decoder copies chunks in
bounded pieces and an oversized frame fails the stream, since a broken push
response must lose its session rather than exhaust memory. The session runs
under its lane lease through `bifrost_types::leased_push_session`, which
drops the body and lease before yielding the terminal item, so a consumer
holding an ended stream can open the replacement session.

### Subscribe task

The Subscribe runs in an admitted task (`subscribe_task`), not the session
body, because an unread answer is a subscription nobody can name. The task:

1. Takes the account's one subscribe turn, held through its disposition, so
   a dropped session and its replacement cannot stack requests against the
   mailbox's subscription cap.
2. Awaits the release of every id no session holds (orphans and releases in
   flight); this is where an open account retries orphans, and it stops once
   close has begun.
3. Re-reads the registered folders and re-checks shutdown, stop and the
   session's presence with no await before the request.
4. Sends, records the id, and hands it over with a two-phase ack.

A record before the ledger is retired is in retirement's claim; a record
after sees `retired` and the task releases it. An answer the session never
took is released at once. A session stopped mid-Subscribe returns `Stopped`
at once and the task disposes of the answer. Failures are handed over with
the same ack, and the task logs any failure no ack confirmed.

Subscribe and Unsubscribe answers bypass the executor's general scans and are
read by `ews::single_result`, which walks
`Envelope/Body/<Op>Response/ResponseMessages/<Op>ResponseMessage`. An id
counts only as a text-only `SubscriptionId` directly under a result message,
and every id closed before the document stops being readable is returned with
the verdict, so a mixed answer, a malformed suffix or invalid UTF-8 after the
id still hands the id over for release. Success is exactly one result message
classed `Success` (no code or `NoError`), one id, in a complete document. An
answer naming more than one id is refused: the request is one
`StreamingSubscriptionRequest`, so several ids are ambiguous coverage, and a
failed session the engine retries, with polling meanwhile, serves an Outlook
user better than folders that never notify. Every named id is recorded and
released before the session fails `Protocol(ParseFailed)` or the provider's
error. An answer naming an id the ledger already holds did not acquire it: a
success naming one is refused, and a refused answer's known ids are neither
recorded nor released, so a live subscription is never torn down on a
stranger's behalf. `ErrorSubscriptionAccessDenied` is terminal
`Authorization(PermissionDenied)` (`NoPermission`) for `PushSubscription`.

### Release ledger

Each known subscription id lives in `EwsLedger` with the transport that
created it. Release claims `Live` or `Orphaned` into `Releasing` with one
shared completion and a claim identity, so only that attempt settles the
entry; concurrent releases wait on the same completion. A claim whose task
panicked or was dropped unpolled fires its completion without touching the
ledger, and the next release treats the stale `Releasing` entry as
`Orphaned`.

| Unsubscribe answer | Ledger |
|---|---|
| Success | id retired |
| `ErrorSubscriptionAccessDenied` | id retired |
| `ErrorSubscriptionNotFound`, `ErrorSubscriptionUnsubscribed` (as the one sound outcome of a complete answer) | id retired |
| `ErrorInvalidSubscription` | kept `Orphaned` (Exchange also answers it across a server restart) |
| Any other failure | kept `Orphaned`, retired ledger or not |

Retiring on not-found is a client policy: Microsoft documents a
wrong-backend not-found for streaming requests without affinity, which this
client keeps none of. Misjudged, a subscription lives to its idle timeout;
retried forever, a gone id would spend the mailbox's EWS budget on every
later Subscribe and close. Nothing bounds retries of an id that keeps failing
otherwise; failures log at warn.

Every session exit that took its id (stop, topology change, transport loss,
classified failure) awaits that release before its terminal item, since no
later session of a parked lane comes back for it. A dropped session leaves
the id `Orphaned` for the next Subscribe or close. A session's own release is
a producer: once the account is sealed it only joins a release in flight and
otherwise leaves the id to retirement. Subscribe is not raced against stop,
so an answer after stop or close is recorded and released; one that never
arrives lapses server-side. Streaming Subscribe has no watermark; the engine
reconciles at the next establishment.

### REST-to-EWS id translation

A Graph folder scope has a `restId`; EWS needs an `ewsId`, and
`translateExchangeIds` is the only supported conversion. `subscribe_ews`
translates once and keeps the pair as `EwsSubscriptionScope { scope,
ews_folder_id }`, which the Subscribe body and notification routing both use,
so nothing re-derives an id. Translation runs on the account's `/me` client;
no arm falls back to sending a `restId`.

The mapping is many to one in both directions:

- `dedupe_by_ews_folder` collapses the union to one entry per
  `ews_folder_id` before the Subscribe body, since whether EWS accepts a
  repeated `<t:FolderId>` is unknown.
- `unique_scopes_for_folder` routes a notification to every distinct scope
  registered against the folder, since each scope owns its own cursor; equal
  scopes collapse, because each repeat costs a full `changes_stream` run.
- Routing is an exact byte match on ids received from Graph; a miss still
  degrades to `HintPayload::Unknown` (account-wide re-check) rather than
  dropping the notification.

The translation call follows three rules:

- **Deduplicate, then chunk** (`translation_input_chunks`). Scopes sharing a
  folder ask once, in first-seen order; Graph caps `inputIds` at 1,000 and
  rejects the whole request above it. One chunk's transport failure is
  attributed to that chunk's scopes (`chunk_failures`, checked before the
  omitted-answer arm), each POST's answers are kept only for ids it carried,
  and the failure is operational, so the arm answers `Err`.
- **Per-id answers** (`reconcile_translated_ews_scopes`). `convertIdResult`
  reports failure per id inside a 200, so `targetId` is optional on the wire
  type. A refusal is `Request(Malformed)` (`ClientBug`) through
  `graph_error::id_translation_refused`, on `ErrorScope::Cursor(scope)` with
  Graph's code as `WireCause::Graph`; routing it through the status mapper
  would classify `CursorInvalid` and restart a scope, which cannot fix an id
  the server declines. An omitted answer, an empty one (blank code and
  message count as no evidence), a target beside any `errorDetails`, a target
  with whitespace or control characters (never trimmed), or disagreeing
  duplicates are `Protocol(ContractViolation)` and operational. Agreeing
  duplicates count once; a blank target reads as absent.
- **Transient codes.** `ErrorInternalServerTransientError`, `ErrorServerBusy`,
  `TooManyRequests`, `MailboxStoreUnavailable` and `ErrorTimeoutExpired` are
  an outage, not a verdict: an operational retryable server failure, and for
  the two busy codes a hintless throttle stamped with the mailbox budget that
  chunk's POST was metered against. The list is closed: a code read as
  transient fails the whole request each time it recurs, while a transient
  code read as a refusal only leaves that folder polling until the next ask.

The call keeps `operation: PushSubscribe` but sets
`GraphErrorContext::idempotent`: this read-only POST runs before any handle,
state or subscription exists, so an in-flight drop is `Retry(SameRequest)`
rather than `Reconcile(TransportDropAfterSend)`. `finish` applies the
override to builder-constructed errors, and the net transport arm re-applies
it through `AccountError::into_builder`, since `NetErrorContext` has no
override channel.

## close() certifies push cleanup

`close()` retires server-side state first, because no subscription dies with
this process. It is `push_tasks::close_account`, and everything before its
final wait runs without an await, so a close future dropped after its first
poll has already published the whole retirement:

1. Cancel the shutdown token (`close()`'s only cancel).
2. Seal the push registry (`PushTasks`) and, in the same critical section,
   spawn and track a retirement root. Every close publishes one, so a
   repeated close retries webhook rows and EWS ids an earlier attempt failed
   to delete, and each close waits on every root still running.
3. The root marks the EWS ledger retired and claims a release for every
   `Live` and `Orphaned` subscription (Exchange caps streaming subscriptions
   per mailbox). It starts the webhook walk at once: one store step
   (`WebhookStore::retire_instance`) retires the instance, takes its leases
   and intents, revokes the intents on every account and enumerates the rows.
   Every lease install checks the retirement under that same lock, so a lease
   either precedes the enumeration and is released by the walk or is never
   installed; the token alone could not fence a check-then-commit on another
   thread. The walk visits each resource under its own lock, all
   concurrently, releases every lease this account holds, condemns every row
   nobody holds live (rollback debt, or leases of an account dropped
   unclosed), and claims or joins the DELETE of every handle-only debt id.
   Each row's DELETE starts as soon as it is planned, none under a lock. A
   row another account still holds live (a reopen's replacement) is not
   deleted. Other accounts' debt visible at enumeration is retried too.
4. Wait, under one five-second budget, until no tracked task is unfinished,
   rescanning after every pass.

The registry has two doors:

- **Producers**, work that may touch the server on its own initiative (a
  subscribe, `push_unsubscribe`'s release, a renewal step, a withdrawal pass,
  an EWS Subscribe, an EWS session's own release), go through admission,
  which refuses once sealed, atomically with the seal. A refused
  `push_unsubscribe` answers `AccountClosed`, since the walk owns every lease.
- **Children**, cleanup owed by work already counted (EWS releases claimed by
  the root or a Subscribe task, webhook DELETEs claimed by any owner), go
  through `track`, which always succeeds; each is published before its parent
  can finish, so the rescan cannot miss one.

Release claims and task publication take the ledger lock before the task
registry lock. A join clones shared wrappers over task handles rather than
taking them, so
concurrent closes wait on the same tasks and dropping one close detaches
nothing another waits on.

`Ok` certifies that every push effect this account admitted has settled. It
does not certify server-side success: a DELETE or Unsubscribe failure is
logged, webhook rows stay condemned debt and handle-only ids bare debt (which
the debt sweeper of any open account of the factory and the next close of any
of them retry), and a failed EWS Unsubscribe stays `Orphaned` for this
account's next close. An Outlook user removing an account expects teardown to
be over when the client says so, and a server that refused a delete is not
something they can act on.

| Result | Meaning |
|---|---|
| `Ok` | every admitted push effect settled |
| `Err(Internal(LimitExceeded))` at `AccountOperation::Close` | the budget ran out with cleanup running; tasks are never aborted and a later close waits again |
| `Err(Internal(RuntimeFailure))` | a cleanup task panicked; latched, so every later close reports it |

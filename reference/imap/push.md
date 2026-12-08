# Push

This page covers IMAP push: lanes and sessions, subscription admission,
NOTIFY registration, folder exclusion, withdraw and restore, and the
invalidations a session publishes. Typed events and NOTIFY flags are on
[protocol.md](protocol.md#typed-events); the session pool is on
[account.md](account.md#session-pool).

## Push lifecycle

Push is driven by engine-owned sessions. The open-time push capability gates
capacity: without IDLE, capacity and lanes are zero and subscriptions fail
admission, NOTIFY or not. `push_lanes()` returns no lanes at zero capacity,
one Connection lane with NOTIFY, otherwise one per carved-out push slot.
Capacity and worker topology are fixed at open from the admission profile,
even if a later dial advertises different capabilities; NOTIFY topology lives
only on the push state.

Subscribe registers scopes and bumps the assignment watch only when it
accepted at least one; it spawns nothing. Each `push_stream(lane, stop,
gate)` claims a shared lane lease, waits for an assignment, reserves
capacity, dials, SELECTs, registers NOTIFY and yields `Established`.
Completed IDLE rounds yield `Healthy` and mapped invalidations. Setup alone
never resets the engine's backoff (5s to 300s). Every connection error ends
`Failed`; EOF ends `Lost`. Stop completes the IDLE DONE handshake and bounded
LOGOUT before `Ended(Stopped)`. Drop releases the session; physical capacity
stays held through driver exit. There is no provider retry loop, broadcast
queue or terminal latch, and Connection sessions ignore the maintenance gate.

Event meaning belongs to `account/push.rs`. RECENT, EXISTS, EXPUNGE, VANISHED
and FETCH invalidate the selected folder: enterprise users expect mail
delivered through another client to appear even when RECENT is the only hint.
STATUS, LIST and mailbox METADATA invalidate their named folder;
empty-mailbox server metadata and other extension responses invalidate the
account. NOTIFICATIONOVERFLOW invalidates account-wide coverage and ends the
session `Lost`; the next session reissues NOTIFY through normal setup, since
enterprise users expect non-selected folder updates to resume once the server
clears registration. Local queue overflow invalidates account-wide coverage
without discarding a valid NOTIFY registration.

## Admission

Admission is per scope, under the same lock as the insert, so two concurrent
subscribes cannot both take the last slot:

- A folder already pushed costs no new session and is always admitted.
- Without NOTIFY, a new folder is admitted in request order while
  `covered.len() < push_capacity`; nothing is admitted at zero capacity.
- A folder name that fails `MailboxName::new` (NUL, CR, LF) is refused into
  the failed lane, and so is an indexed DAV collection scope: no worker can
  SELECT either, and admitting one would report it pushed while burning a
  slot.
- Excess scopes are in `PushSubscription::outcomes().failed()` as
  `Unsupported(PushSubscribe)` with budget-specific diagnostic text; a
  subscribe that accepts nothing returns no handle. An empty scope list is
  `Err` (`Request(Malformed)`), the trait's answer for a request that covers
  nothing.

Every admitted folder has a worker, because without NOTIFY admission caps the
admitted set at the worker count; but a folder's slot index is recomputed
lexically from the whole subscribed set on every wake, so it is not stable
across subscription changes even though coverage is. bifrost-sync registers
the handle with the succeeded scopes, keeps every requested scope as push
intent for reopens, and keeps the refused ones polling; it never suppresses
polling on push coverage, which keeps a refused folder visible.

Every fallible step (closing the outcome ledger, drawing the handle, building
the `PushSubscription`) runs under the lock before the insert, so an `Err`
never leaves a watch with no handle. A handle is `imap-idle-<32 hex>`, 128
random bits drawn only when something was admitted (a failed entropy source
is `Internal` and inserts nothing): bifrost-sync retries an orphaned handle
against whichever instance is current, so a per-instance counter would let a
replacement mint the orphan's string and the stale retry remove its live
watch. Unsubscribe frees a slot once a folder's last handle leaves; an unknown
handle is a no-op.

## Acquisition

Push always dials fresh and never adopts or parks a data member
([account.md](account.md#session-pool)). To make room it can retire a parked
member of its own or a sibling pool, or wait for a checked-out member, which
can take as long as a data stream; polling continues meanwhile.

Acquisition has two phases. During the capacity wait, subscription changes
re-choose the assignment keeping the same pending reservation, or drop it if
no folder remains. During dial and authentication only shutdown and
cancellation interrupt; a subscription change never wastes a dial, and the
assignment is re-chosen before SELECT. Assignment changes use a latched watch
version marked seen before choosing, so changes during setup stay visible to
the first IDLE round. Push snapshots folder entries before reserving its
session ([account.md](account.md#folder-registry)).

A session that waited for a push slot or shared capacity publishes a
per-folder invalidation after SELECT and NOTIFY handling and before
`Established`, for its selected
folder and, if registration succeeded, every other folder NOTIFY accepted. It
compensates for the window the wait stretched (polling already covers it), so
changes made while adding a watched folder appear too. Immediate acquisition
emits no such wait compensation (registration fallbacks and denials still
invalidate as described below). Same-session re-IDLE instead invalidates newly covered
non-selected folders after NOTIFY SET acknowledges them. A refused
registration keeps the coarse coverage-loss invalidation; a later successful
one invalidates all newly restored non-selected coverage. This invalidation is routine in
two accepted places: a reassignment redial usually waits for its previous
session's LOGOUT tail (just after the interrupt's account-wide `Unknown`), and
a first push session opened while discovery and inventory hold every data
session publishes just after subscribe.

## NOTIFY registration

On an account without NOTIFY every admitted folder has its own worker, so a
session never issues `NOTIFY SET` and does not warn about other folders. Only
a NOTIFY account whose session lacks the capability warns and invalidates
coarsely. A same-folder subscription change re-IDLEs on the same connection;
a different assignment invalidates broadly and ends `Reconfigure`. A
same-connection round whose list shrank to the selected mailbox sends
`NOTIFY NONE` before the next IDLE, so the server stops pushing for the
dropped folder. Each NOTIFY round is stamped when its list is built.

NOTIFY retry and reconcile failures report `UnitFailed`, keeping
selected-folder coverage plus coarse invalidations. A definite tagged refusal
may degrade with a support-only warning; a refused setup keeps its
`AccountError` on `WarningKind::NotifyRefused` while the fallback runs.
Authentication, authorization, BYE and transport failures end `Failed`.

On tagged OK, NOTIFY SET attributes RFC 5465 `\NoAccess` LIST rows to
matching requested folders by typed identity; each denied folder gets a
scoped `NotifyRefused` warning and invalidation, and healthy folders keep
coverage, as an enterprise user expects when another folder loses push
access. On a tagged refusal, a named shared-folder permission denial excludes
that folder at the current subscription version; a refusal naming no
matching mailbox has no folder scope. If the registration exchange reports
NOTIFICATIONOVERFLOW, the session invalidates at account scope and ends
`Lost` before publishing coverage for that exchange.

## Exclusions

A SELECT refusal excludes a folder only for terminal recovery or
`DisableScope` for that folder, reports `UnitFailed`, then ends
`Reconfigure`. Account-wide directives and repairable scope failures end
`Failed` without excluding; BYE and IDLE errors never exclude. Exclusions are
stamped with the subscription version and expire when the subscribed set
changes or the account is replaced, so stale attempts cannot exclude a new
version's folder. Lanes take their slot from the filtered lexical assignment,
so an exclusion shifts higher slots and makes those sessions reconfigure once.
All-excluded lanes park on the assignment watch; INBOX fallback never bypasses
exclusions.

### Withdraw and restore

`push_withdraw_scope` (bifrost-sync quarantined the folder) removes it from
lane assignment and every `NOTIFY SET` list but leaves it in its handles, so
admission keeps its slot reserved. `push_restore_scope` returns it without
evicting a folder admitted meanwhile, and clears its own exclusion even when
the folder was never withdrawn. An Outlook user expects push to resume when a
folder restart installs a fresh cursor before the earlier refusal can be
applied. Deferred inventory also restores push when it installs a live cursor,
before refreshing memberships; that restore belongs to the installing account
and folder lifecycle, so deletion, quarantine and replacement can supersede
it.

Each withdraw or restore bumps a transition counter separate from the
subscription version. A SELECT or NOTIFY refusal whose attempt read the
assignment before a transition neither excludes nor reports `UnitFailed`
(which would re-quarantine a freshly restored cursor), and only re-chooses;
sibling exclusions survive. A refusal naming several folders is validated
once and yielded one at a time, and since the engine may act on one before
pulling the next, each is rechecked before its yield (`still_excluded`): a
folder withdrawn or restored since is not reported, and its own next poll
reports a revocation that still holds. When the caller supplies a scope
observer, SELECT and NOTIFY sample that identity per target before sending and
attach it to the refusal, so a restart after the provider yields the event
still leaves a restored folder online: sync judges the refusal against the
observed cursor.

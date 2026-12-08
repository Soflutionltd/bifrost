# Retained selections

This page covers how the account serves a folder whose UIDs are not sticky
(RFC 4315 section 3): it keeps the folder selected on a session of its own and
serves every lane from that selection. The sticky-folder sync path is on
[sync.md](sync.md); the pool the sessions come from is on
[account.md](account.md#session-pool).

A UIDNOTSTICKY folder may renumber at every selection, even under an equal
UIDVALIDITY (a timestamp-epoch store reselected within one clock second), so
an id minted by one selection names nothing in the next. Refusing such a
folder would hide its mail, which removes a capability; only the poller's
UID-watermark calls refuse it. UIDs are stable within one selection of one
session, so the account keeps that selection. The code is in `retained.rs`
(`RetainedSelections`).

## Ownership and leases

`RetainedSelections` holds at most one entry per folder: a pool session
detached from the parked list (`PooledConn::detach`; its permit stays with its
driver, so the physical cap counts it), selected read-write, and a
client-minted `HeldGeneration` of 128 random bits that is never reused. A
`READ-ONLY` answer stays read-only; a folder that refuses SELECT but allows
EXAMINE is retained on the EXAMINE, so its mail stays readable, and every
write on it is refused before its first command, so a move never lands its
COPY when the source STORE cannot follow.

Only the owner changes the session's selection, by UNSELECT at expiry. Lanes
borrow it with a `HeldLease`, a read guard on the entry's gate checked against
the expected generation, the registry incarnation, and the session being
reusable and still selected on the folder. The driver runs commands in
submission order, so a command submitted under a lease runs before the
owner's UNSELECT even if its caller is cancelled after submitting. Expiry
removes the entry, takes the write guard (waiting out every lease), then
UNSELECTs and parks the session, or retires it when UNSELECT is unavailable or
fails.

Taking a lease never waits: a writer exists only once the entry is
unpublished, so a lease of a published entry is granted at once and one that
would queue behind a writer is refused as stale. A retained walk blocked on
its consumer therefore delays only its own expired generation's release,
never a hydration of an id it just emitted. A walk's terminal `Final` and
`Done` are reserved first and enqueued under the lock that withdraws
generations, together with the cursor, residency start and the folder's
retained-walk record; a generation withdrawn meanwhile ends the walk with the
stale-selection error and certifies nothing.

## Identity

Every id, snapshot thread handle and cursor the selection publishes has the
generation: `imap3:<len>:<folder>:<generation>:<uidvalidity>:<uid>`,
`imapthread3:...` and `FolderCursor::Held`. The identity generation is `0xFF`
plus the 128-bit generation, so it never equals a wire-epoch form, and it does
not change across polls of one selection: the engine's scope lineage begins
once per establishment, not per poll. Held state has no message view; its
generation is drawn per open and never survives one, so a persisted Held
cursor restarts its folder once per account open.

## Admission

`admits(held, selection, live, id)` is the redemption rule. A retained
selection admits exactly the ids it minted with the UIDVALIDITY it reported.
An ordinary selection admits wire-epoch ids under `admits_earlier_handle`
(equal UIDVALIDITY and no UIDNOTSTICKY) and never a retained selection's.

Batch and single-message hydration, the raw read and the poller's
`fetch_raw`, mutation preflight (dispatch and every follow-up command),
`draft_send`'s fetch, thread expansion and search resume all check out through
`ImapAccount::checkout_walk`. Ids of a live generation run on its selection
with no SELECT. Expired retained ids fail with scoped `CursorInvalid` and
`RestartScope` before pool checkout or SELECT, and no UID command is sent for
them. Wire ids and inventory UID windows also fail before selection while the
folder is held and its latest selection reported UIDNOTSTICKY; if a newer
selection found the folder sticky, they use an ordinary selection under its
epoch check. Batches group targets by generation within each folder, so a
live retained id and a valid wire id each use the selection that admits it.

An enterprise user who opens a message whose folder was renumbered sees it as
no longer available while the folder refreshes, never a different message,
and a queued change to it fails rather than being rebound by guess. There is
no cached-body fallback and no guaranteed refresh: the refresh is the engine
supervisor's best-effort reaction to `RestartScope` on direct calls.

## Minting lanes

Inventory (a full walk), search and native thread expansion mint ids the
caller will hold, so they run on the folder's retained selection
(`open_minting`). A folder first found not sticky by an ordinary selection
gives that selection up before minting anything and is retained in its place.

A retained walk enumerates the selection's UIDs once with UID SEARCH ALL (the
establishing UIDNEXT has aged) and fetches them in groups of 1,024, highest
first, so a sparse UID space costs no empty commands. Each FETCH completes
before its pages are sent, so the walk never holds a FETCH open on the shared
session while it waits on the consumer. Only rows for the requested UIDs are
taken, merged per UID, since the shared session also carries unsolicited
FETCH data. A listed UID whose row lacks FLAGS or never comes (an
unattributable row, or an expunge between the two commands) is owed: it gets
the inventory obligation and stays in the baseline as undelivered, never
certified absent. The cursor records the canonical flag set (sorted, without
`\Recent`) of every UID delivered.

A retained walk does not yield its session to queued opens: giving up the
selection would invalidate the ids it minted. It sends while holding its
lease, which is fine since lease admission never waits on it.

## Changes

A `Held` cursor is polled inside its selection only: UID SEARCH ALL, then UID
FETCH of FLAGS for the live UIDs in groups of 1,024 (one operand for a sparse
folder could outgrow a server's line limit), diffed against the cursor's
case-folded flag sets:

- a UID gone is `Removed`
- a new UID is `Added`, and so is an undelivered one when its FLAGS first
  arrive; membership is delivered once
- after that, a UID whose flags differ from the last observed, or are observed
  for the first time, is `Updated`

The search is the membership authority: a live UID the FETCH answers without
FLAGS, or does not attribute, keeps its last state and is never read as
removed. A failed command emits and installs nothing. An expired generation,
or a selection reporting another UIDVALIDITY, is the stale-generation error
and the folder re-establishes. A wire-epoch cursor on a folder that now has a
live retained selection, and every wire-epoch strategy whose fresh selection
reports UIDNOTSTICKY (even at an equal UIDVALIDITY), restart the folder the
same way instead of computing a delta that could name the wrong messages.
Retained polls end on `Done`, never a sticky-folder frontier.

A retained selection never reads or writes the MODSEQ cache
(`FolderWalk::without_modseq_cache`): it is keyed by wire UIDVALIDITY, which
such a folder can repeat over renumbered mail. Not-sticky folders never get
pending flag checks; the poll fetches and compares flags itself. Push keeps
its own session and SELECT as a wake-up source and never mints identity.

## Mutations

Mutations on one retained selection take turns (a per-selection lock held
across every command of one mutation): the session is shared, and a destroy's
`UID SEARCH DELETED` and plain EXPUNGE must not let another lane's `\Deleted`
in between. Ordinary pooled sessions keep that window against each other and
against other clients. A mutation whose turn comes after another lane left a
command abandoned on the shared session sends nothing and fails its targets
unsent. A destroy's deferred partial-commit record names the generation with
the UIDVALIDITY, so an expired and a live id that share both are never both
reported as marked deleted.

APPENDUID or COPYUID naming a folder last selected not sticky mints no id (RFC
4315 has the server omit them there): draft create returns `Created` without
an id, Sent filing reports `Filed { id: None }`, and a move fallback's
partial-commit record names the destination folder only.

## Expiry

A generation ends on:

- disconnect or an abandoned command (a lease dropped on a session left with
  an abandoned command ends it at once, so a stalled session does not keep its
  slot and permit)
- the session leaving the selection
- the folder's registry entry being replaced (LIST or NOTIFY reconciliation,
  deletion and recreation)
- account close, idle release, and a hierarchy barrier

### Hierarchy barriers

Container rename, move and delete install a barrier over the source and
destination names and their subtrees (matched on wire identity, so names that
only display alike stay distinct) before they check out a session, carried
into the detached commit task until the write and its refresh end. A delete
refused as non-empty therefore still ends the folder's retained selection.
While a barrier lives no covered folder is retained.

An establishment under way below it is waited for; its SELECT straddled the
barrier, so it publishes nothing and closes its session rather than parking
it selected (the pool's deselection before a rename looks only at the edited
name, not a selected descendant). The barrier precedes the edit's own checkout
because that establishment may be waiting for the same session. A covered
entry nobody is using is UNSELECTed before the write goes out; one a lane is
still using is released when that lane lets go, the rule the pool applies to
checked-out members, since waiting could wait on a walk that is itself waiting
for the edit's caller to drain its stream.

### Establishment

Establishment is single-flight per folder: a minting lane, a search or a
barrier that finds one under way waits for it, and a lane then leases what it
published. A walk begun on a registry incarnation since replaced never
replaces a live entry, and the incarnation is checked under the publishing
lock. A read-write SELECT that fails during establishment hands the lane back
to its ordinary path.

## Capacity

Slots are `pool_cap` minus the push carve-out minus one, so ordinary work
keeps a session; zero slots disables retention. Each retained folder is one
session fewer for ordinary work; an ordinary walk gives its session back
whenever its consumer stalls, so a consumer that awaits a hydration before
draining is not stuck behind it. Push and retained selections also reserve
against a shared ceiling of one less than the physical cap, across
overlapping account instances. When a retention claim has capacity under both
ceilings, it waits at the ordinary checkout for a session to use. A user
expects queued folders to become readable even during other mail activity,
with room for ordinary work while folders and push stay open.

An entry stays counted against its local slots until its session is back, so
a release still waiting on a lease never lets a new establishment take the
session ordinary work needs; a removed entry stays findable by name until
then, and a barrier covering it waits for its UNSELECT unless a lane still
holds it. Every lookup sweeps, and a background sweeper (while anything is
retained) sweeps every 5 minutes, releasing an entry with no lease for 60
minutes (twice the engine's default longest poll interval), an unusable one,
and one whose incarnation the registry no longer lists.

### The one-shot fallback

A not-sticky folder that finds no slot uses a fresh selection when it has to
walk, and each fallback walk establishes a new lineage. Its minting lanes
mint under a one-shot generation (`Opened::minting_generation`) that no
selection owns, so their ids and cursors are refused everywhere as stale: wire
ids would be admitted by a later selection of a folder that turned sticky
under an equal UIDVALIDITY and name whatever then holds the UID. Its rows are
listed at once nonetheless, at zero slots too: an enterprise user expects a
folder to show its mail, and an item that opens as no longer available until
the folder's turn beats an empty folder.

The one-shot walk does not yield to queued opens and does not wait on its
consumer: a page the channel cannot take at once is kept in order while the
walk keeps fetching, and the session is dropped before what was kept is sent.
An open queued behind it waits for its remaining FETCH commands, never the
consumer, and the buffer is folder-sized at worst, like the UID list and flag
baseline the walk already holds. Ending the walk to relist after the open
would not work: its UIDs do not survive a reselection, so each relist would
meet the same queued checkout and never finish.

## Rotation

More not-sticky folders than slots take turns, so each becomes openable in
bounded time instead of the first ones holding their slots indefinitely. A
folder that asks for a slot (an establishment, or a minting lane discovering
UIDNOTSTICKY) and cannot take one joins a waiter queue in first-asked order.
Every vacancy is granted to the oldest waiter without a grant, and no other
folder may take a granted slot: the waiter claims it at its next
establishment, normally through recovery from its next eligible poll.

While a waiter has no grant and the slots are full, the owner expires the
least recently used entry whose turn is served:

- 10 minutes after the first inventory walk on its generation completed, or
- 30 minutes after establishment when no walk ever completed (a
  search-established or cancelled entry)

An entry with a minting lane on it is never chosen, so a walk is never cut off
while it publishes ids. The residency floor keeps two folders from
invalidating each other's handles on every poll. A rotated-out folder queues
again.

A waiter leaves the queue when it has not asked for 60 minutes, its
incarnation was replaced, a barrier covers it, or it was found sticky. One
whose claim's SELECT fails goes to the back without its grant; one that cannot
reserve shared headroom keeps its place and grant. The guarantee is
conditional: a holder's minting lanes must end (the consumer drains them), and
residency counts from the walk's terminal send, so a consumer lagging behind
spends part of the turn.

IMAP publishes a best-effort `Account::scope_wakes` hint when the local slot
is free of teardown and shared headroom is available. The channel is always
offered and shared with data-command evidence
([sync.md](sync.md#scope-wakes-from-data-commands)); retention wakes are not
gated. The engine uses the hint to bring the waiting folder's ordinary poll
forward, and the next scheduled poll also rechecks headroom another instance
released.

### Viewed folders

Consumers using the engine call `SyncEngine::set_viewed_scopes` to record the
view and bring forward a poll for a newly viewed folder with a live poll task;
assert the view again after account replacement. `Account::set_viewed_scopes`
replaces the set of folders the user is viewing, each bound to the registry
incarnation current at the call, so a folder deleted and recreated under the
same name is not promoted and an unknown folder is ignored.

The next vacancy goes to the oldest viewed waiter without a grant, ahead of
older waiters without one, unless one of those was already jumped while it
held its place: a place held continuously without a grant has at most one
younger grant ahead of it, however often the view changes. An enterprise user
expects the folder in front of them to become readable first, and every other
folder still to get its turn. The jump is committed only when a grant is
assigned, so a view that ends first spends nobody's place, and a jumping grant
moves in front of the waiters it jumped, so claims and wake hints follow grant
order. Grants made, residency, minting pins, pool readiness, first visibility
and zero slots are unchanged. The setter only records the set; it takes effect
at the next grant decision (a lookup, establishment or sweep). A failed
claim's requeue and the end of its reservation happen under one lock, so no
sweep sees the folder queued while still counted as establishing; its new
place at the back starts unjumped.

### Live drive deferral

Once a folder incarnation completes an inventory walk on a retained
selection, an installed cursor that misses capacity waits through
`Account::defer_changes`, keeping its last committed rows: a user waiting for
another readable turn should keep seeing the folder's last listing. The check
renews the folder's place and releases admission between attempts. A live
selection can still drive changes, and a claimable waiter lets its expired
cursor request normal re-establishment and lineage replacement. Readiness is
advisory, so establishment still checks capacity at checkout and publication;
the next scheduled poll rechecks if a checkout returns without a hint.

Scoped recovery uses the same policy through `Account::defer_establishment`,
so an expired-handle read can request recovery without discarding the last
listing; a cursorless recovery scope is rechecked by the engine's timer.
Deferred attach keeps its inventory position while sibling scopes proceed. A
scope waiting after an account-wide schema clear owes only establishment when
capacity returns. Reattach consults the replacement account's policy for
cursorless scopes and schedules deferred establishment only after cutover.
Eligibility belongs to the folder entry that completed the retained walk: a
replacement entry can still list the folder on its first visit, and zero
slots still permit the one-shot listing.

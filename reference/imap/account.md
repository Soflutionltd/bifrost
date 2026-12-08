# Account, pool and folder registry

This page covers the `ImapAccount` that implements `bifrost_types::Account`:
the factory and open, the UID polling surface, the session pool and its
physical budget, bandwidth and metering, close, the folder registry and
folder lifecycle, shared folders and namespaces, account roles, and DAV
composition. Sync, mail, search, submission and push have their own pages
(see [imap.md](../imap.md)).

## Opening an account

The `Account` impl lives under `crates/imap/src/account/`.
`ImapAccountFactory::open(account_id)` opens a connection pool, lists folders,
builds capabilities, and threads the engine account id into bandwidth
admission and optional byte accounting. `factory.rs` does, in order:

1. Bring the primed connection to `UTF8=ACCEPT` (see
   [sync.md "Message views"](sync.md#message-views)).
2. Run `ID` when advertised; failures are non-fatal. A trimmed,
   case-insensitive exact `name` of `"icloud"` or `"icloud imap"` turns
   QRESYNC off for the account; substrings do not.
3. Negotiate QRESYNC (see
   [sync.md "QRESYNC negotiation"](sync.md#qresync-negotiation)), then pin
   the committed message view.
4. LIST personal folders, then NAMESPACE and shared-folder discovery (see
   [Shared folders](#shared-folders)).
5. Open composed CardDAV and CalDAV accounts when configured (see
   [DAV composition](#dav-composition)) and build the `DavScopeIndex`.

The public account module re-exports the factory and config types
(`ImapAccountFactory`, `ImapAccountConfig`, `ManageSieveConfig`, the
submission config types) under the path `bifrost_imap::account::{...}` and the
UID polling surface; the crate root re-exports both. `ImapAccount` itself is
`pub(crate)`. Public enums and structs are limited to that surface and are
`#[non_exhaustive]` absent a strong reason (`ImapMessageRef` keeps private
fields and validating constructors instead).

`capabilities.rs` builds `AccountCapabilities` at open; the live accessor
adjusts `draft_create` as the registry changes (see
[Account roles](#account-roles)). `discovers_foreign_namespaces_on_rediscovery`
is true when any NAMESPACE `other` or `shared` descriptor has a non-empty
prefix (`namespaces_advertise_foreign`), and also when NAMESPACE fails, since
the foreign surface is then unknown. IMAP emits no scope-lifecycle events and
enumerates foreign namespaces at open; consumers use the flag to decide
whether a periodic `SyncEngine::reattach` can find shares granted after open.

`Account::protocol` returns `Protocol::Imap`, including for inherited default
method refusals.

## The UID polling surface

`poll.rs` is the one published surface beside the factory, for consumers that
track arrivals per folder by UID instead of running change streams: a message
moved in with an old INTERNALDATE has a fresh UID, so a UID watermark sees
what a date search misses. It is IMAP-specific because UIDVALIDITY and UID
mean nothing on other providers.

- **`ImapMessageRef::parse(&ObjectId)`** is the typed view of a message id:
  container (the canonical `containers_list` spelling, wire identity kept),
  view (`view()`, `None` for a held ref or a historical id of unknown view),
  `UidValidity`, `Uid`. It normalizes every spelling the decoder accepts.
  `object_id()` mints the canonical id: `imap4`, or `imap3` for a ref from a
  retained selection, keeping its generation; a historical ref keeps `imap2`
  and is never promoted. `ImapMessageRef::new(container, view, uid_validity,
  uid)` takes the view the UID was observed in, never the poller's current
  view attached to a saved UID. Equality and hashing use mailbox identity,
  view, UIDVALIDITY, UID and generation, ignoring the cached container
  spelling. The `Account` methods still answer under the exact submitted
  string; the ref is where canonicalization happens.
- **`ImapAccountFactory::open_with_poller(account_id)`** opens through the
  same path as `open` and returns the `OpenedAccount` plus an `ImapPoller`
  over the same instance. Closing the account closes the poller; a later open
  is a new instance an old poller never follows.
- **`ImapPoller::observe`** reports UIDVALIDITY, UIDNEXT and EXISTS from one
  EXAMINE. A missing or zero UIDVALIDITY or UIDNEXT is
  `ProviderFailure::Missing`, never a guessed 0. A `UIDNOTSTICKY` folder is
  `Unsupported(op)` scoped to `Cursor(Folder)`, since UID tracking would see a
  generation change on every selection; a folder held in a retained selection
  gets that answer without an EXAMINE. `FolderObservation::scan` builds a
  `UidScan` of the observation's own view and generation.
- **`ImapPoller::list_uids(container, UidScan)`** enumerates one generation. A
  UIDVALIDITY or view other than the scan's answers
  `UidListing::GenerationChanged` (naming the account's view) and lists
  nothing; returned refs carry the observed view. The bound is `through`
  clamped to UIDNEXT - 1; `from` above it returns an empty page with
  `completed_through: None` without a SEARCH, so `*` is never sent and the
  `n:*` rule cannot surface a UID below `from`. Otherwise it searches
  `UID lo:hi` windows of 65,536 UIDs (well under the ESEARCH expansion cap),
  at most 16 per call, filtering, sorting and deduplicating. `refs` are
  exactly the UIDs the server reported in `from..=completed_through`; when the
  limit cuts a window, `completed_through` is the last kept UID, and
  `next_from` resumes past it while the bound is unreached. Continuation is
  expunge-stable. With an open `through` the bound is re-derived per call, so
  a caller wanting a finite pass freezes it.
- **`ImapPoller::fetch_raw(&ImapMessageRef)`** answers
  `RawMessage::{Message(Bytes), Absent, GenerationChanged { observed },
  ViewChanged { current }}` through the raw read core and its 256 MiB budget.
  A wire ref of another view, or a historical one of unknown view, is
  `ViewChanged` before any selection; an ordinary `UIDNOTSTICKY` selection is
  refused before the generation is judged; a retained selection's ref is read
  in that selection while it lives. Every other failure is a classified
  `Err`.
- Errors carry `SearchMessages` (observe, list) or `OpenRawRfc822` (fetch);
  shared-folder permission denials map to `ScopeRevoked` as the raw read does.
- `(container, view, UIDVALIDITY, UID)` is unique only within one account, so
  consumers key persisted state by account too. A rename is a container
  identity change.

## Module map

Each `Account` method group has a file: `capabilities.rs`, `inventory.rs`,
`changes.rs`, `get.rs`, `blob.rs`, `mutate.rs`, `push.rs`, `close.rs`,
`scopes.rs`. Beyond those:

| Module | Owns |
|---|---|
| `factory.rs` | config, open, DAV attach, `ID`, QRESYNC and UTF-8 negotiation, LIST, shared-folder discovery |
| `pool.rs` | data checkout under the physical session budget |
| `folder_registry.rs` | mailbox map, per-folder caches, roles, namespace classification |
| `envelope.rs` | cursor envelopes, id and thread-handle codecs |
| `mailbox_identity.rs` | the `~imap-wire:` envelope and account ordering |
| `retained.rs` | retained selections ([retained.md](retained.md)) |
| `scope_router.rs` | `ImapFolder` admission and DAV routing |
| `mail_actions.rs` | direct and composed mutations, partial-commit projection, the importance keyword |
| `message_targets.rs` | snapshot and native conversation targets, per-folder grouping, UID operands |
| `message.rs`, `hydration.rs` | typed hydration, MIME projection, FETCH selection and preview floor |
| `compose/` | send, drafts, Sent copies; `headers.rs` parses envelopes and strips Bcc |
| `search.rs`, `search/attachment.rs` | filter compilation, paging, attachment evaluation |
| `containers.rs` | container snapshots, MYRIGHTS projection, hierarchy edits |
| `settings.rs` | quota and unsupported primitive results |
| `sieve.rs` | the filter adapter over `crate::sieve` |
| `topology.rs` | namespace evidence |
| `parts.rs` | BODYSTRUCTURE part traversal and part-handle codec |
| `error.rs` | IMAP account error construction ([errors.md](errors.md)) |

Tests for split mail-action modules live in each owner's `tests.rs`;
submission header tests in `compose/headers/tests.rs`. Cross-method account
transcripts live in `scripted/`, grouped by send, draft send, mutations,
changes, push, polling, raw reads, search, hydration, containers and
selection, with shared fixtures in `scripted/test_support.rs`.

## Folder identity

The registry keys on `MailboxName`. Folder and container ids, and the folder
component of object, thread and part ids, keep a noncanonical wire identity in
a `~imap-wire:` base64url envelope with the mode and octets. Escaped ids use
canonical identity octets and mode, so equal names have equal ids whatever the
LIST connection's mode. Canonical names keep plain string ids; literal names
beginning with the reserved prefix and control-bearing names are escaped too.
Display names stay readable. Scope routing, grouping, correlation, push
admission and error and throttle keys use this identity. LIST-STATUS pairs
duplicate responses in arrival order only when their mailbox identities
match.

Account order (`MailboxName::cmp_account_order`) is display name, then
canonical wire octets and mode, so folder order is deterministic across
registry rebuilds. Object ids, thread handles and their views are on
[sync.md "Object ids"](sync.md#object-ids).

Account SELECT callers pass `SelectPurpose`: `Sync(cursor)` for the three
changes strategies, `Read` for inventory, hydration, raw reads, polling and
PIM reads, `Mutate` for writes. Only `Sync` may carry QRESYNC parameters;
reads do not consume replay payloads, so they must not request changes that
would be discarded. Mutation preparation is a plain read-write SELECT: it
needs the live UIDVALIDITY, does not replay VANISHED history and does not
warm the MODSEQ cache.

`account::scope_router` owns `ImapFolder` construction. Cursor routing and
membership routing through `DavScopeIndex::imap_mailbox` return this admitted
type, and inventory and changes tasks consume it rather than decoding their
scope again. PIM container operands (copy destinations, removal sources,
hierarchy operands, nested search restrictions) enter through
`DavScopeIndex::imap_container`, which rejects DAV-owned legacy collection ids
before any IMAP command; malformed identities keep the caller's operation.
Bulk moves validate destination ownership the same way before opening any
source. An enterprise user expects composed DAV collections never to become
IMAP SELECT or move targets.

## Session pool

`ImapAccountConfig::pool_cap` caps physical IMAP sessions, clamped to at
least one, counted from connector start through driver exit, including push,
replacement dials and LOGOUT tails. `idle_connection_budget` is the
non-NOTIFY push ceiling (see its field doc for the default), carved out of
that cap. With `headroom = pool_cap.max(1) - 1`, push capacity is
`min(idle_connection_budget.max(1), headroom)` without NOTIFY and
`min(1, headroom)` with it. The last session stays for data; `pool_cap = 1`
disables push and advertises `PushCapability::None`. SMTP submission, DAV and
ManageSieve have separate limits.

Every session owns a permit from connector start through driver exit; parked
members keep theirs. Checkouts adopt local parked members (affinity first) or
dial. Returned members go directly to the best-ranked waiter (see
[Work-class priority](#work-class-priority)), parking only when nobody waits,
so a re-checkout cannot barge. The session semaphore is FIFO; a simultaneous
member and permit grant keeps the member and releases the permit. The
connector spawns as its final step and takes the lease handoff without an
intervening await, so cancellation cannot leave an unregistered live driver.
Every dial gets the account meter and bandwidth budget and is brought to the
account's UTF-8 view and QRESYNC policy before handout. At the cap, discarded
and non-reusable sessions can delay the next dial through the bounded LOGOUT.
Replacement on pre-UNSELECT servers can wait behind older acquisitions while
holding no session.

Fresh acquisition for push and replacement never adopts: it queues once on
the session semaphore before retiring its own or a parked member (bounded
LOGOUT, then terminate and join). Push never adopts a data member because a
previously selected session may carry unsolicited mailbox-less FETCH, VANISHED
or EXISTS events, which would land in the wrong folder's cache.

The data checkouts are exclusive: a `PoolMember` leaves the idle list until
its `PooledConn` drops, and push workers dial separate connections.

### Physical session budget across instances

Factory opens share the Net bandwidth registry's physical-session budget by
account id, including primed connects and driver tails from failed or
cancelled opens. Pool close cancels local waiters without closing the shared
semaphore. Factory open admission:

- serializes per account and reserves the replacement's primed-session permit
  before retiring anything; a spare permit is taken directly
- at the cap, checks every live pool sharing the budget in registration
  order, claims one parked or returned member, retires it under bounded
  LOGOUT and hands its capacity to the queued open; it never retires a
  checked-out or push session, and retires only one member per open
- returns an `Unsent` transport timeout without closing any pool if no
  capacity comes within one `command_timeout`

An enterprise user expects reconnect to respect the provider limit while
ongoing work and push stay available. Pools stay open so they can redial if
replacement fails.

Coordination lives beside the session semaphore in Net's registry. An
admission mutex serializes open capacity and permit handoff decisions; after
claiming a member, admission keeps its queued semaphore acquisition and
releases coordination before the LOGOUT. No network I/O runs under it:
connect, ID, IMAP discovery and DAV discovery all run unlocked, so slow
discovery does not time out another open. A separate short pool-list mutex
protects ordered weak references to every pool, overlapping incarnations
included; registration takes only that mutex and wakes pending admission.
Rebuilding candidates keeps registration order and returns losing handoffs
through the normal return path. Dead registrations are pruned on the next
open. Reclaim waiters keep pool
internals, not the registered owner, so dropping a pool cannot keep its
registration alive. Waiting for the lock and for capacity each has a
command-timeout bound, and driver tails keep their permits until exit.

Ordinary checkout prefers a local return or an available permit; once queued
on the shared semaphore it can also claim a parked member of another pool on
that budget, retire it with bounded LOGOUT, and dial under its own
credentials, settings and QRESYNC policy. Registration and parking wake
waiting checkouts. A return in the other pool still goes to that pool's own
best-ranked waiter first. Fresh reservations for push and
selected-member replacement use the same sibling reclamation after checking
for a permit and local capacity. This lets work and push continue on an older
account instance while a newer one holds the idle sessions, without
interrupting a checked-out, push or retained session or carrying another
instance's negotiated state across.

### Work-class priority

`set_priority` is forwarded to composed DAV accounts, whose net admission
ranks by work class and account priority. IMAP mail ranks by work class only,
since one account's pool has nothing else to rank against:

- A returned session goes to the best-ranked queued checkout by
  `bifrost-net-core`'s precedence: Interactive first, FIFO within itself, then
  Live ahead of Backfill with bounded overtaking. An enterprise user who
  clicks a message during initial sync expects it to open now. Fresh capacity
  is ranked by the same queue: a permit granted to an acquisition of this pool
  goes to the front waiter when that is not the acquisition itself
  (`offer_permit`); the passed-over caller keeps its place. A reservation that
  retired a member to make room keeps the next permit. Across pools the
  semaphore stays FIFO and sibling reclamation is class-blind; a permit handed
  to a waiter busy retiring a sibling's member waits for that retirement. Push
  reservations and overlapping-open reclamation rank `Live`.
- Provider workers (inventory, hydration, raw open, changes, containers,
  mutations, scope lifecycle) spawn through `spawn_classed`, which carries the
  class and current tracing span into the task; an unscoped worker would read
  as Interactive. Capturing the span attributes producer work to its issuing
  call; W3C `TraceContext` propagation stays explicit. Drivers and long-lived
  workers keep independent lifetimes.
- Walks give their session up while their consumer stalls; see
  [sync.md "Walks yield their session"](sync.md#walks-yield-their-session).

`mutation_batch_size`, clamped to at least one, sets the bulk mutation window
and the advertised batching maximum; hydration keeps its 256-item window. The
published `flag_sync_interval` and `deletion_check_interval` are reserved
hints: the account has no background poller, explicit changes requests always
check current state, and cadence belongs to the engine.

## Bandwidth

Every leg of an account (bootstrap and pool sessions, ManageSieve, SMTP
submission, composed DAV) admits against one `BandwidthBudget` from one
`BandwidthRegistry`, resolved before bootstrap:

| Factory inputs | Registry |
|---|---|
| `with_bandwidth_registry(r)` only | `r`; DAV, if configured, uses a default transport built once on `r` and reused across opens |
| `with_net(net)` only (`dav` feature) | that Net's registry, for every leg |
| both | must be the same `Arc` when DAV is configured, else the open fails as an internal invariant before any session; a mail-only open uses the registry |
| neither | `BandwidthRegistry::shared()`, the one `Net::shared_default()` uses |

Splitting one account's budget between IMAP and DAV would be the worse
outcome, hence the refusal. The engine and the account's other factories must
be given the same registry; the factory can only enforce agreement between
its own inputs. `Account::set_bandwidth_cap` retunes the budget directly:
`None` is unlimited, finite caps are positive `BandwidthCap` values. How the
wire admits against it is on
[connection.md "Bandwidth admission"](connection.md#bandwidth-admission).

`ImapAccountConfig` takes an optional process `BandwidthMeter` or generic
`MeterSink`. The factory creates the account-tagged `MeterSinkHandle` for the
initial connection, pool dials, submission and ManageSieve. IMAP records
successful admitted plaintext reads and writes. ManageSieve wraps each
operation in `MeteredStream`, charging above TLS including its plaintext
greeting and STARTTLS, and places a cumulative peer-read allowance below it
covering one line or literal, excluding admission waits.

Account stream batches report inbound protocol octets measured after TLS and
COMPRESS decoding. Each operation snapshots the connection counter after
checkout and advances it per emitted batch, so bytes read since the previous
batch are reported once; inventory, changes, hydration, mutations and raw
chunks use this delta, and local failures with no read carry zero. The delta
relies on exclusive checkouts and on abandoned connections not being reused.
It is a batch observation, not a per-command or TCP total: read-ahead can put
several responses into one batch, and reads after the last batch have no
field.

Composition is the default `dav` feature, which alone brings `bifrost-net`,
`bifrost-caldav` and `bifrost-carddav` (and so reqwest, hyper and h2) into the
graph. Without it the config has no `carddav` or `caldav` fields, the factory
has no `with_net`, and the crate compiles no HTTP stack;
`scripts/check_http_free.py` enforces that and the `no-default` sweep builds
it. Credentials, token sources, budgets, meters and `MeteredStream` come from
`bifrost-net-core` in both builds. Composed DAV opens clone the factory's
selected Net, never building a transport per open, so the HTTP pool, host
governor and budget registry stay shared across accounts and incarnations.

## Close

Account close uses the shutdown token as its single admission state (the
shared contract is in [imap.md](../imap.md#closing-an-account)). The first
polled close starts one owned teardown task; concurrent and later callers
await its shared result, including composed-account errors, and dropping a
caller cannot cancel it. An unpolled close future starts no work. The three
send entry points hold a shared gate and refuse a closed account before
rendering, fetching a draft or submitting. Teardown:

1. takes the exclusive send gate, letting admitted sends finish
2. shuts down the owned SMTP submission pool
3. closes IMAP, then the composed accounts

Each stage catches provider panics, including synchronous construction of a
composed close future, reports an `Internal` error tagged `Close`, and
continues; the task join also returns a classified error. An enterprise user
expects one failed shutdown to leave the other protocols reclaimed. Process
aborts and runtime destruction cannot offer that guarantee.

Explicit account-shutdown guards in send, draft send, raw blob fetch and
polling EXAMINE use `AccountClosed` with terminal `Cancelled`. Ordinary
connection closure keeps its transport classification and evidence. The
pool's `TransportFailure::Closed` stays a transport failure for work admitted
before close and for calls that bypass the account wrapper; a gated method first polled after close refuses with
`AccountClosed` before reaching checkout.

### Pool close

`Pool::close` sets the closed flag, cancels local capacity waiters, clears
member waiters, drains the parked list and registry, requests LOGOUT on every
live connection concurrently under one `command_timeout`, then joins each
driver. Drivers whose handles are gone are already running their bounded
LOGOUT; close waits up to `LOGOUT_DRAIN_TIMEOUT`, then aborts and joins.
Direct `Pool::close` also shares one owned teardown task.

Every connection the pool mints is registered with a weak handle and a shared
driver-task owner, parked, checked-out and push sessions alike. Each dial runs
in an owned task holding read admission through connect, authentication and
QRESYNC initialization; close shuts admission, cancels in-flight dials, waits
for their cleanup through exclusive admission, then drains. Dials observe
receiver abandonment and terminate any unclaimed driver before releasing
admission. Before spawn, a handoff clone keeps leases alive until the
connector future and transport are destroyed; at spawn they move into the
driver exit slot, so every path keeps capacity until transport destruction.
Push slots follow the same exit lifetime. Connect and authentication keep
their timeouts; OAuth token lookup is bounded by the authentication command
timeout.

The `registry` mutex is the linearization point against a completed close:
`close` stores the flag before draining, and registration re-reads it under
the same lock, so a dial is either seen by the drain or refused and tears
itself down. Both acquisition paths re-check the flag after receiving
capacity; blocked acquisitions get `TransportFailure::Closed`. Close cancels
local capacity waits and clears the member waiter queue under the idle lock,
and registering a waiter checks the same flag under that lock. The return
side linearizes there too: a reusable member's return checks `closed` before
handing off or parking. Cancellation removes a waiter synchronously and
returns an already handed member through the normal return path, which hands
it to the best-ranked waiter.
Registration prunes completed driver tasks; a missing handle alone does not
make a registration stale, since its LOGOUT may still be running.

## Folder registry

`folder_registry.rs` holds the mailbox map and, per folder, the cursor and
MODSEQ caches (`record_modseq`, `modseq`, `clear_modseqs`,
`clear_modseq_ranges`, keyed by `(folder, uidvalidity, uid)`), the LIST
delimiter and attributes, the `shared_owner`, the MYRIGHTS set, the SELECT
observation (UID stickiness and partition ceiling) and last-seen instant. It
clears on UIDVALIDITY change, delete or rename, and resolves account roles.

One `Arc<FolderEntry>` is one folder incarnation: its per-concern locks stay
in one entry, so a delete or recreate drops every piece of state together.
Folder operations resolve a `FolderWalk` once before checkout (changes,
inventory, hydration, mutation, raw reads, polling, search, thread
resolution, draft reads, container commands), and the entry it holds
classifies every later failure and receives every effect: SELECT
observations, MODSEQ records and clears (including patch and destroy partial
effects). An entry absent at admission is never looked up again, and
`select_walk` marks the retained entry seen, never a fresh name lookup. COPY
and MOVE retain both endpoints before checkout. A write onto an orphaned old
entry is invisible to the recreated folder, even when the server reuses
UIDVALIDITY. Push snapshots entries before reserving its session, so a target
reassigned during a pending dial uses that snapshot, and a target absent from
it stays absent for that session. A decision over several listing facts reads
one `listing()` snapshot.

An operation whose folder is deleted mid-command keeps the server's outcome
and evidence; local removal does not prove an acknowledged write failed or an
in-flight one committed. An enterprise user expects the actual outcome,
without the recreated folder inheriting its predecessor's guards or cache
invalidations. Reused UIDVALIDITY stays indistinguishable on the wire; this
is local incarnation isolation.

### Folder lifecycle

`FolderRegistry::apply_mailbox_event` handles delete, rename and
delete-then-recreate: delete and rename drop the entry; a recreate (fresh
UIDVALIDITY at the same name) installs a fresh `FolderEntry` with an empty
cache and cursor.

A same-name LIST or IDLE re-announcement is the same epoch, but its
attributes are live state: the registry refreshes `\Noselect`,
`\NonExistent` and SPECIAL-USE so a folder whose access or role changed stops
syncing under a stale projection. The refresh happens in place: attributes,
delimiter and the derived `selectable` live behind `FolderEntry::listing` (a
`RwLock<FolderListing>`), and the map keeps the same `Arc`. Swapping in a
replacement entry would drop every write a task made through an `Arc` cloned
before the swap: a sync run holds its entry across awaits and commits a cursor
and MODSEQs at the end.

Mailbox management on a mailbox this account has selected goes through
`PooledConn::deselect_target`, because an affinity-free `checkout_any` can
hand back a connection still selected on the RENAME or DELETE target, and RFC
3501 lets a server reject either for the selected mailbox (RFC 2683 section
2.2.2 asks the client to close first). It trusts the member's cached selected
mailbox, which the account refreshes from the driver snapshot after every
completed `select_for_sync`: tagged NO deselects, BAD preserves, tagged OK
selects the new mailbox even when validation then fails. UNSELECT is
preferred. A pre-UNSELECT server falls back to replacing the member, and the
old connection is logged out before the replacement dials, since dialing
first would briefly add a connection a per-user limit rejects, precisely on
the old servers that need the fallback.

`deselect_target` also handles every parked member recorded as selected on
the target: it is returned unselected (a session no longer `Selected` only
has its record cleared; one still `Selected` gets UNSELECT), or retired when
UNSELECT fails, since retirement is the only proof a session has left.
Members checked out by other callers are not touched.

Hierarchy writes and the stale-registry refresh are on
[mail.md "Hierarchy writes"](mail.md#hierarchy-writes).

## Shared folders

`factory::open` issues NAMESPACE after the personal LIST and enumerates each
non-personal `other` and `shared` prefix with `LIST "" "<prefix>*"`
(`discover_shared_folders`). The prefix goes in the pattern because RFC 3501
section 6.3.8 leaves reference and pattern concatenation
implementation-defined, and a server that ignores the reference answers with
the personal namespace.

### Ownership classification

Ownership is one rule, `NamespaceKnowledge::classify`, over the NAMESPACE
answer the registry keeps for its whole life
(`FolderRegistry::from_discovery`):

- exact INBOX is personal
- otherwise the most specific advertised root the path lies under by textual
  prefix decides, across personal and foreign roots (a foreign root wins a
  tie)
- a path under no root, or any path when NAMESPACE failed or is unsupported,
  is `Unknown`, never proof of a personal folder, since RFC 2342 lets a server
  advertise a subset

Membership is textual because an RFC 2342 prefix need not end on a hierarchy
boundary (example 5.4: `~` with delimiter `/`, so `~alice/INBOX` is
`alice`'s). An other-user root has one descriptor for all users, so the
principal is read per folder (`mailbox_owner_from_other_user_path`:
`#user/alice/INBOX` is `alice`); a shared root collapses to itself. Empty
foreign prefixes (example 5.2) are excluded from ownership and kept in
topology as incomplete. Discovery classifies every listed result globally, so
with overlapping roots (`Shared/` and `Shared/users/`) the most specific owns
a mailbox both list; a result no foreign root claims is dropped, a mailbox
listed twice registers once, and an unreported MYRIGHTS never hides a
reported one. The same classifier gives a personal-LIST entry under a foreign
root its owner at open, and gives new names their owner on
`replace_personal` and `apply_mailbox_event`.

A LIST or IDLE `MailboxInfo` has neither owner nor rights, so
`apply_mailbox_event` takes the owner from the retained NAMESPACE roots and
inherits the superseded entry's owner only when the roots say nothing, which
keeps a shared folder deleted and recreated shared. Rights carry only from a
rename source; a create, or a rename of unknown source, starts unreported,
since MYRIGHTS was observed for a different mailbox.

### Rights

Under ACL, a prefix's selectable candidates are probed with one pipelined
MYRIGHTS batch (`my_rights_batch`). A per-folder failure (tagged NO, an
uncorrelated answer) leaves that folder's rights unknown; a batch failure
leaves the prefix's unknown. Every folder is still registered and SELECT stays
authoritative: an enterprise user expects the share listed rather than missing
because an advisory probe timed out.

An unreadable candidate is not dropped, because the personal `LIST "" "*"`
may echo the same path, and dropping it would leave a bare personal entry
presenting a read-only share as writable. `shared_folder_is_selectable`
clears `FolderEntry::selectable()` for `\Noselect`, `\NonExistent` or a
reported set without `l` and `r`; that is the flag `discover_cursor_scopes`
filters on, so an unreadable share keeps its owner, namespace and rights in
`containers_list`, records a classified skip in the open result and retained
container and search snapshots, and never becomes a cursor scope. Discovery
issues no SELECT itself.

`types/acl.rs::MailboxRights::container_rights` owns the MYRIGHTS projection
(RFC 4314 section 4):

| Rights | Container right |
|---|---|
| `l` and `r` | read |
| `i` | add |
| `t` and `e` | remove (mark and expunge, matching the account's operation) |
| `s` | seen |
| `w` | keywords |
| `k` | create child |
| `x` | rename and delete |
| `p` | submit |
| `a` | `may_share` |

Virtual `c` and `d` stay as wire observations but grant nothing: RFC 4314
section 2.1.1 requires clients to ignore them, and servers set a virtual
letter when any member is present. Wire strings are kept, since SETACL
prefixes, LISTRIGHTS groups and `RIGHTS=` alphabets are not granted sets.
Rights are kept on `FolderEntry`, so a read-only share is distinguishable
downstream; `None` means unreported, distinct from an empty set. ACL rights
gate discovery only; `NO [ACL]` stays authoritative per mutation.

### Projection and registry rules

`container_from_folder_entry` gives a folder with a `shared_owner`
`namespace = Shared`, `owner = PrincipalId(owner)`, and `owner_local_id` = the
full path: IMAP has no per-owner id space, so `native_id` stays identical to
the `CursorScope::Folder` string. Shared folders are ordinary
`CursorScope::Folder` scopes; discovery and inventory also emit
`MembershipScope::Owner(owner)` per shared entry, because
`CursorScope::covers` never equates an owner with a folder.

- **Overlap precedence** (`shared_overrides_personal`): `LIST "" "*"` may
  include non-personal namespaces, so a path can arrive from both LISTs.
  `ingest_shared` lets the namespace candidate win when its path lies under
  its non-empty prefix, the server's own declaration that it is not personal;
  otherwise the folder would register with no owner and discarded rights. A
  candidate not under its prefix is skipped, which stops a
  reference-ignoring server from demoting a real personal INBOX.
- **Hierarchy refresh**: the personal re-LIST refreshes surviving personal
  entries in place, keeping cursor and MODSEQ state. Exact-name LIST probes
  refresh shared names an edit affected; a shared rename or move with a known
  delimiter also probes descendants of the old and new paths, matching the
  typed hierarchy even when a name has LIST wildcards. An absent name or
  descendant is removed, a returned placeholder keeps its row, pending probes
  survive a failed refresh, and unrelated shares keep their entries and
  MYRIGHTS. An enterprise user expects a renamed or deleted share to
  disappear under its old name once the server confirms its absence.

### Discovery gaps

A failed NAMESPACE contributes a `SkippedScope` under `ErrorScope::Account`
and keeps the rediscovery flag true: a failed probe is not evidence of a
personal-only server. A failed per-prefix LIST uses
`ErrorScope::Namespace { prefix }` on both the skip and its error. The
personal namespace and other prefixes keep syncing. The account keeps
open-time skips on every `containers_list` snapshot and on search pages:
an enterprise user must see incomplete enumeration rather than infer that
missing shares were deleted.

### Topology

`discover_topology` binds each selectable folder to its open-time namespace.
Families are `imap-personal`, `imap-other` and `imap-shared`, with stable
keys of the decimal delimiter code point plus one (zero for NIL), a colon and
the decoded prefix; `imap-list` has the default and unresolved LIST bindings.
Discovery uses the registry's longest-prefix rule and places exact INBOX in
its personal namespace.

A successful enumeration certifies its namespace, an empty LIST included.
Failed prefix LISTs, responses outside the prefix, failed MYRIGHTS probes and
explicit read denials leave the namespace incomplete with their skips. A
server without NAMESPACE uses an account-local binding for the default LIST.
A mailbox can bind to an unambiguous empty foreign prefix with the same
delimiter, which stays incomplete since it cannot be enumerated separately. A
failed NAMESPACE, or a mailbox outside the roots, yields an incomplete
fallback binding. RFC 2342 permits a subset, so a previously recorded
namespace that is omitted leaves its scopes unresolved. The consumer uses the
namespace it recorded at discovery.

### Permission loss

Revocation quarantines, not escalates. Mailbox command failures in every lane
(inventory, changes, hydration, raw reads, polling, PIM primitives, search,
container edits, bulk mutations, push) use the registry's ownership when
classifying a permission denial, after SELECT too, since access can be
withdrawn before FETCH, SEARCH, STORE, COPY or EXPUNGE. The error mapping is
on [errors.md "Shared-folder revocation"](errors.md#shared-folder-revocation).
COPY and MOVE denials prefer a known shared source, else a known shared
destination, because IMAP does not name the denied endpoint; after a fallback
COPY committed, a later STORE or EXPUNGE failure belongs to the source.
Personal-only permission loss stays account-level `NoPermission`. Connection
establishment and connection-level BYE stay account failures.

## Account roles

The registry owns role resolution. `types/mailbox.rs::SpecialUse` owns
SPECIAL-USE classification and one name fallback table; the registry alone
maps categories to `FolderRole` and picks targets. Rules:

- Only selectable personal entries are eligible: shared folders never receive
  the account's Sent copies, drafts or Trash moves, which an enterprise user
  expects in their own mailbox. Containers in shared namespaces have no role.
- SPECIAL-USE (`\Sent`, `\Drafts`, `\Archive`, `\Trash`, `\Junk`) beats name
  fallback (INBOX, Sent, Drafts, Archive, Trash, Spam, and the aliases Sent
  Items, Sent Mail, Deleted Items, Junk E-mail, Junk Mail); stable mailbox
  identity breaks ties. All, Flagged and Important have no role but still
  suppress name fallback.
- INBOX is exclusively the case-insensitive top-level name, even when another
  folder claims a custom `\Inbox` attribute.
- Name fallback reads the leaf split at the LIST delimiter
  (`folder_registry::leaf_name`, shared with the Drafts probe). A NIL
  delimiter is a flat namespace: `Projects/Sent` is a literal name and cannot
  capture Sent copies.

The capability accessor picks `draft_create` from the current registry with
the same Drafts resolver as APPEND, without I/O, so a refresh that adds or
removes the role updates the action on the open account. Draft creation
re-lists a stale registry first and reports `MissingMailboxRole` when no
Drafts folder resolves.

`delete_thread` deletes in place when the current folder's own role is Trash
(SPECIAL-USE or name), including a second Trash-like personal folder and a
shared mailbox's own Trash: a user emptying anything shown as Deleted Items
expects it gone, and a shared mailbox's Trash must never move into the
personal Trash. The resolver picks the target everywhere else.

The quota probe (`GETQUOTAROOT`, STORAGE units mapped to bytes, when QUOTA is
advertised) uses the personal INBOX, else the first selectable personal folder
in account order; with none it returns no observation. An enterprise user
expects their own usage, not a colleague's shared quota.

## DAV composition

With `with_carddav(CardDavConfig)` or `with_caldav(CalDavConfig)`, IMAP opens
a sibling `bifrost-carddav` or `bifrost-caldav` account at factory open and
delegates contact and calendar primitives to it, including autocomplete
overrides, directory-group list and expand, and `contact_create_preflight`
(`Unsupported(ContactCreate)` without CardDAV). Caller versions pass through
unchanged: `ContactPatch` and `EventPatch` with their `expected_version`,
`contact_delete_if_version`, `event_delete_if_version` and versioned RSVP
(CalDAV can still refuse it), and the delegates' `ExpectedVersion` update
and conditional delete capabilities are advertised when present.
Directory lookup and its capabilities forward from CardDAV, enabled only when
CardDAV admitted a directory gateway; CardDAV does not support empty-query
enumeration, and CalDAV contributes no directory capabilities. Without the
config the flags stay false and calls return `Unsupported`, absent
autocomplete naming `ContactAutocomplete` or `EventAutocomplete`.

Composition is first-class for sync. `build_capabilities` delegates
capability projection to `bifrost_types::account_compose::merge_capabilities`,
whose owner assigns every PIM field to mail, contacts or calendars, so a new
field needs an explicit lane. `route_scope` maps a `CursorScope` to
`ScopeHandler::{Folder, Delegate}`; the sync entry points, consumer
rebaseline and partition planning forward to the delegate. DAV type and
qualified collection scopes dispatch by object type (`FolderType` qualified by
Contact or CalendarEvent, so equal mailbox and collection strings stay
independent); legacy bare collection scopes dispatch through `DavScopeIndex`,
built at open from each DAV account's cursor scopes, where mailbox and
cross-dialect collisions are classified open-time skips and losing legacy
scopes are filtered from discovery. Push admission refuses an indexed DAV
scope per item, since the DAV accounts have no push lane.

`open_carddav` and `open_caldav` are fail-soft (`DavAttach::Degraded`): a DAV
open failure degrades to IMAP-only for the cycle and the next reopen retries,
so a DAV outage never takes mail offline. The two run joined, since each is an
independent multi-round-trip discovery; attach decisions apply in a fixed
order. A failed DAV open contributes one classified `SkippedScope`
(`ContactCollection` or `CalendarCollection`) to
`OpenedAccount::skipped_scopes`, not a prose warning; successful opens forward
their factory-reported skips. An ownership collision names the losing
sub-account's collection scope, never `Cursor(Folder(_))`, because that folder
scope is the mailbox's own and does sync; a href claimed by both reports once
per loser. The collection URL is support-only detail, and the gap classifies
as `Request(Malformed)`, a configuration conflict, not `Internal`. Composed
discovery keeps the CardDAV and CalDAV `configured` topology bindings; a
failed leg or collision reports incomplete evidence for its lane while mail
stays available, and a delegate's classified failure rides
`WarningKind::ScopeSkipped` with its scope.

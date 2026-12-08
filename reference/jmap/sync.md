# Cursors, inventory, changes and hydration

This page covers the engine-facing sync streams: the cursor envelope and its
decoding, scope classification and establishment, Email and Mailbox
inventory, change walks, consumer rebaseline, hydration, and the primary
mailbox lifecycle stream. Push is on [push.md](push.md); caller-owned page
cursors are on [paging.md](paging.md).

## Cursor envelope

A JMAP `OpaqueChangeState` is tagged `ProtocolKind::Jmap` with
`envelope_version = PAYLOAD_ENVELOPE_VERSION`. `OUTER_CURSOR_ENVELOPE_VERSION`
is the matching `ChangeCursor.envelope_version`; the two constants are on
different axes. Payload versions use `PayloadVersion`, and change and backfill
outer versions use `TraitEnvelopeVersion`, separate types with explicit
numeric access for storage.

The current payload binds the accountId its state was read from, and every id
it was used to mint is owner-qualified (see
[account.md](account.md#owner-qualified-ids)). Older envelopes are refused:
they minted some ids unqualified, which a bare id would read as the primary,
so no additive field could detect them. Decoding keeps an older envelope
(`RetiredVersion`) apart from a future one (`FutureVersion`), though both
reseed.

The payload is hand-rolled, length-prefixed bytes (little-endian `u32`
lengths, single-byte tags):

```text
state-tag:u8        // STATE_TAG_BOUND = 2
scope-tag:u8        // 1=Email 2=Mailbox 3=Thread 4=Query 5=Folder
[query-id:length-prefixed-utf8 when Query]
[account-id + mailbox-id:length-prefixed-utf8 (each) when Folder]
bound-account-id:length-prefixed-utf8
state-string:length-prefixed-utf8
```

`JmapCursorState::Bound { scope: JmapScopeRepr, account_id, state_string }` is
the only variant. Its scope decodes `Email`, `Mailbox`, legacy `Thread` and
`Query(String)`, and `Folder { account_id, mailbox_id }`. The seeded shared
shape is account-level, `encode_foreign_account(accountId)` with an empty
`mailbox_id`, one scope per share.

### Decoding and refusals

Header validation uses `OpaqueChangeState::open` in bifrost-types, and the
shared `CursorDecodeFault::builder` owns recovery classification:

| Fault | Recovery |
|---|---|
| Wrong protocol | `SchemaIncompatible` |
| Older payload envelope (`RetiredVersion`) | `SchemaIncompatible` |
| Newer payload envelope (`FutureVersion`) | `SchemaIncompatible` |
| Unknown tag, truncation, trailing bytes, non-UTF-8 | `SchemaIncompatible` |
| Readable payload under a different scope (`ScopeMismatch`) | `SyncState(CursorInvalid)`, `Engine(RestartScope(scope))`, that row only |
| Bound account is not the routed slot's | `SchemaIncompatible`: no retained scope can consume another account's token |

The changes-stream mapping matches cursor faults exhaustively: only a
readable scope disagreement restarts the scope, and every other fault rebuilds
durable state. An enterprise user expects that rebuild without blaming the
provider or silently missing mail.

The engine meets a payload refusal only at the `changes_stream` door, since
attach preflight reads the outer envelope alone; meeting it there costs one
refused poll and publishes nothing stale. `changes_stream` decodes the
envelope before checking reachability, so a retired share's old cursor still
reaches the schema refusal rather than `ScopeRevoked`. The engine's
schema-clear deletes every durable checkpoint row of the account (change
cursors and backfill checkpoints, completion markers included) and writes an
account rebaseline demand in the same store operation. The clearing session
re-establishes a `Ready` cursor from the open-time state, and the demand's
sweep re-enumerates every unchanged object under qualified ids before the
session ends. A scope with no change row establishes fresh, which records a
`MissingCheckpoint` scope demand whose sweep re-mints the scope's ids.

A `Type(_)` scope names no account and resolves to whichever account is
primary at this open. A cursor bound to another account (the primary changed
between opens, and two accounts can share a state string) is refused before
any request: resuming it would run the old primary's state against the new one
and skip every row the new one already held, and only the account-wide clear
also drops the completion markers that would suppress the new primary's
inventory. Attach and reattach catch this first through
`Account::cursor_selection_changed`, which restarts only the affected scope;
the changes-door refusal is the backstop. A `Folder` scope is self-bound and
routes through seeded shares only, so a share promoted to primary loses its
`Folder(accountId)` cursor (`ScopeRevoked`) and keeps one `Email/changes`
stream, its `Type(Email)` scope.

## Scope classification

`sync/state.rs::JmapScopeRepr` is the shared parser into the persisted scope
vocabulary, and its exhaustive `data_type` classification is shared by cursor
descriptions, establishment and push. Inventory and changes dispatch on the
same vocabulary.

| Scope | Discovered | Inventory | Changes |
|---|---|---|---|
| `Type(Email)` | Yes | Anchored `Email/query` + `Email/get` | `Email/changes` |
| `Type(Mailbox)` | Yes | Anchored `Mailbox/query` + `Mailbox/get` | `Mailbox/changes` |
| Account-level `Folder` (one per share) | Yes | Unfiltered `Email/query` on the share | The share's `Email/changes` |
| Per-mailbox `Folder` (legacy) | No | `inMailbox`-filtered walk | The share's `Email/changes` |
| `Type(Thread)`, `Query(_)` (legacy) | No | Ends `Unsupported` | Ends `Unsupported` |

Legacy per-mailbox Folder cursors still decode and drive correctly; dropping
the vocabulary to the discovered shapes would remove that capability. Thread
inventory derives from Email inventory, and the trait has no registered query
definition to supply an `Email/queryChanges` filter and sort.

`describe_cursor` reports `Cheap` / `ServerCursor` only for decodable cursors
on scopes the change stream drives; legacy Thread and Query cursors, like
undecodable ones, report `Expensive` / `None` rather than promising a
strategy that dies on its first poll.

## Establishment

`open()` probes and records which scopes the account can drive.
`establish_initial_cursor(scope)` gates on that seed membership. A scope's
first establishment within 60 seconds of the open's probes is answered with
the open-time seed itself, with no round trip (`OpenSeeds` in
`sync/account.rs`): attach and reattach establish right after the open they
stage, and reprobing would cost every reconnect one serial round trip per
scope under the reopen lock. Each seed is taken once, whatever the outcome,
and never touches the Email state cache.

Every later establishment, and a first one past the window, probes a fresh
state (`Email/get ids: []` for Email and Folder scopes, `Mailbox/get ids: []`
for Mailbox) immediately before returning `CursorEstablishment::Ready`. For
Email scopes the probe publishes compare-and-swap (see
[account.md](account.md#email-state-cache)). Reprobing matters after
`RestartScope`: an expired open-time state returned every time would restart
the scope indefinitely, and the one-shot seed bounds that to one extra
restart. A share revoked between open and establishment surfaces on its first
live drive, which disables that scope. Unseeded scopes return
`Error::Unsupported`, not a cursor over an empty state that would look like a
working cursor returning nothing.

## Email inventory

Email inventory walks `Email/query` sorted by `receivedAt` descending, then
`Email/get` with the fixed inventory property set. The first query starts at
position zero; every later page anchors on the previous page's last id with
`anchorOffset: 1`. The walk tolerates `queryState` changes: `receivedAt` is
immutable and RFC 8620 section 5.5 requires stable tie ordering, so surviving
messages stay on their side of the anchor, and new arrivals or membership
moves behind it are recovered through the change cursor established before
inventory. Pinning `queryState` would restart from zero on ordinary delivery
and could starve inventory indefinitely.

- Only an empty query completes the walk. A short page proves nothing, since
  RFC 8620 section 5.5 lets servers clamp the requested limit.
- `anchorNotFound` on a query that sent an anchor is
  `SyncState(CursorInvalid)`, restarting the scope without `Done`. Other
  errors also end without `Done`.
- `InventoryWalk` refuses a page that re-serves the prior anchor as
  `Protocol(ContractViolation)` without `Done`, rather than record unproved
  coverage.
- `inventory_partitioning` is `Full`: a positional `PageCount` plan would
  lose the anchor between engine partition calls. An explicit partition other
  than `Full` is refused `Unsupported(SyncInventory)` without a request.

Primary and shared inventory share one loop,
`inventory::email_inventory_loop`. The `owner` tag is the only parameter:
`Some(accountId)` for a shared scope qualifies the emitted ids and
memberships into that account's namespace and routes a permission denial into
a per-scope quarantine; `None` reduces to the plain error mapping. A shared
item's native mailbox memberships are re-encoded as
`Folder(encode_foreign(accountId, mailboxId))` with the `Owner(accountId)`
tag, so a share's mailbox ids cannot be conflated with the primary's.

Mailbox inventory pages `Mailbox/query` (sortOrder, then name) by anchor and
fetches each page with `Mailbox/get` at `maxObjectsInGet` (id, name, parent,
role, sort order, totals, unread counts, subscription). It never sends an
unbounded `ids: null`, and it completes only on an empty query.

## Change walks

The Email, Mailbox and Folder scopes run one paginated walk,
`changes::changes_walk`, generic over the `*/changes` method
(`core::changes::ChangesMethod`, implemented by `define_changes_method!`). The
parameters are the method, whose `NAME` is the guard's diagnostic, the
`owner` tag as for inventory, and the selected slot's state cell.

Every batch has a `Checkpoint::Change(ChangeCursor)` whose state is the
post-call `newState`. The loop continues until a response reports
`hasMoreChanges: false`, then emits `SyncEvent::CaughtUp` with its
checkpoint, a quiet poll included. The frontier is the monotonic instant
before the final request. A response must echo the requested `oldState` and
supply a nonempty `newState` before its page can advance.

`ChangesWalk` (in `sync/state_walk.rs`) guards progress. A response with
`hasMoreChanges: true` and `newState == sinceState` (RFC 8620 section 5.2
requires `newState` to reflect the served changes), or one returning a state
the walk already served (a server alternating between two states would
otherwise paginate forever), ends the walk as `Protocol(ContractViolation)`
before that page's batch, so nothing is lost. `ChangesWalk` and
`InventoryWalk` are separate types so a mode-specific guard cannot be called
on the wrong walk.

| Walk | On state expiry | Context |
|---|---|---|
| Durable change walk | `cannotCalculateChanges` / `tooManyChanges` restart the scope through the engine | State-read |
| Mailbox lifecycle | Reconciles a fresh name snapshot locally | State-read |
| Inventory | `cannotCalculateChanges` / `tooManyChanges` are a contract violation; a lost anchor restarts the scope | Anchored query, or plain for get |

## Consumer rebaseline

Topology discovery uses the session snapshot that supplied the open-time
probes, with one namespace family keyed by native account id. A successful
primary or shared seed supplies that namespace's cursor scopes; session
accounts without an applicable changes scope have an empty namespace, and a
failed share probe has its open-time skip as Incomplete. An Outlook user can
reconcile a healthy account's missing scopes while keeping data from a share
that could not be checked.

Repair (`rebaseline.rs`) covers primary Email, primary Mailbox and
account-level shared Email, and its domain covers all edges held under the
scope key. The primary Type key survives a native account change, so its next
complete sweep removes edges from the former primary even if the session
still serves it as a share, whose shared scope establishes independently. The
replacement checks the native account in the installed primary cursor at
cutover.

Each repair page batches the anchored query and get with a result reference.
Email ordering uses immutable received time; Mailbox ordering uses mutable
properties, so its query state must stay constant through exhaustion. The
repair reads an initial get state R0 and records every sighting's get state
Sk, drains changes from R0 and each distinct Sk to a common target R, retracts
destroyed sightings, and re-gets surviving changed ids at R before offering a
complete `Done` with cursor R. The get results must account for every
requested id. The per-page drains cover transient objects RFC 8620 section 5.2
lets the R0 drain omit. State drift during closure retries within a bounded
budget; an expired delta, a changed mailbox query state or failure to converge
gives the consumer no complete sweep.

## Hydration

`get_stream` supports `Projection::FlagsOnly` and `Metadata` for Email;
raw-MIME projections fail `Unsupported` (whole-message raw is
`open_raw_rfc822`). Batches size at `maxObjectsInGet`, buckets by registry
route so one `Email/get` never mixes accounts, and flush partial route buffers
after the batching wait (see [account.md](account.md#registry-and-slots)) even
while the input stays open.

Each `Email/get` answer is reconciled against the ids the batch submitted
(`hydrate::reconcile_hydration`), so every submitted id leaves on exactly one
lane and repeated submissions each get the one correlated observation:

| Answer | Outcome |
|---|---|
| Correlated row | `Succeeded` |
| Named in `notFound` | `Failed` with `NotFound(Message)` |
| In neither lane | `Failed` with `Protocol(PartialResponse)` and `Attempt(Acknowledged)`, which retries |
| Carried by two rows, or by a row and `notFound` | `Failed`, `Contradicted`, retryable |
| No usable route | One local `NotFound` per occurrence, no request |
| Row for an id not requested | Discarded |

These per-id lanes apply to an answered batch. A batch request that fails as a
whole ends the stream with `SyncEvent::Terminated`. A terminal contract
violation for the unanswered case would lose the id for a
condition the next `Email/get` usually clears. FlagsOnly requires an explicit
keywords property, and its absence is a per-item `Protocol(MissingField)`. A
FlagsOnly success has the same `Email/get` `StateAt` the Metadata arm stamps,
so a flag refresh yields the `ifInState` for a versioned flag write. Email
hydration metadata and shared inventory carry the selected native account in
their versions.

A shared id's Metadata is qualified exactly as shared inventory mints it.
This is the attribution channel for shared changes: the account-level change
stream emits only qualified ids, and hydration is where the consumer learns
which shared folder a message is in. Typed message and thread hydration use
the same vocabulary (`inventory::qualify_memberships`): the primary's
mailboxes stay `MembershipScope::Mailbox`, a non-primary account's become
`Folder` memberships plus `Owner(accountId)`.

## Mailbox lifecycle stream

`scope_lifecycle_stream` polls `Mailbox/changes` against the primary mailbox
state, hydrates changed names, and emits `ScopeLifecycle::Created`, `Renamed`
or `Deleted`. Only the primary is polled; the primary lifecycle walk keeps its
single Mailbox position and announced names in one `LifecycleTopology` behind
one lock, with no account-keyed map. Names and position commit together only
after the page's events have been yielded, for ordinary pages and reseeds
alike, so a dropped partial page leaves both unchanged and a replacement
stream replays it: duplicate events are preferable to missing sidebar changes
for an enterprise user. The open-time names snapshot is the baseline for
rename detection.

- Renames emit only when stored and hydrated names differ, with both names.
- A transient name-hydration failure leaves the state unchanged for replay;
  terminal and engine classes emit `Terminated`.
- The follow-up `Mailbox/get` batches at `maxObjectsInGet` on its own, and
  reconciles from the submitted ids, so `notFound` and silent omission are
  one case: the mailbox is gone.
- `Polled` is yielded only after a complete pagination burst and its state
  commit, or after a reseed commit. The engine owns failure pacing.
- The 300s poll pauses select on the shutdown token and on the session
  divergence watch.

Each pagination burst runs `ChangesWalk`'s guard, reset at each poll pause
because a state may legitimately recur across polls; the engine drives this
stream for the account's lifetime, so an unguarded spin would be a permanent
hot loop. A guard fault yields
`ScopeLifecycleEvent::Terminated(Protocol(ContractViolation))` before emitting
the page or committing its state.

Which event a change becomes depends on what the consumer has been told:

| Id | Get answers | Event |
|---|---|---|
| In `created` | Yes | `Created` |
| In `updated`, name not held | Yes | `Created` (the window opens at the open-time state, so this is a discovery) |
| In `updated`, name held and changed | Yes | `Renamed` |
| In `created` or unknown `updated` | No | `Created` then `Deleted` |
| Already announced | No | `Deleted` |
| In `destroyed` | | Left to the destroyed loop |

A create that vanished before it could be read must be surfaced here or be
lost: the state commit cannot wait for it, because no later poll will mention
the id again. The pair keeps the engine's per-folder cursor model sound and
removes any scope the consumer acquired by another route.

On `cannotCalculateChanges` or `tooManyChanges`, lifecycle fetches a full
`Mailbox/get` name snapshot, diffs it against its known names, emits net
`Created`, `Deleted` and `Renamed` events, installs the snapshot state and
resumes. Unchanged names emit nothing. A transient snapshot failure keeps the
old names and state, and a permanent one terminates visibly. The poll pause
bounds reseed attempts, and each reseed resets the burst guard. History
expiry is conforming and does not trip the guard. Changes entirely inside the
expired interval with no surviving scope cannot be reconstructed.

Membership discovery does a fresh primary `Mailbox/get`, since it may run
after open, and emits primary memberships (owner-qualified) and shared owner
tags; shared per-mailbox Folder memberships enter the index through
inventory and hydration.

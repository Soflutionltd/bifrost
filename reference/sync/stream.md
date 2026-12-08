# What a consumer receives and acknowledges

The change stream contract, acknowledgement outcomes, receiver membership,
delivery close, the multiplexer, and hydration passthrough. Receipt token
versions are in [formats.md](formats.md).

## Stream contract: broadcast + consumer ack

### Object changes and inventory removals

`ObjectChangeKind::Updated` is an upsert. An unknown id is a create;
`Created` is an optional precision hint, and consumers must tolerate either
kind for an existing or unknown id. The engine forwards live object kinds
unchanged and keeps no object-existence index. Consumers hydrate and insert
or refresh the object before acknowledging the batch.

`InventoryBatch::removed` carries removals observed while walking inventory.
Both `InventoryFusion` and `BackfillRunner` put them in the SAME synthetic
change batch as the page entries (`Change::Inventory`, see "Inventory
entries") and accepted checkpoint. Folder and
folder-type scopes emit `ScopeChange::Removed` for that folder; query scopes
remove query membership; account and type scopes emit `ObjectChange::Destroyed`.
A scope removal does not assert global destruction. Consumers apply the whole
batch, including removals, and its checkpoint in one transaction before acking.
A barrier page still delivers removals, but carries no accepted checkpoint.
Graph fills this lane from delta tombstones; other providers leave it empty.
If a nonempty removal list arrives for a cursor scope without a defined
projection, the walk emits a scoped `Internal(AccountContract)` termination
before forwarding the batch or its checkpoint. Neither global destruction nor
dropping the removal is a safe guess.

### Identity generations

A membership whose server renumbers it (an IMAP folder whose UIDVALIDITY
changes) gives every message a new id. Inventory of the new generation emits no
removal for ids it never enumerates, and the engine keeps no object index, so
retiring the old ids is a consumer-applied predicate rather than a list of
removals.

- `Account::identity_generation(id)` classifies an id into the membership and
  `IdentityGeneration` it was minted under; `SyncEngine::identity_generation`
  forwards it. `Account::cursor_identity(cursor)` does the same for a change
  cursor. Both are pure, stay answerable after close, and accept every
  spelling the provider ever minted, so stored rows classify without
  migration. They say what an id or cursor belongs to, never what a membership
  uses now. Providers without generations answer `None`; IMAP answers the
  folder and its UIDVALIDITY, or, for a folder whose UIDs are not sticky, the
  client-minted generation of the retained selection that served it, stable
  across polls while that selection lives (`reference/imap.md` "Retained
  selections").
- `InventoryBatch::identity` and `InventoryCompletion::identity` name the
  selection a page or an empty walk came from. They are evidence, not
  authority: they never retire anything on their own.
- `Change::MembershipGeneration { membership, generation }` is the
  authoritative retirement. Applying it, in the transaction of the batch that
  carries it and in commit order, deletes every edge of `membership` whose id
  classifies to a different generation (an object left with no edge is gone,
  sibling memberships stay) and stores `generation` as the membership's
  predicate. Every later write of an edge of that membership, from a stream
  batch or a hydration result, is refused at commit when the id classifies to
  another generation: that is what stops a hydration result for an old id,
  already outside the engine, from reinserting a retired message. Edges are
  admitted while no predicate is stored. In a participating membership an id
  that does not classify is refused. A refused hydration result is the
  "no longer available while the folder refreshes" outcome, never a different
  message.

**What the engine announces.** Only a `CursorScope::Folder` names one
membership, so only folder scopes announce (`cursor::lineage`); a stamp on a
wider scope is evidence and nothing more. For a folder scope:

- Every batch an establishment walk publishes, and the announcement-only lead
  of its terminal checkpoint's send (or, for a walk with no checkpoint to
  publish, a checkpoint-free page of its own; so an empty folder announces
  too), carries `Change::MembershipGeneration` at its head. Every live batch
  repeats the INPUT cursor's generation, and a checkpoint-bearing live `Done`
  is led by an announcement-only page in the same send, so a consumer that missed the
  establishment's announcement (for example, after a restart) learns it from the next live
  publication. Backfill pages announce their stamp's generation.
- Announcing is destructive, so its authority is durable: a **scope lineage**
  (`ScopeLineage { id, generation }`, `CheckpointStore::begin_scope_lineage`).
  An establishment walk's first identity stamp decides. The lineage's own
  generation is a same-identity repair: nothing begins and every row stays. Any
  other generation, or no lineage, begins a new one BEFORE the walk's first
  publication: a fresh random id, written atomically with the deletion of the
  scope's change cursor and backfill rows. Every row the store keeps for a
  scope therefore belongs to its current lineage, so a backfill completion is
  never adopted across a renumbering.
- The single writer owns the lineage and mirrors it into the coverage ledger,
  where every registration and every fenced send is admitted only if it
  announces exactly the mirrored generation (a scope without a lineage admits
  only publications that announce nothing). A begin checks the owner's fence,
  marks the lineage unknown (nothing announcing publishes), retires the scope's
  publications and raises its fence in one critical section; the walk continues
  under the fence the begin minted. That fence is handed back to the
  establishment even when the walk then fails, or the begin's store write
  failed after it moved the fence, so a retry continues under it instead of
  reading its own begin as a superseding reset (`run_establish` writes it back
  into its caller's walk fence; the deferred worker carries it on the queued
  item). A failed begin leaves the lineage unknown until it is read again. An
  account clear drops every mirrored lineage, so a scope whose provider has no
  generations keeps publishing and an announcing walk re-reads its lineage.
- A stored Ready cursor bootstraps its lineage using the snapshot the engine
  classified. `read_change_lane` returns the cursor and its row tag together
  with both lane generations. The backfill generation requires no backfill
  payload decode, so a bootstrap can discard obsolete backfill data even if
  that data is unreadable. The store compares both generations and the
  classified row identity before adopting the cursor, and the writer returns
  both new generations with the new fence. A same-generation write can
  replace a row with byte-identical cursor data, so a tagged row is compared
  by tag. This keeps a stale bootstrap from adopting the replacement or
  deleting backfill progress from a newer lane.
- Every acknowledgement receipt carries the lineage it was admitted under (ack
  token version 4), and the writer refuses one of another lineage before it
  reads a claim or the ledger, with `AckRejection::RetiredLineage`. A lineage
  id is never reused, so a G -> H -> G return does not revive a G receipt
  replayed from before the H announcement: generation equality is not
  continuity. A reattach's insert of a staged cursor carries the lineage too.
- Establishment is exclusive per scope (`PendingCoverage::establishment_owner`,
  taken before the stored-cursor read and any admission, held through the
  cursor install, released before any reopen-lock or supervisor wait), so two
  walks of one scope never interleave their announcements. The recovery paths
  (scoped restart, establish-if-absent, reattach), which wait for it under the
  reopen lock, take it preempting; the deferred-attach worker takes it
  preemptibly, so its walk stops at the next provider poll when a recovery
  path needs the scope and the worker queues the scope again. A preemptible
  acquirer that gets the owner while a preemptor waits starts preempted, the
  worker's admission wait races the preemption, and it releases the owner
  before sleeping out a throttle hold. A stream that never yields therefore
  cannot hold the reopen lock hostage. A deferred walk
  that fails with an engine error restarts the scope through scoped recovery
  (bounded by its retry budget) instead of leaving it without a cursor.
  `run_establish` answers the lineage its installed cursor belongs to, read
  while it still owns the scope, and a reattach carries that into its insert.
- A provider batch carrying its own `Change::MembershipGeneration` is an
  `AccountContract` violation: retirement is the engine's to announce.
- Only a folder scope can have a lineage, so the writer reads lineages for
  acknowledgements of folder scopes only; `PagePublisher::publish_page` stays a
  public door for pages that announce nothing, admitted on scopes without a
  lineage, and refuses a page whose batch carries a retirement of its own;
  `ChangeDelivery::publish_unacked`, `publish_acknowledgeable` and
  `publish_backfill` refuse one too. A reattach establishes
  each discovered scope once, however often discovery repeats it.
- A resumed inventory walk whose first stamp is not its input cursor's
  generation publishes nothing and restarts the scope, and so does one whose
  generation is not a present lineage's: a resumed position continues its
  lineage and never begins one over another (only a scope with no lineage at
  all, a pre-lineage position, may begin one from a resume). A condemned stored
  cursor's reset is the establishment's own fence move, carried into its retry. A walk whose later
  stamp, page checkpoint or terminal cursor names another generation is an
  `AccountContract` failure. A backfill partition whose completion is stamped
  with a generation other than the lineage's fails with no progress, so an
  partition cannot conclude the walk for the wrong generation, even when
  it emitted no data.
- A reattach whose own establishment of a scope was superseded stages the
  live cursor another establishment installed meanwhile. A reattach holds the
  establishment owner of every scope it established until the attempt ends,
  so no begin can retire a staged cursor's lineage before its cutover; should
  one be retired anyway, its first live publication is refused by the gate and
  restarts the scope, so nothing of it reaches the consumer.
- The terminal event and its announcement share one admission in both
  live and fusion sends. A numbered receiver receives the announcement first
  and retains the shared slot through dequeue of the terminal event. An
  observer can lose the announcement to ring overflow. Every later live
  publication of the scope repeats the announcement.
- Every live drive is engine-owned: `drive_changes_stream_admitted` takes a
  control and a registry drive generation, not optional ones. It announces
  only when its input is the registry's current cursor (checked, not inferred
  from the generation). A drive handed a cursor other than the registry's
  announces nothing and judges no output cursor's generation; on a scope with
  a lineage the gate refuses it, so it mints no receipt and asks for a restart.
  A retained cursor of a retired lineage cannot be re-minted that way. There
  is no public control-less `drive_changes_stream` and no public
  `InventoryFusion` run method: a control-less drive would send through no
  lineage gate and install its cursor unconditionally, a consumer's resume
  cursor kept across G -> H -> G would pass `decide_lineage` (which compares
  generations, not lineage ids), and a consumer's fusion would take no
  establishment owner, so two walks of one scope could overwrite each other's
  terminal cursor. A custom change producer reaches consumers by implementing
  `Account`.
- A resumed walk that asks for its scope's restart (a condemned resume
  position) has its stored row deleted by `run_establish` before it returns,
  under the owner, so the retry walks the scope fresh instead of failing on the
  same row; a reattach whose establishment was superseded by a deferred begin
  (the only fence move possible under its reopen lock) retries once under the
  moved fence before skipping the scope.
- A FRESH `Ready` cursor carrying an identity is an `AccountContract` failure:
  a head cursor reconstructs none of the baseline the consumer may lack, so a
  provider with identity generations establishes through inventory. A STORED
  `Ready` cursor is adopted when its generation is its lineage's. One with no
  lineage predates lineages (the engine that wrote it never announced): its
  lineage begins at its generation, keeping the cursor and purging the scope's
  backfill rows, so a folder upgraded from that engine walks its history once
  more. One of another generation is condemned and the scope restarts, and so
  is a folder cursor naming no generation under a present lineage.
- Accepted, because each heals without wrong data persisting: a reattach that
  aborts after its staged walk began a lineage leaves that retirement in force
  (it reflects the server's current generation, and the scope is left as it
  was before the reattach); a deferred-attach cursor installed over a staged
  one of a newer lineage cuts over, and its first publication is refused and
  restarts the scope; a pre-v4 receipt replayed after an account clear can
  recreate an older position with no lineage, which the provider's own
  generation check sends back through a restart and a fresh announcing walk.
- A live drive captures its fence with its input position; once a begin or
  reset moves the fence, it publishes and installs nothing and asks for a
  restart (a quiet stop when its drive generation is gone too).

The pins: `an_empty_renumbered_folder_announces_its_generation_and_retires_the_old_lineage`,
`a_same_generation_repair_keeps_the_lineage_and_its_rows`,
`a_return_to_an_earlier_generation_does_not_revive_its_writes`,
`a_resumed_walk_selecting_another_generation_publishes_nothing`,
`a_live_drive_announces_its_input_generation_and_stops_after_a_begin`,
`an_account_clear_does_not_stall_a_scope_without_generations`,
`a_provider_supplied_retirement_is_refused`,
`a_preempting_acquirer_cancels_the_preemptible_holder`,
`a_preemptible_acquirer_behind_a_waiting_preemptor_starts_preempted`,
`the_public_page_door_refuses_a_caller_built_retirement`,
`a_resume_never_begins_over_a_present_lineage`,
`a_drive_of_a_cursor_outside_the_registry_mints_nothing`,
`a_failed_walk_hands_back_the_fence_its_begin_minted`,
`an_empty_backfill_of_another_generation_concludes_nothing`,
`a_page_checkpoint_of_another_generation_is_refused_at_the_page`,
`an_establishment_waits_for_the_scope_owner_before_it_reads_or_walks`, the
`ready_lineage_tests` and `a_lineage_begin_purges_the_scope_rows_and_nothing_else`.
`an_identity_stamp_on_a_wide_scope_publishes_no_membership_generation` pins that
a wider scope's stamp forwards nothing more than its entries.

### Batch boundary validation

Before anything else, `drive_changes_stream` and `InventoryFusion::run_stream`
call `validate_boundary` on every batch the account yields. `Batch`'s fields
are public, so `PageBoundary::Partial` carrying a checkpoint is constructible
and no type can stop a protocol crate from emitting it.

A violation is NOT a bare `Error::Other`.
`recovery::batch_boundary_violation` classifies it as
`Internal(AccountContract)`, which derives to terminal `InternalFailure`. The
boundary is authored by the `Account` implementation, so the failure is
attributed to client code rather than the provider. The driver publishes
`SyncEvent::Terminated` to subscribers and returns `ChangesEvent::Terminated` /
`FusionOutcome::Terminated`, so `plan_recovery` stops the scope. An
implementation emitting a nonsense boundary does not heal by being asked
again.

More generally, `handle_drive_outcome` normalizes every `Error::Account` onto
the same `plan_recovery` path as `ChangesEvent::Terminated`; the generic
log-and-repoll arm is reserved for engine-internal errors with no account
recovery classification. Cursor-envelope rejection publishes `Terminated`
before returning its classified account error, so an engine directive is
dispatched and subscribers are not left with a silently stalled scope.

The protocol tag on that error follows the offending checkpoint's change cursor,
using the exhaustive types-owned `From<ProtocolKind> for Protocol` conversion.
`Account::protocol()` identifies the primary account protocol, which can differ
from a composed cursor's origin. These checkpoint-only constructors have no
failing-leg identity for an untagged checkpoint and use `Protocol::Unknown`.

**Both inventory front ends and the live driver refuse a BACKFILL checkpoint
outright**, and the reason is about the bound rather than about envelopes. Both
register the publication and then use the unstamped change delivery, so an entry created
there is never stamped with a delivery, and an unsent stamp is deliberately
never swept. A `PublicationStream::Backfill` entry minted that way would sit
charged against
the account's backfill bound until an acknowledgement, departure or reset freed
it: a permanent slot of the bound spent per scope. No provider in this workspace
attaches one, so refusing costs nothing real. Fusion fails the inventory pass,
which is retried; the live driver terminates the scope as a contract violation
with its own message, so the consumer is told rather than the driver re-polling
the same cursor for ever. Pinned by
`a_fusion_batch_may_not_carry_a_backfill_checkpoint` and
`the_live_driver_refuses_a_backfill_checkpoint`.

Fusion also refuses any checkpoint variant it does not recognize, before
publication. Fence-guarded registration independently refuses an unkeyed lane
without minting a publication and returns the coverage claim to its producer:
without a scope there is no fence it can safely compare.

**A checkpoint naming another scope is refused before anything acts on it.**
Registration keys by a checkpoint's own scope, the registry installs a cursor
under its own scope, and `WriterHandle::ack` routes by the receipt's checkpoint
scope, so a walk or drive of scope A that published B's position could make B's
cursor durable from A's stream. Fusion judges the OFFERED checkpoint of every
page and of its `Done` right after boundary validation, before the lineage
decision, the barrier judgment and any registration (a withheld position too,
since a waived barrier could admit it later); the live driver judges every
output checkpoint beside its envelope check; establishment judges a fresh
`Ready` cursor at ingress. Each is an `Internal(AccountContract)` failure
attributed to the scope the engine asked about, published as `Terminated` on
the stream paths. The scope a caller supplies is checked as well:
`drive_changes_stream` refuses an input cursor of another scope, and
establishment a stored row of another scope, with `Error::CursorScopeMismatch`
(a wiring or store fault, not the provider's); `PagePublisher::publish_page`
takes the page's scope and refuses a checkpoint naming another before minting.
`finalize` keeps its own check as the install's backstop. Pinned by
`a_fusion_checkpoint_naming_another_scope_is_refused_before_anything`,
`a_live_checkpoint_naming_another_scope_is_refused`,
`a_live_drive_of_another_scopes_cursor_is_refused`,
`the_public_page_door_refuses_a_checkpoint_of_another_scope` and
`an_establishment_cursor_of_another_scope_is_refused`.

### Broadcast

`drive_changes_stream` broadcasts each `Batch` (item plus
optional `Checkpoint`) onto the per-account broadcast channel and
advances the in-memory `CursorRegistry` immediately so the next
poll iteration starts from the freshly-yielded cursor. It does
NOT write to `CheckpointStore`, and it holds no handle on the writer
channel - the driver has no way to persist even if a future edit wanted
it to, which is what makes the consumer-ack rule structural rather than
conventional. Durable persistence is consumer-ack-driven:

Polling and push reconciliation enter the same `CursorRegistry::with_drive`
scope for each `CursorScope`. The combinator snapshots the cursor and registry
generation under the lease, holds it through exactly one stream drive, and
releases it before recovery handoff, retry delay, channel backpressure, or poll
cadence sleep. This makes lane + scope a single-producer channel without
letting an idle poll delay a push invalidation:
the next producer starts from the cursor installed by the previous one,
and checkpoint supersession cannot retire another producer's unacked
batch.

The narrowed extent is a contract, not an implementation detail: **only the
drive is serialized.** Anything that reads a drive's effect must read it inside
the combinator, because the other producer may start on the same scope the
instant the callback returns - the poll loop measures whether its own drive
advanced the cursor there, for exactly that reason, since measuring it after
the fact would credit a push reconcile's progress to the poll and pin the
cadence at `poll_min`. What protects durable state is not the lease but the
generation fence: `publish_if_drive_generation` refuses a publication whose
generation the registry has moved past, and a deleted scope makes the next
`with_drive` return `None` instead of driving an unowned cursor.

The fence is a pair, `DriveGeneration { registry, scope }`. Reattach
advances `registry` when it replaces topology. Deletion and public cursor
replacement advance `scope` without disturbing sibling drives. Public
`publish_if_generation` uses the topology fence and advances the scope
fence when it installs a cursor. A drive uses both fences to publish status
and advance its position.

Deleting a scope does NOT remove its drive lease. The lease entry outlives the
scope so a re-established incarnation waits for the previous incarnation's
drive to finish: dropping the entry lets the new drive mint a different mutex
and run its protocol stream concurrently with the old one, and the generation
fence stops the stale publication but not the concurrent wire work. Lease
entries no drive holds are pruned on the same call, which is safe precisely
because a held lease keeps a second `Arc` alive and `claim_drive` clones it
under the same write lock.

1. Consumer subscribes via `account_changes_stream`, receives a
   `MultiplexerEvent { scope, event, checkpoint }`.
2. Consumer atomically persists `(items, checkpoint)` in their
   own store.
3. Persist `encode_ack_token(event.ack_token().expect("token"), keys)` with
   the batch, then call `SyncEngine::ack(account, token)`. Scope, checkpoint
   and acknowledgement lane come from that opaque token. Diagnostic-only
   events have no token.
4. The per-account writer task (one per slot, reached through the slot's
   `WriterHandle`) receives an `AckRequest`,
   writes to `CheckpointStore`, announces the commit if the lane is current,
   and releases the publication to wake `pause` / `checkpoint_now` waiters. The returned `DurableCheckpointSet`
   contains the latest durable checkpoint for every change scope and
   backfill partition; it is empty when the account is safely idle
   without any durable checkpoint yet.

On restart the engine reads the last-acked cursor from the store
and re-runs `changes_stream` from there; items the consumer
never durably persisted come across again, as far as the server still shows
them (a change undone on the server meanwhile leaves no evidence). A deletion
does not on a snapshot-diff provider when the consumer
committed a batch whose acknowledgement never landed: the restarted consumer
hands the tokens it committed to `SyncEngine::attach_resuming`, which makes the
lost position durable before the scope starts (see "Saved acknowledgements at
attach").

### Saved acknowledgements at attach

On a snapshot-diff provider (CardDAV, CalDAV without a sync token, the IMAP
known-UID diff) the change cursor is the snapshot, and a deletion is reported
only for an object the previous snapshot holds. A process that dies between
the consumer's commit and the acknowledgement leaves the durable row older
than what the consumer holds: an object created in the lost batch and deleted
on the server meanwhile is in neither snapshot, so its deletion is never
reported. An enterprise user would keep a deleted contact for good. The
consumer's store holds the evidence the engine lacks, the token it committed;
`SyncEngine::attach_resuming(account, factory, saved)` takes those tokens:
every one the consumer has not seen answered `AckOutcome::Durable`. All of
them, not the newest per scope: a later token can stand past a batch nobody
received (which ends its chain, below) or on a branch an earlier one does not
share, and then only the earlier one recovers its position. It answers the
control and the tokens it did not settle: change tokens of a scope this attach
did not establish (not discovered this time, held back by a purge the store
refuses, or whose adoption a change-lane retirement interrupted) that a later
attach could still adopt; the consumer keeps those for the next attach.
Adoption reads and writes only the change lane and is fenced on that lane's
ingress retirement gate alone (admitted at entry, revalidated after each row
read and before each write, and before the durable announcement), so a scope
whose establishment is deferred on its backfill lane still adopts at the attach
that defers it, and its parked resume continues from the adopted position. The writer sorts them against the scope's row without writing
(`Writer::classify_saved`): kept are tokens admitted as adoption admits them,
of the row's lane generation, reachable from the row's position directly or
through another kept token (a later adoption re-reads the row after each write,
so such a token is a bridge); covered are tokens at or shallower than the row
on its own chain, settled with nothing replayed. Nothing is kept for an absent
or untagged row, or one condemned by an owed purge or retirement, so a token of
a purge-blocked scope, or of a lane a retirement or the account-wide schema
reset moved to a new generation, is acknowledged for its debt and dropped
rather than handed back at every attach. The scope has no producer, so its row
only moves in ways that make a token less adoptable. A store failure while
sorting fails the attach. Every other token handed in is settled, adopted or
acknowledged, and
the consumer drops it: a token not adopted now can never be later (the stored
row only moves forward on this attachment's own chains), and
`SyncEngine::ack` answers a prior attachment's receipt `Withheld`. That
acknowledgement imports the receipt's debt even when the scope's change lane
awaits a retirement (pending at the ingress gate, or owed and unconfirmed):
the gate fences positions, and a foreign change receipt writes none, so the
writer replays its debt and withholds it without reading the gated row
(`Writer::ack_foreign_debt`). Refusing it as `AckStore(LaneRetirementPending)`
failed the whole attach over one folder whose history was being retired, and
lost the only record of an object a departed attachment could not fetch.
Backfill receipts and this attachment's own keep the refusal. Pinned by
`a_foreign_change_receipt_keeps_its_debt_under_a_pending_retirement`.

What orders a prior attachment's receipt against the stored row is its **row
ancestry** (`cursor::chain`), never cursor bytes, which a snapshot can repeat:

- Every engine install of a live cursor that is not a drive publish starts a
  chain at depth 0 under a random id. Attach or recovery seeding a stored row
  names that row's tag as the chain's root. A fresh `Ready` establishment
  (attach or live recovery) writes its row under the chain's own depth-0
  position, which the chain descends from, and so does a reattach's
  provisional insert of a staged fresh cursor once the commit promotes it (an
  insert that keeps another row leaves the chain unlinked). A value-only `put`
  and a public `register_cursor` start no chain.
- A fusion establishment's `Done` publication carries depth 0 of the chain the
  installed cursor starts, with no root; its acknowledgement writes the row
  under that position. The fusion's final page does not carry it even when
  its checkpoint is equal: it is published before the `Done` exists.
- Each publication of a lease-holding live drive (the multiplexer poll and the
  push reconciler, through `CursorRegistry::with_drive_entry`) carries the
  next position of the chain of the entry the lease captured, and installs it.
  A drive without a lease carries none (only tests build one). A drive's lane
  authority (lane generation and chain) comes from that leased entry, never
  from a registry lookup by cursor bytes; the drive keeps it only if the
  registry still holds that exact entry when it starts. Every publication,
  including status, checks the leased drive fence under the registry lock.
  A public replacement advances that fence and cancels the leased drive.
  A batch of changes that reached no numbered receiver ends the chain:
  its installed entry starts a new rootless one, so no later receipt is
  adopted past changes no consumer committed (resuming from the older row
  offers them again). A checkpoint-free page of changes that reached nobody
  ends the chain at the next position the same drive installs past it; a
  drive that stops first leaves the cursor where it was, and the next drive
  offers the page again. A checkpoint-only `Done` that reached nobody carries
  no changes and breaks nothing.
- The position rides the receipt (ack token version 7). A live acknowledgement
  writes its row under the position's tag (a chain tag: high bit of `epoch`
  set, so it never equals a minted tag).

At attach, per discovered scope, before establishment reads the row and before
any producer exists, the writer adopts in one turn: among the handed receipts
of this scope and account that this ledger did not mint, bound to their own
checkpoint, of the scope's current lineage and of the stored lane generation,
whose position **descends from** the stored row (the stored tag is the chain's
root, or a shallower position of the same chain), it writes the deepest one's
position under its tag, with the receipt's debt imported and never its proof,
then reads the row again and repeats. Nothing is adopted while the scope owes a
durable change-lane retirement or purge or holds a provisional row, for a
receipt the coverage ledger answers `Unknown` (a raised fence), or when the
candidates span more than one chain: two branches from one row (two processes
that each died unacknowledged from the same stored row) have no order, and
adopting either could step over the other's committed creations. A handed
receipt with no position is neither a candidate nor a rival (inventory pages
carry none); a positionless live receipt on another branch (a custom drive)
therefore goes unseen, an accepted limit. A receipt whose position is the stored row or a
shallower one of its chain (its acknowledgement, or a later one, landed and the
reply was lost) is settled with nothing written
and no debt replayed, which could reopen debt that acknowledgement discharged.
Every handed
token not adopted then goes through the ordinary acknowledgement, which writes
no position and keeps a change receipt's debt (a prior attachment's backfill
receipt imports nothing, as through `SyncEngine::ack`, and a repair receipt
has only what its own acknowledgement path records); a store
failure there fails the attach too, so that debt is never dropped behind a
successful attach. A store failure
during adoption (a write, or a lineage read) fails the attach, as a failed row read does: resuming from the older row would publish
from it, and its first acknowledgement would make the token ineligible for
good. The consumer retries the attach with the same tokens.

Adoption writes only what the receipt's own live acknowledgement would have
written, and only when the stored row is its ancestor, so it opens no door
the live lane does not have. It relies on what handing a token asserts, as
acknowledging one does: the consumer's store committed every earlier batch of
the account stream (the shared-prefix contract). The consumer must stop
committing from the previous attachment's receivers before attaching again.
`SyncEngine::ack` after attach keeps withholding a prior attachment's position:
by then a drive may have published from the stored row, and a sibling written
over its successor would rewind the scope.

Accepted limits, each recovering nothing rather than writing a wrong row:
a fusion baseline whose `Done` acknowledgement never landed (no durable root),
including one whose final inventory page was acknowledged (the page's row is
not the chain's depth 0). Adoption recovers nothing in these cases. When
establishment lacks a trusted continuation, the durable scope rebaseline
demand carries the repair (see "Consumer rebaseline demands" ([rebaseline.md](rebaseline.md))). Other limits
include an untagged baseline (a cursor written with
`put_change_cursor`, or a row from before row tags); a reattach insert that
kept another row; a custom drive; a handoff missing the token that bridges two chains; and a
retirement a prior attachment decided (a raised fence) but died before making
durable, which adoption cannot see. Pinned by `crates/sync/tests/
snapshot_diff_ghost.rs` and the `cursor::chain` unit tests.

The engine's inventory fusion (`InventoryFusion::run_admitted`, crate-private) follows the same shape for
`EstablishViaInventory` scopes: inventory batches stream as the
cursor-establishment pass progresses. A provider may attach a page checkpoint
before its terminal cursor exists; that checkpoint persists only after the
consumer ack, and BOTH cursor-establishment paths - `establish_initial_cursor`
at attach and `run_establish` on reopen - ask whether the saved state is a
resumable inventory position before putting it into the registry. The default
`is_inventory_cursor` implementation delegates directly to
`inventory_resume_stream(cursor.clone()).is_some()`, and the resume seam guards
both directions of that equivalence once reached. A mismatch is a scoped cursor
invalidation (`RestartScope`), not an envelope schema change. Deferred attach
forwards a stored resume candidate to the ordinary recovery path so only that
scope is reset and re-established. Both initial and replacement attach check the
classifier and stream before deciding whether a stored cursor can enter the
changes registry. Either positive answer defers the cursor to the resume guard,
which catches disagreements before a page position can reach `changes_stream`.
The terminal `Done` still installs the ordinary live change cursor in the
registry.

`ChangesEvent` is the per-batch outcome returned by the driver:
`Advanced` / `Done` / `Stopped` / `Paused` / `Terminated(AccountError)`.

`account_changes_stream` returns a numbered `ChangesReceiver` with
`recv` and `try_recv`. Data publications, including pages without checkpoints,
use bounded queues. A publication reserves one unit for its entire numbered
fan-out. Under the delivery lock it rechecks membership and publication
authority, queues the event, and stamps its delivery. Producers advance their
cursor only after publication. A membership generation announcement and its
terminal event share one unit, so a queue of capacity one can accept both.

A unit stays charged until the last eligible receiver dequeues it or departs.
Acknowledgements settle shared durable state. Multiple numbered receivers may
read and acknowledge the same feed, and a repeated acknowledgement uses the
shared publication watermark. Each acknowledgement certifies the whole prefix
in that durable state.

That certificate is the consumer's, and the engine does not check it. An
acknowledgement asserts that the shared consumer store durably reflects every
data-bearing publication through and including the acknowledged one, applied in
numbered-stream order, checkpoint-free inventory pages included; a walk's
`Done` certifies the walk's earlier pages even when it carries no rows. The
engine registers no checkpoint-free page, so it has no record from which to
refuse a later acknowledgement until earlier pages are committed. That is the
contract: an acknowledgement covers the pages before it, and coarse
acknowledgement (commit N publications, acknowledge the last checkpoint) stays
supported. The alternative, refusing a later acknowledgement until every
earlier page is acknowledged, would make every page acknowledgeable and remove
coarse acknowledgement. What settled it: a user expects mail that synced to be
there after a restart, and the store that holds it is the consumer's; a
consumer that acknowledges past a gap in its own store is outside the contract,
as one that acknowledges before committing is. The engine-side gaps it can see
(a page that reached no numbered receiver, a departing receiver) are its own to
handle; see the establishment window below, the delivery-gap chain break in
the live drive, and "Live delivery gaps" ([rebaseline.md](rebaseline.md)) under the rebaseline demands. The
`SyncEngine::ack` doc carries the same text for consumers.

`account_changes_observer` uses the same receive API over a best-effort
broadcast ring. Overflow yields an account-scoped `ChangeStreamLagged` warning
with the skipped count, followed by retained events. Observer overflow leaves
the numbered queues, checkpoints and walks intact.

## Structured degradation and acknowledgement outcomes

An enterprise consumer must distinguish an unavailable share from lost grants,
barrier debt from push downtime, and an accepted acknowledgement from an actual
checkpoint advance. Human diagnostic text is not a discriminator.

`SyncEngine::ack` returns `AckOutcome::Durable`,
`AckOutcome::Withheld(CompletionRefusal)` with one of `OpenDebt`,
`WalkNotWhole`, `Unvouchable` or `DeliveryGapPending`, `RepairAccepted`, or,
for a complete rebaseline End, `RebaselineSettled { account_settled }`
(whether the account demand cleared in the same write), `RebaselinePending` or
`RebaselineStale` (see [rebaseline.md](rebaseline.md)). `AckOutcome` is `#[must_use]`: callers must inspect whether an ack became
durable or completion was withheld before promising durability.
Prior-attachment backfill rows are `Unvouchable`. A checkpoint-free repair ack
is `RepairAccepted`: it acknowledges repair delivery without promising a
checkpoint write. The writer mints a repair batch's token, broadcasts the
batch and parks the pass's resolutions under the token in one turn, so the
acknowledgement always arrives after its resolutions are parked and an
acknowledgement that finds nothing parked is never remembered. At most 64
passes stay parked; the oldest (smallest token, which is mint order, since
every parked token is this ledger's own) is evicted together with its coverage
claim, and its obligations stay owed for a later pass. Resolutions parked
under the exact token are applied on acknowledgement even when the shared
repair watermark already covers it (another pass settled in between), and a
failed ledger write parks them again, so a retried acknowledgement re-applies
rather than answering `Ok` with the discharge left to a later pass, unless
the cap evicted them first. Withholding preserves the existing
retirement and ledger rules; it does not announce a durable checkpoint.
`Error::AckRejected(AckRejection)` identifies unknown publications, routing
mismatches, invalid envelopes and publications of a retired scope lineage
(`RetiredLineage`, see "Identity generations") before writing. `Error::AckStore`
preserves the store's original error after a valid ack, distinct from caller
rejection.

### Standalone supersession

- Standalone `PendingCoverage::supersede` changes live claims only. It cannot
  update token bytes already stored by a consumer. Restart-safe supersession
  uses registration's fold before the survivor is published. It records no
  folded watermark either, so the engine's acknowledgement of the superseded id
  falls back to that id's own receipt and re-applies its claim (redundant, not
  lossy), while `PendingCoverage::claim` reports it unknown. Each token retains
  its cumulative evidence so any saved page can still be acknowledged after
  restart, less the adjacent duplicate proofs `absorb` collapses; replacing that evidence with a compact reference requires a durable
  evidence owner and a separately defined acknowledgement contract.

### Receiver membership

`PendingCoverage` owns the single live numbered-receiver set. `ChangeDelivery`
queries it for subscriber admission and departure sweeps. The delivery lock
keeps the numbered queue handles in step with that membership. `subscribe`
takes a control and derives its ledger. The first numbered subscription binds
the ledger if no producer has bound it yet, and later subscriptions must
use the same Arc. The ledger supplies the departure wake for every control
waiting on it. Unnumbered observers remain available through `observe`. The
delivery lock orders subscribe, send/stamp and departure while the gate
lives, with delivery-to-coverage lock order. The ledger retains the gate's
weak identity after the gate departs, so no second gate can reuse its receiver
numbers.

Coverage membership mutation is crate-private. A coverage ledger also binds
permanently to one delivery gate's weak identity on its first numbered
subscription. Sharing it with a second gate is rejected before subscription,
since independently issued receiver numbers cannot describe one live set.
The weak identity keeps no sender alive; delivery-to-coverage lock order remains.

### Change delivery ledger identity

`ChangeDelivery::subscribe` binds its first coverage ledger. A later subscription
with a different ledger is refused with an immediately closed, unnumbered
receiver and an error log. It cannot receive publications, open the subscriber
gate, retire registrations or route acknowledgements against a substitute
ledger. Existing subscriptions and their bound ledger remain intact.

Conversely, a ledger already bound to another delivery gate refuses binding,
including after that gate has departed. `subscribe` logs the refusal and returns
the same closed, unnumbered receiver before installing the ledger or issuing a
receiver number. The original gate's receiver numbers and outstanding
publications cannot be attributed to the new gate; users get a refused stream
rather than misrouted acknowledgement accounting. The refused gate remains free
to subscribe with its own ledger.

The publish side holds the same line for repair batches. The writer mints a
repair token on its own ledger, and a standalone `run_repair_pass` caller can
hand it any gate, so the writer's send (`ChangeDelivery::publish_acknowledgeable_on`)
refuses under the delivery lock when the gate is bound to another ledger: it
sends nothing, retires the token on the ledger that minted it, and fails that
scope's writer turn with `Error::DeliveryLedgerMismatch` without applying its
resolutions or charging a repair attempt. Charging would spend the
obligations' budget on a wiring fault and leave them beyond automatic repair
once the wiring is fixed. A pass spanning several scopes runs one writer turn
per scope, so scopes handled before the refused one keep what they applied.

Every other door that counts a gate's numbered receivers for a token holds the
same line, because `PagePublisher::new` and `drive_changes_stream` take the
gate and the control separately and the gate binds lazily, at its first
subscription or first producer claim. Publishing a token minted on ledger A
through a gate bound to B would report it delivered on B's receivers, so departure sweeps B while A's
entry waits for an acknowledgement nobody can send, and `checkpoint_now` on A
never returns. The page and marker doors (`PagePublisher::publish_page`, the
inventory walks, fusion) and a live drive with a control claim the pairing
before they register (`ChangeDelivery::claim_ledger`), since a registration can
supersede an entry already outstanding on A and retiring the new token
afterwards does not restore it. A gate bound to A admits; one bound elsewhere
refuses; an unbound gate is bound to A on the spot, exactly as a first
subscriber would bind it, and refuses when A already belongs to another gate.
Supplying the gate and the control together is the pairing declaration, so the
claim holds whatever the fence, receiver presence, open or closed delivery,
or send outcome: a later subscriber with another ledger, or another gate on A,
is refused like any second pairing. Only checking that a gate was unbound let a
receiverless second gate on A supersede a page A had outstanding through its
real gate, and let a foreign first subscriber bind the gate between the check
and the send. The guarded send still checks the binding under the delivery
lock, for the doors that do not claim first. A refused page is not sent and
its claim is handed back (the public
`publish_page` answers `Err(claim)`); the partition runner and fusion record
that debt, send no invalidation warning through the foreign gate, and fail the
walk with `Error::DeliveryLedgerMismatch`. A live drive returns the same error,
installs no cursor and sends no `Terminated`. `ChangeDelivery::publish_backfill`
sends nothing and answers `false` when the gate is bound elsewhere or the token
the event itself carries was not minted by the ledger passed with it (judging a
token supplied beside the event let a replayed event forward a foreign token);
its caller retires the token on the ledger that minted it.

`ChangeDelivery::publish_acknowledgeable` is the one door that names no ledger,
and it holds the line by refusing (sending nothing, answering `false`) any
event that carries a token. A token is the only thing a ledger is charged or
answered through: the writer acknowledges nothing without one, and receipt
marking reads it. A token-free send through a gate bound to another ledger
misattributes nothing. Its in-crate caller, a live drive without a control,
never mints one; a token reaches an outside caller only on an event it
received, and replaying that through another gate is what is refused.

### Delivery close and guarded sends

Delivery owns the observer broadcast sender and numbered queue handles in the
subscriber mutex. `ChangeDelivery::close` drops those senders and closes the
capacity gate, waking parked producers. Existing receivers drain buffered
events before observing closure;
subscriptions after close are immediately closed and sends reach nobody.
Detach calls it exactly once, in `DetachingAccount::begin`, after
`begin_teardown` makes the departure sweep inert and before `SyncControl::stop`
closes the control and engine-state channels and worker shutdown is tripped.
So change receivers see the end of stream first, then the control streams. No
teardown step after that point publishes to consumers: a page or marker a
draining worker sends is refused, its publication retired and its backfill
loss noted, which with the sweep already inert is the same forfeiture as a
receiver dropped at detach. This includes a page racing delivery close before
control stop: closing delivery does not fence acknowledgements of already
sent pages or prove retained resume rows stop before that unsent page.
Retiring only its receipt cannot establish that proof. The discard deliberately favors
replaying the scope over silently missing messages. A retired page may have
folded an older page the consumer already holds; that older page's
acknowledgement still persists its checkpoint together with its own prefix's
debt (see "Supersession FOLDS" in [coverage.md](coverage.md)), so the retirement loses only proof, which costs
a re-walk. The guarded send reports a closed gate as `FencedSend::Closed`,
distinct from `Sent(false)` (an open gate with no numbered receiver): a live
drive then retires its registration, installs no cursor for the batch it never
broadcast and ends with a quiet `Done` rather than a restart. Warnings raised during
teardown go to tracing only. A user who detached an account expects its feed
to end, not to keep receiving events from a mailbox they removed.

Checkpoint-bearing inventory pages and completion markers recheck ownership
through the same `PendingCoverage::with_scope_fence` send operation as
checkpoint-free inventory. For backfill pages and markers the guard also verifies
that the publication remains registered and is not excluded by a backfill
discard fence. This matters because a bounded discard leaves the producer's
scope fence unchanged. Change-lane pages are not rechecked for registration: a
concurrent live publication on the same stream may supersede the entry between
registration and send, folding its claim into the survivor, and suppressing the
page then would let that survivor's acknowledgement certify items never sent. Delivery
membership is locked before coverage; the synchronous guarded callback only
sends, with no writer access or cancellation point. Backfill delivery stamping
runs after the coverage guard releases and before delivery membership unlocks.
A reset after the send may retire its registration, making that stamp a no-op.
A refused send retires the publication and records backfill loss so the user
gets a retry rather than a completed folder with missing messages.

`ChangeDelivery::publish_unacked` accepts advisory events. It returns
`Refused` for data or acknowledgement evidence, `NoReceivers` if neither
transport accepted the event, or `Published(count)` for advisory acceptance
across both transports, including the broadcast sentinel. Warning,
termination and push status callers can discard the count. Checkpoint-free
barrier pages use reserved data delivery.

## Event scope

`MultiplexerEvent::scope` and `MultiplexerEvent::unacked` use the published
`EventScope::{Account, Cursor(CursorScope)}`, also re-exported at the crate root.
`Account` means attachment-wide status: lifecycle termination, account restart
exhaustion, campaign and passthrough diagnostics, push status, observer lag and
retirement. `Cursor(scope)` names an actual cursor for changes, inventory,
backfill, repair and scoped recovery. In particular,
`Cursor(CursorScope::Account)` is a real account cursor and is distinct from
`Account`. A mail user must be able to distinguish a stopped account from a
single cursor's failure. Checkpoint acknowledgement derives its scope from the token;
`EventScope::cursor` extracts it and returns `None` for attachment-wide events.

## Output and writer ownership

`delivery` owns the consumer output port independently of polling. Backfill,
repair, live changes and push publish through the same gate. Its receiver
numbering, admission, publication stamps and departure sweeps share one
lock and one publication ledger. `multiplexer::lifecycle::LifecycleWorker`
owns lifecycle observation; the multiplexer holds its abort-on-drop guard so
extracting the worker does not let a blocked reopen send survive teardown.
Membership projection lives in `cursor::membership`, beside the remembered
creation model and deletion reach it reads.

`engine::writer` owns the serial durable-state protocol and its typed
`WriterHandle`. `Writer` loads the authoritative ledger and dispatches to one
method per operation. `ProvisionalRows` owns reattach row marks;
`RepairPairing` owns resolutions parked for their batch's acknowledgement. Acknowledgement,
reset and operator handlers preserve their existing store and publication
ordering. Unavailable-ledger replies live with `WriterRequest`, including the
retention of offered debt and the cursor-only reads that can still proceed.
Inventory and repair lanes ask the handle for operations rather than building
request variants and reply channels. Handle replies preserve channel loss
separately from a store refusal where inventory uses those answers differently.
Worker drain deadlines and writer-last ordering live in `engine::teardown`.

## Multiplexer

`Multiplexer::run` drives:

- **Adaptive polling** per scope:
  `AdaptiveCadence` starts at `MultiplexerConfig::poll_initial`
  (default 60s), halves on observed change down to `poll_min`
  (default 30s), doubles after **five** consecutive no-change
  ticks up to `poll_max` (default 30 minutes). The pure helper is
  `Multiplexer::updated_cadence(cur, seen_change, min, max)`.
  Every recovery delay in the poll loop - the `Retry` and `Reconcile` arms of
  `handle_drive_outcome` - selects on the scope token and the account shutdown
  token, so a deleted scope or a detaching account leaves immediately instead
  of waiting out a provider hint (which made detach burn toward
  `detach_timeout` and abort the task rather than draining it). The two
  recovery backoffs on the engine side, `re_establish_scope_with_backoff` and
  `restart_account`, wait through the shared `sleep_unless_shutdown` for the
  same reason. Pinned by `a_cancelled_scope_does_not_wait_out_its_retry_hint`
  and `a_recovery_backoff_is_cut_short_by_shutdown`.
- **Provider scope wakes** from `Account::scope_wakes` can bring forward an
  existing scope's ordinary poll. The multiplexer subscribes on attachment
  and switches streams after account cutover. Each live poll task holds at
  most one pending hint. Account generation, drive generation and lifecycle
  epoch fence that hint through scheduler admission. A due poll covers any
  hint already pending when it starts. A hint for a scope with no live poll
  task can be dropped. The cadence still runs when hints are missed or the
  stream ends. The early turn observes the same admission, pause, throttle
  and recovery rules as a scheduled poll. Only the result of that turn can
  trigger recovery.
- **Viewed scopes.** `SyncEngine::set_viewed_scopes` synchronously replaces
  the installed provider's view set. Pass an empty slice to clear it, or
  several scopes for simultaneous views. Providers can use the set to
  prioritize local resources. Each newly viewed scope with a live poll
  task gets the same coalesced, admitted early turn as a provider wake.
  A user opening a folder should get a capacity check promptly even if
  its poll has backed off. A scope without a live poll keeps its existing
  inventory or recovery path. The setter is ordered with cutover. Updates
  during replacement staging go to the installed provider. After cutover
  the consumer asserts the view again against the replacement topology,
  since a reused scope id alone cannot prove folder continuity.
- **Topology and replacement notice.** `SyncEngine::topology` returns the
  installed incarnation's `AccountTopology` (discovered scopes, scopes the
  previous incarnation tracked that this one did not discover, scopes
  refused at cutover, the open's skip lane) under a `TopologyRevision` that
  names the attachment and the cutover. It moves only at attach and at a
  committed cutover, inside the same view-lock critical section that clears
  the view; deferred scopes becoming ready later do not move it.
  `set_viewed_scopes` takes the revision the view was decided against and
  refuses any other with `Error::StaleTopology`, changing nothing, so a
  delayed handler cannot pin a reused scope id of one replacement (or of an
  earlier attachment) onto the next. Every committed cutover, automatic
  recovery included and whether or not capabilities changed, publishes
  `AccountControl::Replaced(revision)` after the snapshot is readable. The
  channel is lossy by design: the notice is a prompt to re-assert the view,
  which the consumer can redo at any time from `topology()`. Settled by the
  yardstick: an Outlook user whose folder stays open through a reconnect
  expects it to keep refreshing, not to go quiet until they click it again.
  `vanished` and `refused` are reasons to reconsider a view, never proof of
  deletion.
- **Local capacity deferral** from `Account::defer_changes` ends an admitted
  poll or push drive before it opens the changes stream. The drive releases
  its activity, scheduler admission and cursor lease. The installed cursor
  and lineage stay in place, and the engine emits no publication and spends
  no recovery budget. Push reconciliation continues with sibling scopes.
  The scope's poll task rechecks on its regular cadence (bounded by
  `poll_max`) or sooner on a current scope wake. That periodic check also
  covers capacity changes without a wake, including physical session
  pressure. Scope deletion and account cutover use the ordinary poll
  lifecycle and generation checks.
- **Capacity during scoped recovery.** `Account::defer_establishment` can
  defer `RestartScope` or establish-if-absent before any reset, preserving
  committed rows. An installed cursor keeps its normal poll. A cursorless
  scope gets one pending establish-if-absent request, rechecked after 30
  seconds when running. It holds no reopen lock, scope owner or scheduler
  admission between checks and spends no repair attempts. The supervisor
  checks the captured scope lifecycle epoch and account generation before
  resuming the ordinary recovery path.
- **Capacity during deferred attach and after a schema clear.** Deferred
  attach keeps the original Start or Resume item and its scope fence in the
  inventory queue. A capacity miss delays that item by 30 seconds while
  runnable sibling scopes proceed. Nothing is reset on a miss, and the
  retry checks the scope lifecycle and account incarnation before opening
  inventory. It still requires a numbered subscriber. After an account-wide
  schema clear, a cursorless scope that misses capacity is rechecked through
  the supervisor with the same lifecycle and incarnation checks. It owes
  establishment only and skips the per-scope and account resets. Neither wait
  holds a scope owner, scheduler admission or the reopen lock.
- **Capacity during reattach.** The replacement checks capacity for discovered
  scopes without installed cursors. Existing cursors carry through cutover.
  A capacity miss stages a cursorless obligation and leaves the scope's
  stored position untouched. The engine schedules it only when that
  replacement becomes current, then rechecks capacity every 30 seconds
  while running. Scope deletion and later cutovers invalidate the retry.
  Once capacity returns, ordinary establishment can resume the stored
  position without an initial scope reset. Runnable siblings proceed
  during reattach, and a parked retry holds no reopen lock, scope owner
  or scheduler admission. Users keep their last committed listing while
  they wait for another readable turn.
- **Scope lifecycle** events from `Account::scope_lifecycle_stream`.
  `Created` and `Renamed` consult the account's cursor model: the shapes
  (`Folder`, each `FolderType` object type, `Query`, wide) that discovery
  advertised or the registry has held since the last topology replacement,
  which replaces it. It is remembered, not read off the live cursors, so a
  registry that momentarily holds no cursor of a shape still maps to it.
  Account-wide and type-wide models already cover the new membership
  and create no cursor. Per-folder and query models translate the
  membership into matching `ReopenRequest::ScopeCreated` requests so the
  engine establishes only shapes the protocol already advertises. The
  listener establishes such a scope only if it is still absent, reading its
  lifecycle epoch under the reopen lock when it handles the request: a
  reattach whose discovery ran while the request was queued may already have
  established it on the replacement, and a restart would delete that healthy
  cursor. Deletion is ordered by the lifecycle inbox, and an epoch read by the
  multiplexer would predate the listener's own bump for a deletion queued
  ahead, revoking a folder deleted and created again; a deletion queued
  behind the create is marked pending before the reader retires the scope,
  and the listener declines the create while that mark holds. A `Renamed` whose
  old and new membership are the same stable id (every in-tree producer
  emits that shape) is the create half alone: cursor scopes are keyed by
  id, so a display-name change invalidates no cursor, durable row or
  parked repair, and establish-if-absent leaves a registered scope
  untouched. A `Renamed` across ids is the delete half on the old id plus
  the create half on the new one; the model survives the delete half, so
  renaming the last folder cursor still creates the new id. `Deleted`
  (and the delete half of a cross-id `Renamed`) retires every scope the
  membership index names and every per-membership scope of the deletion
  reach - each shape seen during the attachment, across topology
  replacements, with wide shapes never suppressing per-folder ones - so a
  deletion reaches a scope whose establishment is queued or parked though
  no cursor of its shape is registered. It cancels the per-scope token, drops
  the in-memory cursor, and registers an op covering the change and backfill
  lanes of every affected scope. The reader enqueues the deletion mark and
  the registered retirement before waiting for another provider event.
  Invalidation removes the change cursor and all backfill rows, including
  completion, independently of the listener. The listener cancels obsolete
  repairs under the reopen lock. The op-bearing request leaves durable
  cleanup to the writer, so its later dispatch cannot purge replacement
  progress. A user who discarded the deleted folder's data expects a
  recreated folder to receive a full baseline.
  While store invalidation remains unconfirmed, the writer records the original op
  under each affected lane in the ledger. A pending retirement gates new
  authority until its store invalidation or fallback mark is durable. A
  later settle replays the original op, so a delayed retry preserves progress
  written after the retirement. Every writer path that reads or writes a
  lane's rows first settles any legacy bare purge mark on that lane. The
  backfill lane: `get_backfill`, permit issue, consumer `persist`, and a
  backfill acknowledgement. The change lane: the change-cursor read,
  `PersistEstablished`, `ReattachInsert`, and a change acknowledgement. A
  lost-page discard does not settle: it writes no row, and a settle failure
  ahead of it would skip the fence it raises. Settling persists the mark,
  deletes the lane's rows, and only then writes a ledger without that lane's
  mark. Until it succeeds, the request fails with the store error. The
  orchestrator walks or establishes from scratch on a resume-read error, and
  an acknowledgement fails as a store failure. The marks are durable, so a
  later attachment is bound by them too. The lanes are owed apart because the
  change read gates attach: a folder whose backfill rows the store keeps
  refusing to delete must not keep the account from attaching. A refused
  change-lane settle does not either: attach's preflight reads through
  `WriterRequest::GetChangeCursorClassified`, which answers a settle the
  store refused (delete or either ledger write) as `ChangeRead::PurgeBlocked`,
  apart from an unloadable ledger or a failed row read, which still fail the
  attach. A blocked scope stays discovered but is left out of initial
  establishment and the deferred inventory (as is a scope whose retired-lineage
  reset is refused in `establish_one`, or whose establishment reread meets a
  refused bare purge), and once the slot exists it gets a
  restart parked on the capacity recheck at the epoch preflight read
  (`DeferredScopeRepairs::owe_purge`). Its wake runs `establish_if_absent`,
  whose read retries the settle and re-parks on another refusal, so the
  folder is established fresh once the store lets the purge land. A
  committed account schema clear at preflight unblocks every scope. An
  enterprise user expects the mailbox to sync with one folder late, not no
  mail because one folder's stale row cannot be deleted. Pinned by
  `a_refused_purge_blocks_only_its_own_folder_at_attach_and_is_retried`.
  A reattach's resume read classifies the same way, and so does every
  `run_establish` read: a `PurgeBlocked` answer is reported as
  `PurgeEvidence::Failed`, so a reattach records the condemnation on the slot
  and stages the scope's restart (`StagedWait::Purge`) instead of failing the
  replacement and spending the account's restart budget, and a scoped recovery
  owes the purge as a parked restart. Pinned by
  `a_refused_purge_at_a_reattach_stages_only_its_own_folder`.
  `PurgeBlocked` is only a bare purge mark (no retirement op) whose delete the
  store refused: nothing but a caller's retry settles it. A refusal by a
  change retirement the writer owns is `ChangeRead::Pending`: one registered
  and not yet resolved, or an op the ledger owes whose invalidation is
  unconfirmed, refused or stalled, or whose settling ledger write was refused.
  The writer drives each to completion itself and keeps the lane gated until
  then, so every reader waits it out as a deferral, never a restart: attach
  (preflight and every establishment reread) parks a `Resume` and skips
  adopting the scope's saved receipts, which are sorted with every
  unestablished scope's; `run_establish` reports `PurgeEvidence::Deferred`;
  the deferred-inventory reread requeues. A restart over it minted a second
  retirement of the lane, turned a resume into a re-download, and at an
  attach establishment reread failed the whole attach. Pinned by
  `the_resume_read_refusals_report_their_own_evidence`.
  An unreadable stored row met outside preflight reaches the schema clear
  through a live scoped establishment, which reads the row under the reopen
  lock and the scope's owner and dispatches the decode failure: a
  deferred-inventory reread hands the scope to the listener as a `Resume`
  (`Reread::Unreadable`), and a reattach, which must not clear inside a
  replacement, stages it as a capacity wait (`PurgeEvidence::Unreadable`, set
  only for durable-row evidence) rather than failing the replacement and
  pausing the account. No verdict travels with either handoff. A classified
  restart counts a decode failure of its follow-up read as its change
  retirement settled, as it counts `BackfillDeferred`. Pinned by
  `an_unreadable_row_found_by_a_reattach_reaches_the_schema_clear` and
  `a_deferred_reread_of_an_unreadable_row_goes_to_the_listener`.
  The classified read admits and settles the change lane before it looks at
  the backfill lane. A refusal charged to the backfill lane alone (a pending
  backfill retirement at admission or at the final revision check, or a
  refused backfill settle, with the change lane's admission still holding) is
  answered as `ChangeRead::BackfillDeferred`, never as `PurgeBlocked`: it is
  no verdict about the change row. Attach (preflight and every establishment
  reread) parks such a scope as a `Resume` on the capacity recheck; `run_establish`
  reports `PurgeEvidence::Deferred`, which scoped recovery parks as the
  repair its continuation would re-offer and a reattach stages as
  `StagedWait::Capacity`; a deferred-inventory reread requeues the walk; and a
  classified restart counts it as its change retirement settled. Treating it
  as a purge block condemned the row and parked a restart that retired a valid
  change cursor; an enterprise user expects the folder to resume where it
  was, not re-download. Because a parked resume can now reach a row attach
  never inspected, the live `run_establish` path restarts a stored cursor
  whose native selection changed, as attach's `establish_one` does. Its reread
  after that reset is classified as the first read is (a purge block owes the
  purge, an unreadable row is the schema directive), and a deferral there
  carries the committed reset (`PurgeEvidence::Deferred { reset: true }`), so
  the parked retry resumes the emptied row instead of owing the served restart
  again. Pinned by
  `a_backfill_only_retirement_defers_the_classified_read_without_condemning`.
  A Ready bootstrap's lineage begin answers the same way when it finds the
  classified read stale: a lane retirement pending at its admission or
  registered during its write, an owed mark it settled itself or found still
  awaiting its store confirmation, or the store refusing the generations or
  row identity the read supplied (`BeginFailure::reread`,
  `ReadyLineage::Deferred`). The establishment still owns the scope, so it is
  deferred to a fresh read like the backfill refusal of the read itself:
  attach parks a `Resume` instead of failing the account, scoped recovery
  parks without spending an attempt, a reattach stages a capacity wait. These
  answered a plain error or `Superseded` before, failing the attach or leaving
  a scoped repair with nothing to own the folder. A fence another owner moved
  stays a plain `Superseded` and outranks the mark; a failed settle keeps its
  own error. Pinned by
  `a_retirement_after_the_classified_read_refuses_the_begin_as_stale` and the
  `ckpt_bootstrap_refuses_*` pair. The fusion walk's deleting begin answers
  the mark the same way, as `FusionOutcome::Deferred` before anything is
  published: `run_establish` reports `PurgeEvidence::Deferred` (carrying a
  restart reset it committed first) while it still owns the fence the begin
  adopted, and the deferred-inventory worker requeues the item on the
  capacity recheck to read its lane again. Read as a lost walk it restarted
  the scope (condemning the row) or left a scoped repair with nothing parked.
  That reread, and every deferred-inventory reread, treats a change
  retirement the writer owns (`ChangeRead::Pending`) as a wait, not a
  restart: the writer finishes the op on its own, and a restart requested
  over it carried no fence. Pinned by
  `ckpt_fusion_deleting_begin_compares_both_classified_lanes`.
  Preflight takes its schema verdict from the raw rows of every discovered
  scope before any classified read (`WriterHandle::inspect_change_rows`: no
  admission, no settle, never a position), served by the writer ahead of
  its ledger load, so nothing has been submitted that could delete a row
  yet: the classified read settles an owed change purge before it reads,
  and the op-ordered retirement it replays deletes asynchronously, so
  reading after it would let a condemned unreadable row be deleted
  unclassified. An unreadable
  row clears the account before the classified reads run; a row that cannot
  be fetched fails the attach like any failed preflight read. Runtime
  classified reads still purge a condemned row unread: account-wide schema
  detection is preflight's, over the rows of discovered scopes. Accepted
  limit: an undiscovered folder holding the account's only unreadable change
  row behind a restored retirement has it deleted unjudged, and a sibling's
  surviving backfill completion marker then never yields a decode failure.
  Closing it needs a verdict made atomically with the deletion at the store
  or a durable format signal; a read before the asynchronous delete leaves
  the same race. Pinned by
  `an_unreadable_row_behind_a_deferred_read_still_clears_the_account_at_attach`
  and `an_unreadable_condemned_row_still_clears_the_account_at_attach`.
  A deletion without an ingress op (a plain `ScopeDeleted`) attempts both
  deletes whatever the ledger write and the other
  delete answer, then writes the ledger once more, releasing the lanes whose
  delete landed and keeping the rest owed; that write is also the second
  attempt at marks the first write could not make durable. A deletion
  dequeued while the ledger cannot be loaded revokes permits, attempts both
  deletes, and latches each lane whose delete failed into the ledger at its
  first successful load. While the ledger cannot be loaded, both resume reads
  fail closed, and the change read never answers `SchemaIncompatible` or
  `LedgerUnreadable` for an unreadable ledger: attach and scoped recovery read
  the first as a verdict on the cursor row, and only attach's bootstrap read
  may act on the second.
  When the writer's queue drains at detach, it writes its current ledger once
  more if any purge mark is still owed (loading it first and adopting the
  latch if it never loaded), inside the writer task the exit witness covers,
  so a store that recovered before the detach still receives a mark the
  reset's own writes could not land. Pinned by
  `a_writer_drain_makes_a_refused_deletion_mark_durable`.
  A process exit before any durable invalidation or fallback mark can still
  lose the retirement. A recreated folder whose
  establishment exhausts its bounded reads while the store refuses the settle
  is not stranded: `establish_if_absent` parks a capacity-recheck restart
  that retries it. A change receipt the deleted folder's consumer retained cannot
  write that folder's position back after the settle: a receipt replayed
  into a later attachment writes no position at all (see the writer's
  prior-attachment rule below).
  A ledger written by envelope version 20 owed the backfill lane only; its
  marks are read as owing both lanes, since they were written by a deletion
  that owed both. A version-20 writer could persist a replacement cursor
  under such a mark, so the upgrade can cost that recreated folder one
  re-establishment.
  Not every protocol feeds this stream: IMAP deliberately emits
  no lifecycle events (the stream stays open and yields nothing
  until shutdown). IMAP discovers folders only at open/reopen, and
  mid-session folder mutations surface as
  `WatchEvent::Invalidated` via push IDLE rather than as
  `ScopeLifecycle` events, so a folder that appears after attach is
  invisible to the engine until the next account reopen. True
  NOTIFY-MAILBOXES / LIST-diff lifecycle detection for IMAP is a
  deferred feature, not a bug. The lifecycle reader reloads the
  replacement account whenever the reopen-generation watch changes;
  a naturally-ended or retryable stream reconnects with exponential
  backoff from 30 seconds to 480 seconds. Opening a stream alone does
  not reset the delay; only a `Polled` heartbeat or lifecycle event does.
  Replacement carries the consecutive-failure count and waits its earned
  delay before opening the new stream.
  Retry and reconcile errors record shared throttle holds and wait at
  least the larger of the backoff and provider retry hint. The reader
  rechecks account-wide holds before opening another stream, and both
  shutdown and account replacement interrupt the wait. Authenticated
  requests retain transport ownership of token refresh.
  JMAP forwards read failures, including failures of its expired-history
  snapshot repair; successful expired-history repair stays local because
  its Mailbox position is private to lifecycle. Google commits its baseline
  and pending differences in account state before yielding `Polled`.
  Both providers end on the first failure and let the engine retry.
  A terminal lifecycle error is broadcast once and parks the reader
  until account replacement. Engine directives are handed to the reopen
  channel exactly once per stream failure - only `RestartAccount`, the one
  directive that actually replaces this reader's connection, then waits
  for the generation change. That wait is bounded (30s): a reopen that
  exhausts its budget or queues behind a pause never bumps the
  generation. Every other directive (scope restarts, scope disable,
  schema reset, capability downgrade, operator override) is handled
  without swapping the account, so the reader reconnects on its own
  backoff instead of parking for a signal that is never coming.
  A paused account polls no lifecycle. The reader opens a stream only
  while the boundary reads `Run` (not merely "not `Pause`": a checkpoint
  taken inside a pause writes `CheckpointNow` over `Pause` and restores
  it), and an observed `Pause` drops the open stream, cancelling any poll
  in flight, with no failure recorded; resume opens a fresh one at once.
  An ordinary `Run -> CheckpointNow -> Run` keeps the stream, since a
  reopen polls immediately, so a pause coalesced under a checkpoint latch
  is seen only when the latch restores it and the stream may make
  progress until then. Once a pause is observable the reader pulls
  nothing more: the boundary arm is biased ahead of the stream, because a
  `next()` cannot tell a buffered event from advancing the provider into
  a new request. The cost is that a JMAP page dropped part-way replays on
  resume, repeating deletions already applied. The pause arm sits in the
  pull, not in the apply, so a transition already pulled applies to
  completion; that is the one
  way a `Created` still reaches the reopen listener under a pause, where
  its establishment declines and parks until `Run`. `pause()` does not
  wait for the reader: it holds no activity, publishes no checkpoint, and
  a guard spanning the provider's cadence wait would block quiescence.
  The drop relies on the same tolerance a generation change already
  needs: JMAP commits its position only after yielding a page, so a
  dropped page replays, and Google hands each event over from a queue
  shared with the next reader. An enterprise user who pauses an account
  expects it to stop talking to the server, and resuming needs no resync.
- **Reopen requests** go out through a `ReopenSender`: engine directives as
  `ReopenRequest::Recovery`, lifecycle facts as `ScopeCreated` /
  `ScopeDeleted`. Of the directives, `RestartScope` deletes the in-memory
  and durable cursor before re-establishing and `RestartAccount` routes up
  to the engine's reopen path; capability shifts arrive as
  `RestartAccount`.

Per-scope cancellation tokens live in
`Multiplexer::scope_tokens` so a `ScopeLifecycle::Deleted` stops
the matching poll task without disturbing siblings. Each entry is a
`ScopeToken { generation, token }` and an exiting task retires its
registration by generation match (`retire_scope_token`), never by key.
Removing by key lets a departing task evict a successor's entry: task A
exits while its scope is momentarily absent from the registry
(mid-`restart_scope_admitted`), the 1s scan spawns B under the same key, A's
cleanup deletes B's entry, and the next scan - seeing no token - spawns
C. B and C then poll one scope forever, which is both doubled wire
traffic and two concurrent producers on a lane+scope that the
checkpoint supersession rule in `control.rs` assumes has exactly one.

Terminal parking belongs to `CursorRegistry::RegistryState`, keyed by scope and
bound to the failing `DriveGeneration`. Both polling and push reconciliation
call `CursorRegistry::park_scope_for_drive`; its generation check and park are
atomic with deletion and topology replacement. A late terminal result cannot
park a successor. `scope_is_parked` serves both discovery and reconciliation,
and `with_drive` refuses a parked scope even if it queued for the lease before
the verdict. Parking cancels the scope lifetime token, ending an active drive
and waking a poll task out of cadence or recovery waits. The cursor and
incarnation remain registered. If a replacement wins before the poll can park,
the poll continues only while it owns the live scope. Users expect a terminal
scope to stop repeating its error until a restart or successful reattach,
including after push hints.

Every exiting poll task retires only its own registration. Poll ownership uses
topology generation and scope incarnation, which survive an ordinary public
cursor replacement. A replacement remints the drive token and preserves the
scope lifetime token, terminal park and server-requested wait. A superseded
drive releases its lease and polling and push reconciliation can drive the
replacement. Scope deletion cancels the lifetime token and clears the park
and wait. Re-establishment supplies a new scope incarnation and both tokens.
Topology replacement cancels every old drive token, clears terminal verdicts
and revives the lifetime token of each retained parked scope. Retained scopes
keep their cursor, incarnation and any server-requested wait.
A terminal lifecycle reader broadcasts once and waits for shutdown or an account
generation change, then opens the replacement's lifecycle stream.

Fresh unsupported change cursor envelopes from changes or inventory fusion
are scoped `Internal(AccountContract)` failures with terminal recovery. They
do not request an account-wide schema reset; schema recovery is reserved for
incompatible persisted envelopes. A published `Terminated` outcome reaches
recovery before a concurrently changed pause or stop boundary is honored.

Output is a `broadcast::Sender<MultiplexerEvent>`. The event
carries `{ scope, event: Arc<SyncEvent<Change>>, checkpoint }`.

After publishing any complete stream item, `Pause` returns `Paused` and
drops the activity guard even when that item carried no checkpoint.
`CheckpointNow` still waits for a checkpoint-bearing item because its
request is specifically for a durable cursor boundary.

## Hydration passthrough

A live `Change` carries ids and kinds (object changes, membership
edges, and engine-announced identity generations). A walk page (`InventoryFusion` or
`BackfillRunner`) carries each listed `InventoryEntry` whole as
`Change::Inventory` (see "Inventory entries" below), so memberships,
fingerprint, blob id, thread id and threading headers reach the consumer
without a second metadata fetch. Message content never rides the
broadcast. A consumer that needs more than the entry, or that must
reconcile an entry against state it already holds, calls `get_stream`,
normally with `Projection::Metadata` first and then a fuller projection
as needed.

### Inventory entries

`PagePublisher::publish_inventory` projects each entry a walk page kept
(after `filter_inventory_supersedes`) to `Change::Inventory(entry)`, in
provider order, ahead of the page's projected removals, in the page's one
batch (with its checkpoint, when the page carries one). The caller doors
(`publish_page`, `publish_backfill`, `publish_acknowledgeable`,
`publish_unacked`) refuse a caller-built batch carrying one, as they
refuse a caller-built retirement. Repair alone keeps the id-only
`ObjectChange::Created` (see "Repair" in [coverage.md](coverage.md)). A live
`changes_stream` batch carrying `Change::Inventory` is refused at ingress
as a contract violation, like a provider-authored `MembershipGeneration`:
an entry outside a walk would be a baseline observation no walk vouches
for. A live `Change::Observed` is not refused: it is a comparison hint for
ids the consumer already holds and confers no row, edge or sweep authority
(`reference/types.md`, "Stream vocabulary"), so the live driver forwards it
under the cycle's own fences like an `ObjectChange`.

The entry is an observation at walk time, and the engine makes no
freshness claim about it. This was argued and rejected: a publication
journal under the delivery lock can prove that no batch naming an id was
published between a walk's open and its page's send, but it orders
envelopes, not reads. A consumer that hydrates an id from an earlier
`Updated` after the walk read the same id holds state newer than the
entry, and nothing the engine sees records that; a resumed provider
traversal (Graph `nextLink`) carries no freshness at all. So the contract
is the consumer's:

- For existence the entry means what `Created` means: the id existed when
  the walk read it, and a known id must be tolerated.
- Seeding rows and membership edges directly from entries is sound only
  where the consumer itself tracks the writes that can conflict on those
  keys while the baseline is built - live changes, hydrations, and
  removals that met no row. "The store holds nothing for this scope" is
  not that condition: a live `Destroyed` applied to an absent row leaves
  the store empty, and a later stale entry would then insert a ghost.
- Otherwise the entry is a hydration hint. Where
  `InventoryEntry::differs_from` finds the consumer's stored projection
  equal, the read this hint alone would trigger can be skipped; equality
  proves only that the observations match, not freshness, and never
  clears an invalidation from elsewhere. `fingerprint.flags_hash` is a comparison value, not flag
  state.
- Every edge written from `memberships` honours the membership's
  installed identity generation, like every other edge write.
- Fields a provider leaves empty are absent observations, never a
  clearing of a known value (IMAP inventory, for example, fetches no
  `References`). Which fields are immutable for a given id is a provider
  property, not a property of this type.
- An id named both as an entry and as a removal on one page carries no
  ordering between the two: the layout (entries first) is not evidence
  that the removal is newer.
The `Account` handle that can do so lives behind `slot.current`
(`ArcSwap<Arc<dyn Account>>`) and is otherwise private, so `SyncEngine`
exposes a read-only passthrough cluster as the consumer's single door
to hydration:

- `get_stream(account, ids, projection)` -> `Account::get_stream`. The
  primary entry: streams `ItemOutcome<HydratedObject>` for a stream of
  ids at a chosen `Projection`.
- `message_hydrate(account, id, projection)` -> `Account::message_hydrate`.
  One parsed `Message` at a `HydrationProjection`.
- `thread_hydrate(account, thread)` -> `Account::thread_hydrate`.
- `open_raw_rfc822(account, id)` -> `Account::open_raw_rfc822`. Verbatim
  server-assembled MIME octets.
- `open_blob(account, handle)` / `open_blob_range(account, handle, range)`
  -> the matching `Account` blob openers.

Forwarding has these properties:

- **Always-live handle.** Every method resolves through the private
  `live_account` helper, i.e. `ArcSwap::load_full`, so a hydrate issued
  after a `RestartAccount` reopen runs against the freshly-installed
  connection, never a stale snapshot the consumer cached. This is the
  same discipline the spawned workers follow on their hot paths. The
  forwarded methods return `'static` streams / futures that capture
  their own internal `Arc` clones, so they outlive the short-lived
  handle resolved per call; an unattached account yields
  `Error::AccountNotAttached` up front.
- **Explicit forwarded surface.** The hydration cluster is read-only,
  but sibling direct passthroughs also expose writes, including
  `send_message`, `container_delete`, `contact_delete`, `filter_create`,
  `set_starred`, `move_thread` and `delete_thread`. Forwarding individual
  methods keeps handle resolution engine-owned; it does not make the
  mutation pipeline a chokepoint for every write. Cursor and push
  driving stay engine-owned.

These consumer-driven calls, including the direct write passthroughs
below, do not pass through the `Scheduler` / `BudgetGate`, honour engine
pause, or consult or record engine throttle holds. A rate-limit error
returned by a direct call therefore does not install a hold for engine
polling. These calls use the live protocol client and its own transport
controls; those controls do not provide engine admission or coordinate
the engine's throttle state. A directly returned `RestartScope` also queues
best-effort recovery against the scope observed on receipt. The caller
still receives its original error, and a cursor replaced before dispatch
keeps its own position.

Alongside the read-only hydration cluster, the engine forwards sibling
**direct passthrough** clusters that resolve through the same
`live_account` discipline and forward 1:1 to the matching `Account`
method, inventing no new semantics: object-level mutation conveniences,
compose / draft, container read + CRUD, the **contact** cluster
(`address_books_list`, `contacts_list`, `contact_get`, `contact_create`,
`contact_update`, `contact_delete`, `directory_search`,
`directory_groups_list`, `directory_group_expand`), the
**server-filter** cluster (`filters_list`, `filter_create`,
`filter_update`, `filter_delete`, `filter_validate`) - whose supported
model a consumer reads off `capabilities().filter_rule_shape` and
`capabilities().pim_methods` before dispatching - and the **settings**
cluster (`identities_list`, `identity_update`, `vacation_get`,
`vacation_set`, `quota_get`), whose per-method support a consumer reads
off `capabilities().pim_methods`. Each mirrors the
`Account` trait's argument shapes but takes `account_id: &AccountId` and
returns the engine `Error` (the trait's `AccountError` folds in through
`?`); an unattached account yields `Error::AccountNotAttached` up front.
These are single-op conveniences and reads, so - like the container /
compose clusters - they deliberately bypass the idempotency / read-back /
recovery pipeline that guards the volume mutations.

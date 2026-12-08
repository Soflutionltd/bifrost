# Cursors, streams and durable codecs

This page covers the vocabulary an account and the sync engine exchange
about change state: cursor and membership scopes, change cursors and their
envelope, the `SyncEvent` stream, inventory ranges and completeness claims,
validated windows, and the storage codecs that own persisted tags. The
engine's side of these contracts is in `reference/sync.md` and its pages.

## Cursor scopes and memberships

`CursorScope` answers where change state advances:

- **Gmail**: `Account`
- **JMAP**: commonly `Type(ObjectType)` or `Query(QueryId)`
- **IMAP**: `Folder(FolderId)`
- **Graph and DAV collections**: `FolderType { folder, ty }`

`MembershipScope` answers where an object belongs: `Folder`, `Mailbox`,
`Label`, `Query` or `Owner(PrincipalId)`. The two enums must not be
collapsed: one account-wide cursor can cover many memberships, and one
object can have several memberships.

`MailboxId` identifies a native mail container. `PrincipalId` identifies its
owner or send-as route; `Container::owner` and `SendAs` use `PrincipalId`.
These identities stay distinct even when their strings match, because an
enterprise Outlook user opening a share expects its owner to stay separate
from a personal folder with the same server id.

`ErrorScope::Namespace { prefix }` names an unavailable IMAP namespace
prefix; it has no object resource identity.

### Calendar event scopes

`ObjectType::CalendarEvent` is the single calendar-event domain across
Graph, CalDAV, Google and JMAP, including through IMAP calendar composition,
because an enterprise user expects the same calendar to have one sync
identity. Storage writes use `CalendarEvent` tag 6. The shared scope decoder
maps both tag 3 (the retired `Event` spelling) and tag 6 to `CalendarEvent`;
tag 3 is never written and must never be reassigned. This applies to type
and folder-type scopes in change cursor envelopes, backfill envelopes,
ledger coverage domains, error scopes and engine ledger scope lists, and
needs no envelope version change, since the decoder accepts either tag
directly.

The in-memory checkpoint store keys by decoded `CursorScope` (and partition
for backfill), so both spellings become the same key. A downstream durable
store that indexes raw encoded scope bytes must decode and canonicalize its
keys, or look up both encodings, before accessing rows by tag 6; decoding a
row alone cannot migrate an external index. If both spellings were stored,
reconcile the checkpoints and coverage debt rather than silently overwriting
one row with the other.

### Scope topology

`cursor::ScopeShapes` and `CursorScope::{covers, removal_projection}` own
the membership topology exhaustively in this crate:

- `ScopeShapes::scopes_for` generates only advertised per-membership shapes
  that cover the membership.
- `MembershipScope::folder_id` is the explicit native Mailbox-to-Folder
  bridge; `canonical` supplies container index keys; `same_container`
  supplies the identity comparison for readback and removal consumers.
- Mailbox memberships admit Email, Mailbox and Thread types; labels admit
  Email and Thread. Folder and query memberships have no object type, so a
  type-wide cursor conservatively covers them.
- Removal projections destroy objects for account and type scopes and
  remove canonical Folder and Query memberships for narrow scopes. Compare a
  canonical Folder removal with native mailbox membership using
  `same_container`.

Owners never cross the folder bridge or generate lifecycle folder cursors.
They are annotations covered generically by account-wide cursors only; a
narrow owner hint needs provider knowledge and otherwise uses the engine's
unknown-membership fallback. No owner is inferred from an opaque folder
string. A type cursor cannot claim an owner: JMAP's primary `Type(Email)`
and foreign-account folders coexist, and linking a foreign owner to the
primary cursor would miss its changes.

### Change cursors

`ChangeCursor` combines a scope, protocol-tagged opaque server state, an
optional progress marker and an outer envelope version. The outer version is
`CHANGE_CURSOR_ENVELOPE_VERSION`. `validate_envelope` is the gate the engine
applies before dispatching a stored cursor to a protocol account, and it is
a strict equality check, never a range; `ChangeCursorEnvelopeMismatch`
reports `expected` and `found`. A `ChangeCursor` a protocol crate receives is
therefore always at the layout that crate compiles against.

Migration of an older persisted layout belongs to `wire::cursor`'s envelope
decoder, exposed through `bifrost-sync`'s storage API, which stamps the
current version on the way out. Direct account consumers can call
`bifrost_types::wire::cursor` without the engine. Store the whole
`Checkpoint::Change` envelope with the owning account and scope, alongside
the durable changes it acknowledges; the codec docs describe how to resume
and when to re-establish the scope.

`OpaqueChangeState::envelope_version` is a `PayloadVersion`, while the outer
change cursor and backfill checkpoint use `TraitEnvelopeVersion`. Their
private representations prevent substituting one version axis for another.
Change and backfill share their outer storage layout and version axis.
`OpaqueChangeState::open` validates the expected protocol and exact payload
version before a protocol decoder reads bytes. `CursorDecodeFault::builder`
owns the recovery policy described in `reference/error-model.md`; providers
supply only fault identity, operation, scope and diagnostic decoration.

The engine calls `Account::establish_initial_cursor` when a scope needs a
cursor before streaming changes. Providers must support repeated calls for
the same account and scope, including cursorless reattach, establishment
retries and scoped restarts. Usable state captured at account open can serve
as the delta origin. `CursorEstablishment` is either `Ready(ChangeCursor)` or
`EstablishViaInventory`, in which case the terminal inventory `Done` event
has the new change checkpoint.

## Stream vocabulary

`SyncEvent<T>` is the common stream protocol:

- `Batch(Batch<T>)`
- `Progress`
- `Warning`
- `Done(Option<Checkpoint>)`
- `Terminated(AccountError)`

A batch has items, page-boundary metadata, wire observations and an
optional checkpoint. The item set and checkpoint are one consumer
transaction: a checkpoint must not be persisted unless the matching items
were. `PageBoundary::Partial` with a checkpoint is the one combination that
cannot describe such a transaction, and `try_new` and `validate_boundary`
name it on both `Batch` and `InventoryBatch`
(`BatchBoundaryError::PartialCarriesCheckpoint`).

`try_new` is a convenience, not a gate. `Batch`'s fields stay public, because
every protocol crate constructs one literally and privatizing them would
remove published fields, so an implementor can always
build the invalid shape. `bifrost-sync` enforces the invariant instead: it
validates every batch and inventory completion at the account boundary and,
on a violation, terminates the scope with a classified
`Internal(AccountContract)` whose recovery is `InternalFailure`. The
`Account` implementation minted the shape, so the provider is not blamed.
The class is terminal, so the engine publishes `SyncEvent::Terminated`
rather than re-polling the unchanged cursor forever; a guard that only
refused the batch would leave a silent non-progressing scope.

`InventoryBatch::removed` names objects removed from the inventory scope.
Entries, removals and the accepted checkpoint form one consumer transaction.
Folder and query removals remove membership; account and type removals
destroy the object. The constructor and `lift_complete_walk` initialize this
lane empty, and providers with inventory tombstones fill it explicitly.
`ObjectChangeKind::Updated` is an upsert for both known and unknown ids;
`Created` is an optional precision hint.

### Observations

`Change::Observed(Observation)` is a provider's read of one object (`id` and
`fingerprint`) yielded by `changes_stream` beside the cycle's changes. It is
a hint, not a change: no row creation, no edge write, no destroy
cancellation, no rebaseline sweep entry, and an id the consumer does not
hold is ignored. It exists for value-compare change detection, where a state
that moved and moved back compares equal to the provider's baseline while
the consumer still shows the intermediate state. The EWS public-folder scan
emits it, because an Outlook user expects the read state they see to match
the server's.

The consumer compares the fingerprint with the one on the hydration result
it last applied for the id, and re-reads on any difference. A held state
without a fingerprint, or whose displayed flags a `FlagsOnly` result or the
consumer's own write changed since, counts as unknown. The comparison is at
the apply boundary, so a read of the id still in flight is compared when it
completes, and a consumer persisting the cycle's checkpoint finishes or
persists the outstanding re-reads with it. The engine forwards the
observation on the live path like an `ObjectChange`; the caller-built
delivery doors do not refuse it, since it has no authority.

### Page checkpoints

An inventory page or completion has a `PageCheckpoint` rather than an
`Option<Checkpoint>`: `None`, `Advance(checkpoint)` or
`Withheld(Option<..>)`. The variant is a function of the coverage beside it,
`Withheld` exactly when that coverage holds a checkpoint barrier, so a
barrier page cannot be read as an ordinary advancing one. An `Option` could
not tell "no checkpoint" from "a checkpoint the barrier forbids".
`PageCheckpoint::new`, `InventoryBatch::try_new` and
`InventoryCompletion::new` derive the variant. A literal that disagrees is
`BatchBoundaryError::CheckpointDisagreesWithCoverage` from
`InventoryBatch::validate_boundary` or `InventoryCompletion::validate`. The
only way to take a position is `accepted(barriers_waived)`, which makes the
caller state whether an operator waived the barriers; `offered()` ignores
the barrier and is for diagnostics only.

### Lifecycle and engine-owned vocabulary

`ScopeLifecycleEvent` has created, renamed and deleted membership events,
`Polled` after a fully successful poll and state commit, or a structured
termination. Providers own successful poll cadence and end on their first
failure. Engine reconnect backoff resets only on `Polled` or a lifecycle
change, and keeps its count across account replacement.

Consumer controls and injected push ingress belong to `bifrost-sync`, which
exports `Control`, `DurableCheckpointSet`, `InvalidationSink`, `SinkPush`,
`WatchEvent`, `AccountControl` and `PauseReason`, with no re-exports here.
`Checkpoint`, `Partition`, `Priority`, `InvalidationHint`, `HintPayload` and
`PushSource` stay shared protocol and transport vocabulary in
`bifrost-types`; protocol push sessions yield `PushSessionEvent`.

### Inventory ranges and completeness

Every range in `InventoryPartition` and `CoverageCoordinate` is half-open,
`[from, to)`, `Uid` included: one enum with two conventions would be an
off-by-one trap for every implementor. UID endpoints are `u64` so that an
exclusive end of `u32::MAX + 1` is representable; UID values stay `u32`.

A completeness claim always names its extent. `InventoryCompletion::complete`
and `InventoryCoverageReport::complete` take a `CoverageDomain`, not a
`CursorScope`, and there is no scope-only shortcut anywhere in the crate: a
partition walk passing `CoverageDomain::full(scope)` would discharge the
coverage debt for the whole scope after enumerating one window of it.
`unsupported_inventory_stream` emits only `Terminated`, because a refusal
proves nothing and claims nothing. `CoverageOutcome::Degraded` has
`NonEmptyInventoryObligations`, so an empty ledger is represented only as
`Complete`; `InventoryCoverageReport::degraded` goes through the same rule.

An `InventoryCompletion` also declares whether the enumeration continues
past its partition: `PartitionEnd::Exhausted` or `MoreBeyond`. An open-ended
page walk stops on the declaration, never on an entry count, so a short or
empty window says nothing by itself. A whole-scope walk is `Exhausted` by
definition. `lift_complete_walk`, for producers whose `SyncEvent` stream
cannot declare, is the one place that infers it: `Exhausted` for a
whole-scope domain, and for a partition domain exactly when the stream
yielded no entry.

`Fingerprint::flags_hash` is produced by `canonical_flags_hash` and nothing
else. Producers with no flag set pass an empty iterator (the empty set has a
defined, non-zero hash) rather than hard-coding `0`; producers of objects
with tracked state but no flags encode that state as `key=value`
pseudo-flags. The value is comparable within one provider and object
namespace only.

An inventory representation is changed when any field of `InventoryEntry`
differs: id, membership set, blob id, fingerprint, thread id, message id,
references or in-reply-to. `InventoryEntry::differs_from` is the canonical
comparison, and its exhaustive destructuring forces a decision for every new
field. Membership order and duplicate memberships do not change the set.
Size lives only in `Fingerprint::size`; Graph leaves it absent. Comparing
`Fingerprint` alone is insufficient, because JMAP mailbox membership can
change without keyword state changing.

Consumers receive entries as `Change::Inventory` on the engine's walk pages.
The variant is engine-only (a provider's `changes_stream` never yields it)
and is an observation at walk time with no freshness claim;
`reference/sync/stream.md` ("Inventory entries") states what a consumer may
do with it.

## Validated windows and account policy values

`TimeWindow`, `UidWindow` and `PageWindow` have private endpoints and
fallible `new` constructors enforcing `from <= to`. Every window is
half-open; missing time bounds are unbounded, and equal endpoints form an
empty window. UID endpoints are `u64` to represent `u32::MAX + 1` and reject
larger ends.

A UID window has its epoch as the pair (`ImapMessageView`, UIDVALIDITY):
RFC 6855 section 7 lets two IMAP message views show different message sets
under one UIDVALIDITY, so `UidWindow::same_epoch` compares both and is the
only UID comparison coverage uses. The view is mandatory on a window. The
codec spellings are:

| Form | Encoding |
|---|---|
| Viewed UID coverage | ledger coordinate tag 5, from ledger version 33 (`wire::ledger::VIEWED_UID_RANGE_VERSION`) |
| UID coverage stored without a view | tag 2, decodes as `CoverageCoordinate::LegacyUidRange` |
| UID checkpoint key | `uid:v{view code}:{uid_validity}:{from}:{to}` |
| Unviewed UID key `uid:E:F:T` (such as `uid:7:1:501`) | decodes as `InventoryKey::Opaque` |

`LegacyUidRange` holds a validated `LegacyUidWindow`, so the encoder never
writes bounds the decoder refuses. Only a `Full` domain covers it, and it
covers nothing. `InventoryPartition` and `CoverageCoordinate` use these same
windows. `CoverageDomain::for_partition` copies the window and never takes
an unrelated epoch or a non-UID sentinel. `InventoryPartitioning` describes
planning hints, not requested windows: an inclusive maximum UID stays `u32`,
with its epoch, and page totals and page sizes stay counts.

`InventoryPartition::durable_key` owns checkpoint identity beside the enum.
Its exhaustive match forces every new partition variant to choose a durable
encoding instead of colliding on an external consumer's fallback key. The
`full`, `time:F:T`, viewed `uid:` and `page:F:T` spellings are stable, and
omitted time bounds encode as empty fields. `wire::partition::InventoryKey`
owns inventory key encoding and decoding, and `durable_key` maps each
partition into that codec. In bifrost-sync,
`backfill/marker.rs::BackfillKey` delegates inventory grammar to this codec
and owns completion keys and their legacy proof rules. Both codecs keep
unknown stored keys as opaque bytes.

`SnapshotIdentity` keeps value `Eq` for durable-record round trips and
record deduplication. It is not a coverage proof: only `same_snapshot_as`
compares provider snapshots, and it refuses two unstable observations.
Making value equality non-reflexive would violate the derived record `Eq`
contract.

`ByteRange` describes `[start, start + length)`, or an unbounded tail when
length is absent. HTTP adapters translate it to an inclusive last byte and
check arithmetic overflow.

`BandwidthCap` is a positive byte rate backed by `NonZeroU64`. Account and
control setters take `Option<BandwidthCap>`, where `None` is unlimited. Zero
is rejected by construction rather than selecting a 1 B/s trickle. Net
budget adapters extract its numeric rate when applying account policy; the
cap's enforcement is in `reference/net/admission.md` ("Bandwidth cap").

## Durable evidence and tag ownership

`AccountError::diagnostics` borrows the complete `DiagnosticInfo`, including
support-only text, so apply consent policy before exporting it. The sync
ledger clones it into its `ErrorDigest`, without reconstructing causes or
recovery advice on load.

The storage codecs are split by owner:

- **`wire::cursor`**: the cursor envelope, scope and object and protocol
  tag codecs, including checkpoint dispatch and the outer-version migration
  boundary.
- **`wire::ledger`**: the versioned error kind, error scope, operation,
  provider, protocol, resource, diagnostic, coverage-domain and
  repair-target codecs.
- **`wire::Reader` and the length-prefixed primitives**: compose these
  codecs without a dependency on the engine.

Every shared vocabulary encoder matches exhaustively in this crate,
including nested error kinds and diagnostic visibility, so a new variant
needs an explicit storage representation at compile time rather than a
runtime panic in a consumer store. `AccountOperation::ledger_tag`,
`ObjectType::cursor_tag` and `ProtocolKind::cursor_tag` are the exhaustive
tag projections. `wire::DecodeError` distinguishes incompatible schemas from
malformed bytes, and sync maps those to its schema recovery and
malformed-storage errors. Reserved cursor tags take schema recovery.

Preserve existing bytes and append new tags. Cursor changes update the
shared outer envelope version and migration window. Ledger vocabulary
changes keep the decode gates of earlier versions and advance
`wire::ledger::VOCABULARY_VERSION` beyond the current enclosing sync ledger
version; sync asserts its version is at least that value. Engine-owned
ledger layout and migrations stay in sync.

A tag is gated at the first version that could write it, which can predate
the vocabulary version that advertises it:

- `AccountOperation::ScheduledSendsList` (tag 83) decodes from sync ledger
  version 23 (`SCHEDULED_SENDS_LIST_OPERATION_VERSION`), although vocabulary
  version 28 advertises it. Operation tags below 83 decode at every version.
- A tag sync reads under its envelope version is gated at the sync version
  that first wrote it, not an earlier vocabulary number: coverage coordinate
  tag 5 is gated at 33, so a sync row of version 29 to 32 holding it reads as
  corrupt.
- Request subkind tags 2 and 3 (`PayloadTooLarge`, `PreconditionFailed`)
  were appended by vocabulary version 14 and are refused before it.

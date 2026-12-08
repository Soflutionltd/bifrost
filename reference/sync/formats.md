# Cursor, ledger and token wire formats

The cursor envelope, the ledger envelope, version axes, acknowledgement token
versions, and reason tags. What an acknowledgement is allowed to advance is in
[stream.md](stream.md).

## Cursor envelope

`OpaqueChangeState` has `protocol`, `envelope_version`, and `bytes`.
`decode_envelope` returns `Error::SchemaIncompatible` for a header version
outside `[MIN_MIGRATABLE, ENGINE_VERSION]` in either direction, and otherwise a
decoded `Checkpoint::Change` or `Checkpoint::Backfill`. Both directions share
one classification because both describe a durable row this revision cannot
read, and `SchemaIncompatible` is the only signal the healing paths key on. An
over-version row classified as `Error::Other` would instead fail establishment
three times, broadcast `Terminated`, and stay on disk for the next attach to
trip over.

The codec lives in `bifrost_types::wire::cursor`, including checkpoint
dispatch, scope and tag codecs, and migration. Sync re-exports the encoding API
and maps shared decode errors to its `Error` contract. Every shared enum
encoder matches exhaustively in its owning crate, so a new checkpoint or scope
variant needs an explicit representation at compile time. The reserved tag
`0xFF`, written by an older engine revision, still decodes to
`Error::SchemaIncompatible` so those rows heal. Every encoded length is checked
against `u32::MAX`: an impossible larger field panics at encode rather than
writing a truncated prefix.

### Unreadable rows

An unreadable row is classified where it is found:

- **At attach**: attach first inspects the raw row of every discovered scope
  for its schema verdict alone, before any classified read can settle a purge
  that deletes it, then pre-reads every scope before establishing any. An
  unreadable envelope or failed outer validation clears every checkpoint row
  of the account, undiscovered scopes included, and atomically records an
  account rebaseline demand beside the existing coverage debt. Every scope
  then establishes fresh.
- **At runtime**: `run_establish` translates an unreadable row into an
  `AccountError` with `Engine(SchemaIncompatible)`, and live per-scope
  recovery routes it to the account clear at once rather than retrying the
  row. A lifecycle `Created` restart reads and classifies a preexisting row
  before deleting it, including a scope absent from discovery at attach.
- **At replacement attach**: the row is rejected and left untouched. The
  candidate can abort while the installed account stays live, and rollback
  cannot restore acknowledgements persisted meanwhile, so its rollback may
  delete only rows that attempt created. A consumer-driven reattach returns
  the failure; automatic account restart applies its reopen retry budget.

Corruption and downgrade take the same account-wide path because the signal
cannot prove the provenance of retained ids. A per-scope reset is refused for
the same reason: an unreadable row has no evidence of its blast radius, and
with no compatibility owed across builds a full re-sync is an accepted cost.
Enterprise users expect every id affected by a schema change to be reminted,
rather than losing one folder's evidence. A fresh establishment that still
reports schema incompatibility after the clear terminates visibly instead of
resetting the account forever. These are engine `Error` variants, not
`RecoveryClass` variants.

Before the cursor pre-read, attach loads the ledger. A row the store read but
cannot decode (`Error::LedgerUnreadable`: `TooOld`, `TooNew` or `Corrupt`) is
discarded: attach clears every checkpoint row of the account and writes a
ledger holding only the account rebaseline demand, which tracks the consumer
projection owed after the clear. Refusing the row would fail every attach of
the account forever. Open debt, operator waivers and blocks, discharge audits
and retry budgets are lost, logged at error level. Any other ledger load
error, or a failed clear, fails attach and closes the opened account.

A prior attachment's change receipt acknowledged after the discard (through
`attach_resuming`, which adopts nothing from the cleared rows, or
`SyncEngine::ack`) on a lineage-free scope still imports its debt as
`Automatic` and unresolved: the decision went with the ledger, and the re-walk
reopens the same key anyway. The import is kept because the receipt can be the
only record of a gap the re-walk cannot reconstruct. Its cost is debt the
re-walk never raises (an object deleted since), which costs a repair.

### Account clear ordering

The serial supervisor receives directives while a dispatch awaits and stamps
each receipt with the current completed-reset count. A staging queue bounded
by the reopen channel's capacity keeps FIFO order. A failure received after a
clear commits gets the new count even while that dispatch is still
re-establishing scopes. The lifecycle reader captures the count when it
observes a termination, and its slot inbox coalesces pending notices with the
same directive, account generation and reset count. So a clear that commits
before dequeue covers earlier notices, another fault after a clear can request
fresh recovery, and a user keeps their newly rebuilt view when a queued fault
predates it. A schema directive already covered by a committed clear only
establishes its still-owed, still-absent scopes. Generation and lifecycle
checks still reject requests for replaced accounts or deleted scopes, and
per-scope reset fences refuse change receipts minted by other attachments,
including foreign ids above this process's numeric watermark.

An account clear moves every scope's fence, so every earlier backfill discard
request would be refused by its stamp, and teardown cannot use an old request
to delete the new walk's rows. Teardown takes the requests outstanding after
each pass instead:

- **After pass 1**: they become backfill purge marks on the live ledger before
  the clear's staged ledger. A committed clear forgets them with the rows; a
  failed one keeps them and its failure-path write makes them durable, so the
  rows past each lost page are never resumed.
- **After pass 2**: they are dropped after a committed clear (their rows are
  gone and nothing could have recreated them in that writer turn) and owe a
  mark after a failed one.

A request recorded after the takes is current and stays outstanding.

### Outer and inner versions

`ChangeCursor` has its own `envelope_version`, separate from
`OpaqueChangeState.envelope_version`. The outer version is owned by
`bifrost-types` through `CHANGE_CURSOR_ENVELOPE_VERSION`; every producer stamps
that constant, the persisted change envelope records it, and the engine calls
`ChangeCursor::validate_envelope` before protocol dispatch. The inner version
is protocol-owned and stays inside the payload, where a bump invalidates only
that protocol's bytes.

`validate_envelope` is a strict equality gate, and the decoder is the single
migration boundary that makes that safe. `decode_envelope` accepts the whole
`[MIN_MIGRATABLE, ENGINE_VERSION]` window, but a `Checkpoint::Change` it
returns has already been through `migrate_change_cursor` and stamped current.
Every cursor in the engine's hands is therefore at the current layout, and the
codec is the only code that knows a historical one; a protocol crate never
receives a cursor shape it has no code for. The window and the gate must
agree: a row that decoded and then failed validation would be discarded as
`SchemaIncompatible`, a full resync per account. A test loops the window
constants (not a literal) to check every accepted version validates. Bumping
`ENGINE_VERSION` means adding the per-version fixup in `migrate_change_cursor`
and a real byte fixture for the outgoing layout, because the window loop
patches the header over current-layout bytes and cannot prove a fixup reads an
old payload.

Validation runs at every seam where an account-authored cursor enters the
engine: the attach path, `run_establish`, `persist_ack_request`,
`drive_changes_stream`, the inventory fusion checkpoints and
`fuse_inventory_done`. A mismatch maps to classified schema recovery
(`Error::SchemaIncompatible` or `recovery::cursor_decode_failure`), never a
silent drop. `CursorRegistry::put` has only a `debug_assert!`: the condition is
unreachable there, and aborting on a value a third-party `Account` authored
would trade a recoverable resync for an outage. `encode_envelope` panics on an
unsupported outer version, since it refuses to write any row its own decoder
would reject.

### Persistence by a direct Account consumer

Use `bifrost_types::wire::cursor::encode_envelope` with
`Checkpoint::Change(cursor)` and store the complete byte envelope under the
owning account and cursor scope. Persist the new cursor atomically with the
changes it acknowledges so a restart cannot skip changes the application did
not apply. On resume, call `decode_envelope`, check that it returned
`Checkpoint::Change` for the expected scope, and pass the cursor to
`Account::changes_stream` on the same account.

Decode migrates supported historical outer layouts to the current
`TraitEnvelopeVersion`; re-encode that cursor on the next durable write. The
account still owns and validates the opaque payload version. If the envelope is
malformed or schema-incompatible, or the account rejects the saved state,
re-establish that scope and rebuild its baseline before saving a replacement:
use `establish_initial_cursor` and, when it returns `EstablishViaInventory`,
take the cursor from the terminal inventory checkpoint. A user should never
lose updates after a restart or an upgrade.

## Ledger envelope

`encode_ledger` / `decode_ledger` in `cursor/ledger_envelope.rs` serialize the
ledger half of `apply_transition`, so a persistent backend can store both
things the atomicity contract is about. They follow the cursor envelope's
conventions: same header shape, same little-endian length-prefixed primitives,
a readable window `[MIN_MIGRATABLE_LEDGER, LEDGER_ENVELOPE_VERSION]`, and a
panic allowed in encode only. `decode_ledger` is the single migration boundary:
a version inside the window goes through `migrate_ledger`, so what comes out is
current-shaped ledger state.

Every refusal of the public `decode_ledger` is
`Error::LedgerUnreadable(LedgerFault)`: `TooOld` / `TooNew` outside the window,
`Corrupt` for framing, tags and validation. Corrupt includes a walk generation
past the issuable range (half of `u64`), which would otherwise panic the first
walk after proof order is restored. Inside the codec the same cases are
`Error::SchemaIncompatible` and `Error::Other`. A store returns
`LedgerUnreadable` from `get_ledger` only for a row it read completely, and
attach discards on it (see [Unreadable rows](#unreadable-rows)). An
acknowledgement token's nested reports decode through the codec's own split,
so a token never answers `LedgerUnreadable`.

### Ledger versions

The codec lists each readable version's change beside
`LEDGER_ENVELOPE_VERSION`. A new tag in any vocabulary the ledger encodes is a
version bump, because an older decoder would refuse it. A row of a version
older than a tag's introduction that carries the tag is corrupt, since no
writer of that version produced one. A version with no layout change leaves
older rows readable as they are. Version 3 is the floor because it moved retry
budgets into their own lineage table, and budgets cannot be synthesized from
the older per-entry counters, which disagreed for a split lineage.

| Version | Change | Older rows decode as |
|---|---|---|
| 4 | `Internal` account error kind | unchanged |
| 5 | Event error resource and scope | unchanged |
| 6 | `DirectoryGateway { url }` scope (tag 10) | unchanged |
| 7 | Submission, CloudFile, UploadSession scopes (tags 11-13) | unchanged |
| 8 | `ControlWaitEnded` kind (tag 11) | unchanged |
| 9 | Google provider (tag 6); GoogleCalendar, GooglePeople, GoogleDrive protocols (tags 10-12) | unchanged |
| 10 | `AccountClosed` kind (tag 12) | unchanged |
| 11 | `Namespace { prefix }` scope (tag 14) | unchanged |
| 12 | drops the mirrored attempt counter after policy tag 0; barriers encode `Undecided` | old counters consumed: an open automatic entry's count must equal its lineage row, else corrupt; barrier counters discarded |
| 13 | Owner scope (tag 15, `PrincipalId`) | historical Mailbox tag 2 stays a container; ambiguous ids are never guessed into owners |
| 14 | PayloadTooLarge, PreconditionFailed request subkinds (tags 2, 3 under kind 6) | unchanged |
| 15 | optional trailing `UnsupportedReason` table | reasons unknown |
| 16 | `Protocol::ManageSieve` (tag 13) | unchanged |
| 17 | `ErrorScope::Recipient` (tag 16) | unchanged |
| 18 | ProxyAuthentication transport subtag (3) | unchanged |
| 19 | Filter scope (tag 17, `ServerFilterId`) | unchanged |
| 20 | table of scopes owed a backfill-lane deletion purge | empty |
| 21 | change-lane purge table | a version-20 row's backfill marks also owe the change lane |
| 22 | per-entry sighting list and generation high-water; entry reasons keyed by entry and sighting (barrier reasons keep their record form) | one sighting at the stored stamp |
| 23 | `IdentityListingTooLarge` reason (tag 19) | unchanged |
| 24 | per-lane retirement-op tables | empty |
| 25 | rebaseline demand table and repaired children | no demands |
| 26 | staged rebaseline undo table | no undo records |
| 27 | `DeliveryGap` rebaseline reason (tag 6) | unchanged |
| 28 | shared vocabulary version 28 (`ScheduledSendsList`, operation tag 83); no layout change | tag 83 decodes from version 23 |
| 29 | topology listing history | empty |
| 30 | live exposure scope table | no armed scopes |
| 31 | `InventorySighting` rebaseline reason | unchanged |
| 32 | directive restart intent table | empty |
| 33 | shared vocabulary version 33 (IMAP UID coverage with its message view, coordinate tag 5) | tag 2 decodes as `LegacyUidRange` with unknown view. Legacy UID proofs cannot discharge debt, and only a full walk can discharge legacy UID coverage debt. |
| 34 | sighting identities: per observation after its error, and the entry's repaired history after its first sighting | none, so each sighting reads as fresh evidence to a later copy |

The payload sections follow the proofs in this order: discharge audits,
lineage budgets, the backfill then change purge tables, the backfill then
change retirement-op tables, rebaseline demands, repaired children, staged
undo records, topology listings, live exposure scopes, directive restart
intents (a count, then length-prefixed scopes), and last the optional reason
table. Each is a `u32` count and that many rows, and the payload must be
consumed exactly.

Notes the table cannot hold:

- **Version 12**: policy tags 1 and 2, waiver strings and signed Unix seconds
  are unchanged. Discharged entries' historical counters stay unchecked. The
  lineage table is kept verbatim, so migration cannot reset a budget.
- **Version 15**: the reason table is canonical only when nonempty. Writers
  omit it when no encodable reason is present, and decoders refuse an explicit
  zero count; no earlier encoder wrote one.
- **Version 21**: a version-20 mark was written by a deletion that owed both
  lanes. A version-20 writer could persist a replacement cursor under such a
  mark, so the upgrade can cost that recreated folder one re-establishment.
- **Version 22**: sightings an older binary had already rebound over are not
  in the row to recover (see "One entry, many sightings" in
  [coverage.md](coverage.md)).
- **Version 23 and later reason tags**: the decoder accepts a reason tag only
  from the version that introduced it.
- **Version 24**: each op records the scope, the original attachment epoch and
  operation sequence. A bare purge settlement, lineage begin or account clear
  does not discharge it; only a successful replay of the same or a later op
  for that lane does. The direct backfill writer replays owed ops before
  accepting a write, then returns `Superseded` so the caller reads fresh
  authority; a replay that already landed leaves the replacement's progress
  intact.
- **Version 25**: each demand has a random identity, an account or scope
  target, a reason, and for a child of the account demand the `NamespaceId`
  its discovery bound the scope to. A repeated identity or target, or a
  repaired child that is also an outstanding demand, is corrupt.
- **Version 26**: each undo record has the attempt UUID, scope, staged demand
  UUID and a prior of no demand, a complete demand, or a repaired child's
  namespace.
- **Version 28**: tag 83 shipped while the ledger was at version 23 and the
  public API could already write it, so it decodes from version 23
  (`wire::ledger::SCHEDULED_SENDS_LIST_OPERATION_VERSION`). A floor of 28
  would read such a row as corrupt, and attach clears a corrupt ledger with
  every checkpoint of the account.
- **Versions 30 and 32**: duplicate scopes are corrupt.
- **Version 34**: each list is a `u32` count then 16-byte report origins with
  `u32` ordinals, at most `SIGHTING_HISTORY_CAP` long. A list above the cap,
  one identity listed twice, or two observations of one entry sharing one is
  corrupt. Acknowledgement tokens nest per-report ledger rows, so tokens carry
  identities with no token version change; an older binary refuses the
  nested row as too new, as it does any (see
  "Sighting identity" in [coverage.md](coverage.md)).

The cursor envelope needed no bump for qualified DAV collections: its
`FolderType` encoding already represents them. `bifrost_types::wire::ledger`
owns the shared vocabulary codecs (error kinds and scopes, operations,
providers, protocols, resources, diagnostics, coverage domains and repair
targets), keeps every historical minimum-version check, and has no fallback
panic in any encoder. A future shared tag advances
`wire::ledger::VOCABULARY_VERSION` beyond the ledger version, and a
compile-time assertion makes sync adopt it.

### Ledger contents and validation

The encoded form holds everything a restart must not forget:

- **Entry and barrier maps**
- **Retained proof set**: coverage discharges by union, so a proof dropped on
  restart turns debt two later windows jointly cover into debt neither covers
  alone. Proof retention is not a cache.
- **Per-scope discharge audit** (scope, `count`, a 32-byte `root`,
  `latest_generation`): dropping it would reset an account's discharged count
  to zero and make its root uncheckable.
- **Lineage budgets**: without them a restart resets every retry budget.

The audit and budget tables are appended to the payload, so the header keeps
one shape. A `BarrierIncident::resume_from` nests a whole cursor envelope
through `encode_envelope`, so the two codecs compose instead of drifting.

Decode validates and never heals. These are corrupt: a duplicated entry,
barrier or lineage key; trailing bytes; a lineage that is not flat (a parent
naming itself, or an entry that has a parent); an entry whose lineage has no
budget row; a budget row with no retained member; an open `Automatic` entry in
an exhausted lineage; a legacy open retry counter disagreeing with its row;
unknown tags, duplicate reason records, missing referenced records, and reasons
attached to non-Unsupported kinds. Repairing any of these means choosing which
half of a contradiction to believe, and a guessed budget is the silent reset
budgets exist to stop. A parent naming an absent key is legal: its root was
compacted.

`DebtLedger::from_parts` and the codec's demand-table insertion are
crate-private. A consumer restores ledger state by decoding the bytes the
engine wrote.

### Error digests

`LedgerEntry::last_error` and `BarrierIncident::evidence` hold the public
`cursor::ErrorDigest`: kind, optional `UnsupportedReason`, scope, operation,
provider, protocol and the complete `DiagnosticInfo`, including text
visibility. They are historical operator evidence. The engine reconstructs no
cause, recovery advice or message key; recovery, secondary causes, original
sources, idempotency and throttle overrides and partial-commit records are not
persisted, and repair uses the separately retained target. No cursor scope is
invented while decoding a digest. Malformed diagnostic tokens are corrupt.

Visibility follows consent:

- **Durable storage** keeps full evidence. Store codecs are persistence
  interfaces, not telemetry exports.
- **`SyncEngine::debt`** returns an inspection snapshot with support-only text
  removed from entries and barriers, including the free-form detail of
  `DischargeEvidence::ProvedIrrelevant`. Classification and debt identity stay
  inspectable. Enterprise users inspecting incomplete synchronization need the
  observed classification and diagnostics.
- **`debt_support_consented`** returns the full evidence; the caller obtains
  user consent before calling or exporting it.
- **Telemetry** excludes all free-form text, including user-safe text. Live
  telemetry and every support export tier carry the optional structured
  reason.

## Cursor version axes

`OpaqueChangeState::envelope_version` uses `PayloadVersion`, while
`ChangeCursor::envelope_version` and `BackfillCheckpoint::envelope_version` use
`TraitEnvelopeVersion`. Change and backfill share the outer storage envelope,
so they share a type, and neither accepts a payload version. The storage codec
converts numeric values without changing their little-endian wire form.
Payload opening and decode-fault recovery belong to bifrost-types
(`OpaqueChangeState::open`, `CursorDecodeFault::builder`), not to
provider-specific recovery tables.

### Acknowledgement token versions

Account writers bind every issued acknowledgement receipt to their account id
and check that binding before resolving live claims or restart replay. Each
token version adds one field:

| Version | Adds | An older token decodes with |
|---|---|---|
| 2 | authenticated account id | (version 1 is refused) |
| 3 | signing key id | no key id: tried against every keyring key |
| 4 | scope lineage the publication was admitted under | no lineage: refused for a scope that has one (`RetiredLineage`) |
| 5 | random issuer identity of the minting ledger | no issuer: foreign to every live ledger |
| 6 | optional durable lane generation captured by the walk | no lane generation |
| 7 | optional row-ancestry position of a live change publication ("Saved acknowledgements at attach" in [stream.md](stream.md)) | no position: never adopted at attach |
| 8 | settlement (demand and attempt) a complete rebaseline End names ([rebaseline.md](rebaseline.md)) | no settlement |
| 9 | backfill delivery rank, `PublicationReceipt::page_rank` ("Spans and metrics" in [observability.md](observability.md)) | no rank |

The decode window is versions 2 to 9. Version 1 cannot be migrated safely
because it has no account identity. Standalone unbound coverage registries
remain usable together, but account-bound writers refuse their receipts.

### Ledger reason tags

The reason extension omits an unsupported reason with no known encoding tag,
keeping the entry or barrier with absent reason detail: a diagnostic
vocabulary addition must not panic checkpoint writing or discard the
underlying recovery obligation. Reason tag 8, a retired label-kind refusal,
stays reserved; the decoder keeps its entry or barrier with absent detail.

### Counter representation

Ledger generation fields and discharge fingerprints use eight little-endian
bytes behind representation wrappers, with no envelope bump. Backfill
completion progress writes `items_done = observed` and
`items_estimated = observed`; completion is selected by its typed key, not an
inflated count. Publication segments and counters keep their packed form. A
mint whose per-segment counter is exhausted takes a fresh segment from the
process allocator new ledgers use rather than carrying into segment bits a
later ledger mints in; the allocator refuses rather than wraps and reserves the
final segment, so no id is `u64::MAX`.

# Cursor, ledger and token wire formats

The cursor envelope, the ledger envelope, version axes, acknowledgement token
versions, and reason tags. What an acknowledgement is allowed to advance is in
[stream.md](stream.md).

## Cursor envelope

`OpaqueChangeState` carries `protocol`, `envelope_version`, and
`bytes`. `decode_envelope` returns:

- `Error::SchemaIncompatible` for a header version outside
  `[MIN_MIGRATABLE, ENGINE_VERSION]`, in either direction.
- Otherwise decoded `Checkpoint::Change` / `Checkpoint::Backfill`.

Both out-of-range directions are the same classification on purpose:
both describe a durable row this revision cannot read, and
`SchemaIncompatible` is the only signal the two healing paths key on.
An over-version row classified as `Error::Other` instead would
propagate as an ordinary establish failure - three burnt reopen
attempts, a broadcast `Terminated`, and the undecodable row still on
disk for the next attach to trip over identically.

The cursor envelope implementation lives in `bifrost_types::wire::cursor`,
including checkpoint dispatch, scope and tag codecs, and migration. Sync
re-exports the encoding API and maps shared decode errors to its existing
`Error` contract. Every shared enum encoder matches exhaustively in its owning
crate, so new checkpoint or scope variants require an explicit representation
at compile time. Decoding the reserved tag `0xFF`, written by an older engine
revision, still yields `Error::SchemaIncompatible` so those rows heal.

Every encoded length is checked against `u32::MAX`. An impossible
larger in-memory field panics at the encoding boundary instead of
writing a false truncated prefix and silently corrupting the envelope.

An unreadable row is classified where it is found. Attach first inspects the
raw row of every discovered scope for its schema verdict alone, before any
classified read can settle a purge that deletes it, then pre-reads every
scope before establishing any. An unreadable envelope or failed
outer validation clears every checkpoint row of that account, including
undiscovered scopes, and atomically records an account rebaseline demand
alongside the existing coverage debt. Every scope then establishes fresh.
Corruption and downgrade conservatively take the same path because this signal
cannot prove the provenance of retained ids. A per-scope reset is refused for
the same reason: an unreadable row carries no evidence of its blast radius, and
with no compatibility owed across builds a full re-sync is an accepted cost.

Before the cursor pre-read, attach loads the ledger. A row the store read but
cannot decode (`Error::LedgerUnreadable`: `TooOld`, `TooNew` or `Corrupt`) is
discarded: attach clears every checkpoint row of the account with a ledger
containing only the account rebaseline demand. Sync starts from empty
checkpoints. Refusing it failed every attach of the account forever. Open debt,
operator waivers and blocks, discharge audits and retry budgets are lost
(logged at error level). A prior
attachment's change receipt acknowledged afterwards (through `attach_resuming`,
which adopts nothing from the cleared rows, or `SyncEngine::ack`) on a
lineage-free scope still imports its debt as `Automatic` and unresolved: the
decision went with the ledger, and the re-walk reopens the same key anyway.
The import is kept because the receipt can be the only record of a gap the
re-walk cannot reconstruct; its cost is debt the re-walk never raises (an
object deleted since), which a clean walk stamped below it cannot discharge,
so it costs a repair. Pinned at the ledger by
`a_replayed_receipt_keeps_a_recorded_decision_and_reopens_only_what_a_discard_forgot`. The rebaseline
demand tracks the consumer projection owed after the clear. A downgrade takes
the same path. Any other ledger load error, or a failed clear, fails attach
and closes the opened
account; ordinary store errors propagate.
`run_establish` also translates an unreadable row into a typed
`AccountError` with `Engine(SchemaIncompatible)`. Live per-scope recovery routes
that classification to the account clear immediately, instead of retrying the
same unreadable row. A lifecycle Created restart reads and classifies a
preexisting row before deleting it, including a scope absent from discovery at
attach. Enterprise users expect all ids affected by the schema change to be
reminted, rather than losing just one folder's evidence. A fresh establishment
that still reports schema incompatibility after the clear terminates visibly;
it cannot recursively reset the account forever.

The serial supervisor receives directives while an active dispatch awaits and
stamps each receipt with the current completed-reset count. A staging queue
bounded by the reopen channel's capacity preserves FIFO order; the channel
retains its own bound. A failure received after a clear commits gets the new
count even while that dispatch is still re-establishing scopes. The lifecycle
reader captures the count when it observes a termination. Its slot inbox
coalesces pending notices with the same directive, account generation and
observed reset count. A clear that commits before dequeue still covers earlier
notices, and another fault after a clear can request fresh recovery. This lets
a user keep their newly rebuilt view when a queued fault predates it. Schema
directives already covered by a committed account clear only establish their
still-owed, still-absent scopes. They do not clear the account again. Generation and
lifecycle checks still reject requests for replaced accounts or deleted scopes.
Per-scope reset fences also refuse change receipts minted by other attachments,
including foreign ids above this process's numeric watermark. Other scopes and
fresh publications remain eligible.

An account clear moves every scope's fence, so each earlier backfill discard
request would be stale and refused by its stamp; teardown cannot use an old
request to delete the new walk's rows, whether the clear committed or failed.
It takes the requests outstanding after each pass instead. Those taken after
pass 1 become backfill purge marks on the live ledger before the clear's
staged ledger: a committed clear forgets them with the rows, a failed one
keeps them and its failure-path write makes them durable, so the rows past
each lost page that a failed clear left are never resumed. Those taken after
pass 2 are dropped after a committed clear (their rows are gone and nothing
could have recreated them in that writer turn) and owe a mark after a failed
one. A request recorded after the takes is current and stays outstanding.

Replacement attach still rejects an unreadable row and leaves it untouched:
the candidate can abort while the installed account remains live, and rollback
cannot restore acknowledgements persisted meanwhile. Only rows created by that
replacement attempt may be deleted by its rollback. A consumer-driven reattach
returns the failure; automatic account restart applies its reopen retry budget.

(These are engine `Error` enum variants, not `RecoveryClass`
variants.)

`ChangeCursor` carries its own `envelope_version` separately from
`OpaqueChangeState.envelope_version` (outer vs inner versioning). The outer
version is owned by `bifrost-types` through
`CHANGE_CURSOR_ENVELOPE_VERSION`; every producer stamps that shared constant,
the persisted change envelope carries it, and the engine calls
`ChangeCursor::validate_envelope` before protocol dispatch. The inner version
remains protocol-owned and rides inside the payload, where a bump invalidates
only that protocol's bytes.

`validate_envelope` is a STRICT EQUALITY gate, and the decoder is the single
migration boundary that makes that safe. `decode_envelope` accepts the whole
`[MIN_MIGRATABLE, ENGINE_VERSION]` window, but a `Checkpoint::Change` it
returns has already been run through `migrate_change_cursor` and stamped
current - so every cursor in the engine's hands is at the current layout, and
the codec is the only code in the workspace that knows a historical one.

Widening `validate_envelope` to accept the migration window instead would
spread knowledge of every past layout across every consumer, and hand a
protocol crate a cursor in a shape that crate has no code to interpret. The
window and the gate must agree: a row that decoded and then failed validation
would make the engine classify a migratable durable checkpoint as
`SchemaIncompatible` and discard it, a full resync per account.

Pinned by
`tests/envelope_roundtrip.rs::every_accepted_envelope_version_decodes_into_a_cursor_that_validates`,
which loops the window constants rather than a literal so it widens on its own
at the next bump, and by
`an_unknown_change_cursor_outer_version_is_detectable`. Bumping
`ENGINE_VERSION` means adding the per-version fixup in `migrate_change_cursor`
AND a real byte fixture for the outgoing layout; the window loop patches the
header over current-layout bytes and so cannot prove a fixup reads an old
payload correctly.

Validation is applied at every seam where an account-authored cursor enters the
engine - the attach path, `run_establish`, `persist_ack_request`,
`drive_changes_stream`, the inventory fusion checkpoints, and
`fuse_inventory_done` - and a mismatch maps to classified schema recovery
(`Error::SchemaIncompatible` or `recovery::cursor_decode_failure`), never to a
silent drop. `CursorRegistry::put` carries only a `debug_assert!`: by then the
condition is unreachable, and aborting on a value a third-party `Account` impl
authored would trade a recoverable resync for an outage. `encode_envelope` does
panic on an unsupported outer version, consistent with the rest of that codec,
which refuses to write any row its own decoder would reject.

### Persistence by a direct Account consumer

Use `bifrost_types::wire::cursor::encode_envelope` with
`Checkpoint::Change(cursor)` and store the complete byte envelope under the
owning account and cursor scope. Persist the new cursor atomically with the
changes it acknowledges so a restart cannot skip changes the application did
not apply. On resume, call `decode_envelope`, check that it returned
`Checkpoint::Change` for the expected scope, and pass the cursor to
`Account::changes_stream` on the same account.

Decode migrates supported historical outer layouts to the current
`TraitEnvelopeVersion`. Re-encode that decoded cursor on the next durable
write. The account still owns the opaque protocol payload version and
validates it when opening the cursor. If the envelope is malformed or
schema-incompatible, or the account rejects the saved state as unusable,
re-establish that scope and rebuild its baseline before saving a replacement.
Use `establish_initial_cursor` and, when it returns
`EstablishViaInventory`, take the cursor from the terminal inventory
checkpoint. Restoring a saved cursor should either resume the applied
baseline or recover it explicitly, so a user never loses updates after a
restart or an upgrade.

## Ledger envelope

`encode_ledger` / `decode_ledger` in `cursor/ledger_envelope.rs` serialize the
ledger half of `apply_transition`, so a persistent backend can store both
things the atomicity contract is about. They are maintained together with the
cursor envelope: same header shape, same little-endian length-prefixed
primitives, a readable window
`[MIN_MIGRATABLE_LEDGER, LEDGER_ENVELOPE_VERSION]`, same
rule that a panic belongs to encode and never to decode. `decode_ledger` is
likewise the single migration boundary: a version inside the window is migrated
through `migrate_ledger`, not merely accepted, so what comes out is
current-shaped ledger state. Every refusal of the public `decode_ledger` is
`Error::LedgerUnreadable(LedgerFault)`: `TooOld` / `TooNew` outside the window,
`Corrupt` for framing, tags and validation, including a walk generation past
the issuable range (half of `u64`), which would otherwise panic the first walk
after the proof order is restored. A store returns it from `get_ledger` only for
a row it read completely; attach discards on it (see the attach preflight in
"Multiplexer" in [stream.md](stream.md)). An acknowledgement token's nested reports decode through the codec's
own split, so a token never answers `LedgerUnreadable`.

The version history below names the codec's internal classifications:
`Error::SchemaIncompatible` for a version outside the window and `Error::Other`
for a corrupt row. The public `decode_ledger`, and so `get_ledger`, reports
them as `LedgerUnreadable(TooOld | TooNew)` and `LedgerUnreadable(Corrupt)`.

The discharge audit table and the lineage budget table are appended to the
PAYLOAD rather than widening the header, so the header keeps one shape.
`MIN_MIGRATABLE_LEDGER` is the version that added the lineage table: budgets
cannot be synthesized from the older per-entry counters, which for a split
lineage disagree with each other. An older row therefore decodes to `LedgerUnreadable(TooOld)`, which attach answers
by discarding the row rather than reading it as a store failure.

A new tag in a vocabulary the error digest encodes is a version bump too,
because an older decoder would refuse it: the version that added the
`Internal` account error kind changed nothing else, so the version before it
stays in the window and is read as is, while a row of that older version
carrying the new tag is corrupt (`Error::Other`), since no writer of it could
have produced one. Version 5 adds the Event error resource and scope for typed
public-calendar reads. Versions 3 and 4 still decode, but reject the new Event
tags as corruption; existing tags and layouts are unchanged. Version 6 adds
`DirectoryGateway { url }` scope (tag 10), preserving versions 3 through 5
without that tag and rejecting the tag in older-version rows. Version 7 adds
Submission, CloudFile and UploadSession scopes (tags 11, 12 and 13), rejected
by older readers. Version 8 adds the `ControlWaitEnded` account error kind
(kind tag 11), rejected in older-version rows. Version 9 adds Google provider
(tag 6) and GoogleCalendar, GooglePeople and GoogleDrive protocols (tags 10-12).
Versions 3 through 8 remain readable, but reject these new tags as corruption.
Version 10 adds `AccountClosed` (kind tag 12), rejected in older-version rows.
Versions 3 through 9 remain readable without that tag. Version 11 adds the
`Namespace { prefix }` error scope (tag 14, carrying the IMAP namespace
prefix), rejected in older-version rows; versions 3 through 10 remain readable
without it. The cursor envelope needed no bump for qualified DAV collections:
its existing `FolderType` encoding already represents them.
Version 12 removes the mirrored u32 attempt counter after policy tag 0.
Entries now encode `Automatic` there; barriers encode `Undecided`. Policy tags
1 and 2 and the waiver string and signed Unix seconds bytes are unchanged.
The readable window is 3 through 12. Versions 3 through 11 consume their old
policy counters: an open automatic entry's count must equal its lineage row
or decoding returns `Error::Other`; discharged entries' historical counters
remain unchecked, and inert barrier counters are discarded. The lineage table
is retained verbatim, so migration cannot reset the budget. Versions outside
3 through 12 return `Error::SchemaIncompatible`.

Decode VALIDATES, never heals: a duplicated entry, barrier or lineage key,
trailing bytes, a lineage that is not flat (a parent naming itself or an entry
that has a parent, which covers every chain and cycle), an entry whose lineage
has no budget row, a row with no retained member, an open `Automatic` entry
in an exhausted lineage, or a legacy open retry counter disagreeing with its
row is `Error::Other`. Repairing any of these would mean choosing which half
of a contradiction to believe, and a guessed budget is the silent reset budgets
exist to stop. A parent naming an ABSENT key is legal - its root was compacted.

The encoded form covers everything a restart must not forget: the entry map, the
barrier map, the retained proof set, the per-scope discharge audit (scope,
`count`, a fixed 32-byte `root`, `latest_generation`) - dropping which would
silently reset an account's discharged count to zero and make its root
uncheckable forever after - and the lineage budgets, without which a restart
would reset every retry budget. Proof retention is easy to mistake for
a cache - it is not. Coverage discharges by UNION, so a proof dropped on restart
turns debt that two later windows jointly cover into debt neither covers alone.
A `BarrierIncident::resume_from` nests a whole cursor envelope through
`encode_envelope` rather than re-deriving the layout, so the two codecs compose
instead of drifting.

`LedgerEntry::last_error` and `BarrierIncident::evidence` hold the public
`cursor::ErrorDigest`, also reachable through `SyncEngine::debt`. It retains
kind, optional `UnsupportedReason`, scope, operation, provider, protocol and the complete `DiagnosticInfo`
in durable storage, including text visibility. `SyncEngine::debt` returns an
inspection snapshot with support-only text removed from both entries and
barriers. `DischargeEvidence::ProvedIrrelevant { detail }` is also support-only:
inspection clears that free-form string while retaining the discharge kind.
Durable storage and the consented snapshot retain the original detail.
`debt_support_consented` returns the full historical evidence and
requires the caller to obtain user consent before calling or exporting it.
The classification and debt identity remain inspectable without support consent. These fields are historical operator evidence; the
engine does not reconstruct a cause or expose invented recovery advice or
message keys. Enterprise users inspecting incomplete synchronization need the
observed classification and diagnostics. Recovery, secondary causes, original
error sources, idempotency and throttle overrides and partial-commit records
are not persisted. Repair uses the independently retained target.

The move to `ErrorDigest` left the error record's byte layout unchanged and
took no version bump. Every version in the readable window decodes through the
existing migration chain; versions outside the readable window return `Error::SchemaIncompatible`. Invalid tags,
malformed diagnostic tokens and contradictory ledger state return `Error::Other`.
No cursor scope is invented while decoding an error digest. Store codecs retain
full evidence and are persistence interfaces, not unconditional telemetry
exports. The default debt snapshot is for user inspection, not telemetry:
telemetry must still exclude all free-form text, including user-safe text.

`bifrost_types::wire::ledger` owns the shared vocabulary codecs: error kinds
and scopes, operations, providers, protocols, resources, diagnostics, coverage
domains and repair targets. Its enum encoders, including nested kinds and text
visibility, are exhaustive in the defining crate. Its decoders retain all
historical minimum-version checks. Sync composes these with ledger-owned
entries, barriers, proofs, policy, audit and budget sections through the shared
`wire::Reader`; no shared enum encoder has a fallback panic. Version 13 adds
Owner error scope tag 15 (PrincipalId), keeping tags and layouts of older rows
readable in the window 3 through 13. Historical Mailbox tag 2 remains a container;
ambiguous old ids are never guessed into owners. Future shared
tag additions advance `wire::ledger::VOCABULARY_VERSION` beyond the enclosing
ledger version; a compile-time assertion requires sync to adopt that version.
Shared malformed-input and schema errors preserve sync's existing classifications.
Version 14 appends PayloadTooLarge and PreconditionFailed request subkind tags
2 and 3 under kind tag 6. Versions 3 through 13 remain readable with their old
vocabulary and reject the new tags as malformed historical rows. The current
readable window was 3 through 14; that revision did not change the layout.
Version 15 adds an optional trailing table of `UnsupportedReason` values keyed
by entry or barrier identity. Writers omit the table when every reason is
unknown. Versions 3 through 14 still decode with unknown reasons and preserve
their existing migration checks; that window was 3 through 15.
Version 16 appends protocol tag 13, `Protocol::ManageSieve`
(`wire::ledger::MANAGE_SIEVE_PROTOCOL_VERSION`); older versions reject it, and
that window was 3 through 16. Version 17 appends error scope tag 16,
`ErrorScope::Recipient` (`wire::ledger::RECIPIENT_SCOPE_VERSION`); older
versions reject it, and that window was 3 through 17. Version 20 appends the
table of scopes owed a backfill-lane deletion purge after the lineage budgets,
and version 21 the change-lane table after it; a version-20 row reads its
backfill marks as owing the change lane too (see the provider-deletion
paragraph under "Lifecycle" ([lifecycle.md](lifecycle.md))). Version 22 gives every entry its list of
sightings and a separate generation high-water (see "One entry, many
sightings" in [coverage.md](coverage.md)), and keys entry refusal reasons by entry and sighting position; an
older row decodes as one sighting at its stored stamp, and sightings an older
binary had already rebound over are not in the row to recover. Version 23
appends unsupported-reason tag 19, `IdentityListingTooLarge`; the decoder
accepts a reason tag only from the version that introduced it, so a row
claiming an older version that carries it is rejected rather than read.
Version 24 adds a separate retirement-op table for each lane before the
optional reasons. Each entry carries the scope and the original attachment
epoch and operation sequence. Older ledger rows have empty op tables.
A bare purge settlement, lineage begin or account clear does not discharge
these entries. Only a successful replay of the same or a later op for that
lane discharges them. The direct backfill writer replays owed ops before
accepting a write, then returns `Superseded` so the caller reads fresh
authority. A replay that already landed leaves the replacement's progress
intact. Version 25 adds a counted rebaseline demand table before optional reasons.
Each demand has a random identity, an account or scope target, a reason, and
for a child of the account demand the `NamespaceId` its discovery bound the
scope to. A counted table of repaired children (scope and binding) follows the
demands. A repeated identity or target, or a repaired child that is also an
outstanding demand, is corrupt. Versions 3 through 24 decode with
no demands. Version 26 appends the counted staged rebaseline undo table after
the repaired children. Each record carries the attempt UUID, scope, staged
demand UUID and a prior of no demand, a complete demand, or a repaired child's
namespace. Versions through 25 have no undo records. Version 28 changes no
layout: it adopts shared vocabulary version 28, which advertises operation tag
83, `ScheduledSendsList`. That tag shipped before any bump, while the ledger
was at version 23, and the public ledger API could already write it, so it
decodes from version 23 (`wire::ledger::SCHEDULED_SENDS_LIST_OPERATION_VERSION`)
rather than from 28: a stricter floor would read such a row as corrupt, and
attach clears a corrupt ledger with every checkpoint of the account.
Version 29 adds a counted table of previously listed topology scope keys
before the optional reasons. Older rows start with an empty listing history.
Version 30 adds the counted live exposure scope table after the topology
listings and before the optional reasons. Versions through 29 start with no
armed scopes. Duplicate exposure scopes are rejected.
Version 31 adds the inventory sighting reason to scope rebaseline demands.
Version 32 adds the counted directive restart intent table after live exposure
and before optional reasons. Each row is a length-prefixed scope. Duplicate
scopes are corrupt, and versions 3 through 31 restore an empty intent table.
The codec lists the versions beside `LEDGER_ENVELOPE_VERSION`
in `cursor/ledger_envelope.rs`. The readable window runs from
`MIN_MIGRATABLE_LEDGER` through
`LEDGER_ENVELOPE_VERSION`. Unknown tags, duplicate reason records, missing referenced records and reasons
attached to non-Unsupported kinds are rejected. Live telemetry and every support
export tier also carry the optional structured reason.

`DebtLedger::from_parts` and the demand-table insertion used by the codec
are crate-private. A consumer restores ledger state by decoding the bytes
the engine wrote.

## Cursor version axes

`OpaqueChangeState::envelope_version` uses `PayloadVersion` while
`ChangeCursor::envelope_version` and `BackfillCheckpoint::envelope_version` use
`TraitEnvelopeVersion`. Change and backfill share the outer storage envelope,
so those two deliberately share a type; neither can accept a payload version.
The storage codec explicitly extracts and reconstructs numeric values without
changing their little-endian wire representation. Protocol-owned payload opening
and decode-fault recovery belong to bifrost-types (`OpaqueChangeState::open`
and `CursorDecodeFault::builder`), rather than provider-specific recovery tables.

### Acknowledgement token versions

Account writers bind every issued acknowledgement receipt to their account
id and check that binding before resolving live claims or restart replay.
The token format versions add fields in order:

- **Version 2**: authenticates the account id
- **Version 3**: adds the signing key's id
- **Version 4**: adds the scope lineage the publication was admitted under
- **Version 5**: adds the random issuer identity of the ledger that minted it
- **Version 6**: authenticates the optional durable lane generation captured
  by the walk
- **Version 7**: authenticates the optional row-ancestry position of a live
  change publication (see "Saved acknowledgements at attach" in
  [stream.md](stream.md))
- **Version 8**: adds the settlement (demand and attempt) a complete
  rebaseline End's receipt names (see [rebaseline.md](rebaseline.md))
- **Version 9**: adds a backfill publication's delivery rank,
  `PublicationReceipt::page_rank` (see "Spans and metrics" in
  [observability.md](observability.md))

The decode window is versions 2 to 9. A version 2 token names no key and is
tried against every keyring key. A version 2 or 3 token decodes with no
lineage, which the writer refuses for a scope that has one (`RetiredLineage`).
A version 2 to 4 token decodes with no issuer, which makes it foreign to every
live ledger. A version 2 to 6 token decodes with no ancestry position and is
never adopted at attach. A version 2 to 7 token decodes with no settlement,
and a version 2 to 8 token with no rank.
Version 1 cannot be migrated safely because it contains no account identity.
Standalone unbound coverage registries remain usable together, but their
receipts are refused by account-bound writers.

### Ledger reason tags

The ledger reason extension omits unsupported reasons without a known encoding
tag, preserving the entry or barrier with absent reason detail, as historical
ledgers do. A diagnostic vocabulary addition must not panic checkpoint writing
or discard the underlying recovery obligation.

Historical reason tag 8 represented a label-kind refusal. Label operations
now declare their shape, so the decoder retains the associated entry or barrier
with absent reason detail. The retired tag stays reserved.

The v15 ledger reason table is canonical only when nonempty. Writers omit it
when no encodable reason is present; decoders refuse an explicit zero count.
Versions 3 through 14 had no reason table, so this restriction does not reject
any historical encoder output.

### Counter representation

These are representation wrappers, not a storage migration. Ledger generation
fields and discharge fingerprints still use the same eight little-endian bytes;
they did not bump the ledger envelope version. Backfill completion progress writes
`items_done = observed` and `items_estimated = observed`; completion is selected
by its typed key rather than an inflated count.
Publication segments and counters retain their existing packed representation.
A mint whose per-segment counter is exhausted takes a fresh segment from the
same process allocator new ledgers use, instead of carrying into the segment
bits a later ledger mints in; the allocator refuses rather than wraps and
reserves the final segment, so no id is `u64::MAX`.

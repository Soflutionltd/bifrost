# How the engine proves inventory coverage

Inventory coverage reports, the debt ledger, publication identity, repair, and
ledger compaction. The ledger's wire format is in [formats.md](formats.md).

## Inventory coverage

Inventory answers a question no other stream does: what did the enumeration
PROVE about the objects it walked past? The rule is

> Any accepted inventory progress checkpoint must certify that every provider
> result before that checkpoint was either materialized as an `InventoryEntry`
> or proved irrelevant to the inventory snapshot.

A checkpoint advances a cursor past everything behind it, and the changes
stream only reports SUBSEQUENT changes, so an object a walk skipped without
recording becomes permanently invisible to that account. Making the failure
visible to a consumer does not fix that; the checkpoint has to carry the
unresolved obligations with it, atomically, or not advance.

Inventory therefore has its own envelope (`InventoryEvent`, not `SyncEvent<T>`)
in which every checkpoint-bearing `InventoryBatch` and the terminal
`InventoryCompletion` carry an `InventoryCoverageReport`. Coverage rides
checkpoint-bearing BATCHES, not only the terminal completion, because Graph and
`BackfillRunner` both advance per page - waiting for `Done` would let a page
checkpoint become durable across a gap it never declared.

### Report and ledger are different things

`InventoryCoverageReport` (in `bifrost-types`) is one account's observation about
one enumeration of one region. `DebtLedger` (in `bifrost-sync`) is what the
engine has concluded after folding every ACCEPTED report, every operator
decision, and every repair result together. The account reports evidence, the
engine owns retry and acceptable-loss policy, and no protocol crate constructs
ledger state. `DebtLedger::ingest` is the single exhaustive path in.

### A report names its extent

A completeness claim is only meaningful about a stated region, so every report
carries a `CoverageDomain`: scope, a semantic `CoverageCoordinate`, and a
`SnapshotIdentity`. The coordinate is deliberately NOT the durable `Partition`
key - that key names an execution unit and indexes resume state, and says nothing
about what range of objects the unit covered. Repartitioning makes the difference
concrete: debt raised under a `30d..90d` window is covered by the union of
`7d..60d` and `60d..180d` and by neither alone, and an opaque key comparison sees
three unrelated strings.

`CoverageDomain::covers` answers conservatively, because a wrong `true`
discharges debt nothing re-read (silent loss with a proof record attached) while
a wrong `false` only leaves a scope degraded until something wider covers it. Two
rules with teeth: a UID range does not cross a UIDVALIDITY change, and PAGE
RANGES ARE INCOMPARABLE ACROSS SNAPSHOTS - page 500..1000 of a later walk may
hold entirely different objects, so repeating the coordinate proves nothing
unless both reports observed the same snapshot. Two walks that cannot name their
snapshot are never the same snapshot, which is why `SnapshotIdentity` comparison
is `same_snapshot_as` rather than `==`.

Discharge needs BOTH a generation not older than the debt's AND a covering
domain or union of domains. Generation alone stops a stale report overwriting
newer state; it proves nothing on its own, because a newer partial walk is still
partial. The ledger retains only proofs that can still contribute to an open
obligation or barrier, as judged each time `record_proof` runs: it reconsiders
every retained proof and drops those with no eligible open target. Proofs
older than newly-raised debt cannot discharge it, and proofs whose
load-bearing debt has closed are dropped by that pass, bounding the durable
hot-path history without forgetting a partial union still in progress.
Between passes a dead proof can stay retained; see Ledger compaction for why
repair does not prune.

Fusion checks the coverage scope on each inventory batch and completion
before judging the report or publishing the event. A different scope
terminates the walk with a scoped `Internal(AccountContract)` error.
Acknowledging one folder must only raise or discharge debt in that folder.

### Proof and policy are separate axes

`ProofStatus` is what the system knows (`Unresolved` / `Discharged`).
`EntryPolicy` is what it will do (`Automatic` / `OperatorBlocked` / `Waived`).
Barriers have `BarrierPolicy` (`Undecided` / `OperatorBlocked` / `Waived`):
they have no automatic repair attempt counter or lineage budget. Both waiver
variants retain an `OperatorId` and signed `UnixSeconds`; all historical
identity strings and i64 timestamps remain representable. `DebtLedger::waive`
converts the operator input once at the ledger boundary.

Collapsing them is the mistake the split exists to prevent. A waiver is accepted
loss, NOT proof that anything was materialized or proved irrelevant, so a waived
obligation stays `Unresolved` forever - what changes is that it stops blocking
automatic completion. Otherwise no audit, and no later walk, can tell proved
coverage from loss somebody agreed to live with.

**No local counter may produce `Waived` or `Discharged`.** A retry budget
expiring is evidence that automatic work is not helping, which is
`OperatorBlocked`: still visible, still blocking, still manually retryable. Only
an operator waives, through `SyncEngine::waive_obligation`, because only an
operator can decide what loss is acceptable. Waiver targets ONE occurrence by
`ObligationKey`; waiving a failure CLASS would authorize every future instance
sight unseen.

### `Object`, `Region`, and the barrier

`InventoryObligation` splits `Object` from `Region`. An id-less provider result
must not become an `Object` with a synthetic id: an absent id may mean one
malformed object, a schema mismatch affecting many, a truncated page, or a
response that cannot be correlated with pagination at all, so naming it a
single-object loss claims knowledge the walk does not have.

A `Region` declares its `RegionRecovery`: `DurableReplay { token }` or
`CheckpointBarrier`. Two variants, not three. A finite-horizon token - "this page
link works for another thirty minutes" - is not durable coverage, because the
engine cannot guarantee repair before a deadline across crashes, offline periods
or operator blocking; at the moment the checkpoint is considered it has exactly
the same safe disposition as no token at all. Converting a perishable
continuation into a durable artifact is the ACCOUNT's job, done before it hands
the obligation over. `CheckpointBarrier::transient_replay` is diagnostics only,
deliberately a field rather than a variant so no scheduler can read "not expired
yet" as permission to advance.

**A barrier taints the walk.** Refusing one checkpoint is not enough - the next
page's checkpoint or the terminal delta link would leap the same region. So the
batch's items are still delivered, its `PageCheckpoint::Withheld` position is
not taken, and the walk stops. A front end takes a position only through
`PageCheckpoint::accepted(crossed)`, where `crossed` is the writer's answer to
whether an operator waived every barrier, and it terminates a page or
completion whose variant disagrees with its coverage as an `Account` contract
violation. Checkpoints accepted EARLIER in that walk stand: each certifies a prefix
ending before the barrier region begins. Barriers do not become ledger debt (no
cursor advanced past them, so there is nothing durable to hang debt off); they
are recorded as `BarrierIncident`, which is what gives a restart its memory and
an operator something to waive or block. `InventoryFusion` and
`BackfillRunner` both make this decision through the shared `InventoryWalk`
state, including a barrier carried by terminal `Done`. `InventoryWalk::judge`
orders waived-barrier crossing and incident recording through the writer, tracks
whether the walk is degraded, and returns `PageVerdict`. A store refusal is
logged in this shared path and fails either front end before forwarding or
announcing the barrier. The incident's `resume_from` records the last
checkpoint the walk accepted before the barrier, if any; a resumed fusion
walk starts with the acknowledged position it was admitted from, so a barrier
on its first page names that prefix (the seed grants no completion proof,
which stays withheld from resumed walks). It is an observed
position that may precede consumer acknowledgement. Later walks resume from
durable checkpoint rows. The backfill front end therefore never mints or publishes a positional checkpoint
for a refused page.

**A barrier's identity is its key; everything else is the latest observation.**
`DebtLedger::record_barrier` is idempotent per `ObligationKey`: a re-hit wall
never adds a second incident and never touches `policy`, the operator's decision
about that key. Every other field - `generation`, `domain`, `failure_label`,
`evidence`, `resume_from` - is refreshed together from the newest incident,
because readers pair them. `record_proof` clears a barrier when a proof at least
as new as its `generation` covers its `domain`, and `completion_permitted` /
`scope_has_blocked_barrier` gate on `domain.scope`. Refreshing the generation
alone would let a proof over the old ground clear a wall that had moved, and
show an operator one observation's label beside another's evidence.

**A barrier stops the SCOPE walk, not only the partition that hit it.** Every
later partition or page window would carry a checkpoint certifying a prefix that
crosses the blocked region, so stopping the partition alone reproduces the loss
one layer up. The backfill orchestrator therefore does not sequence partitions
itself: `ScopeWalkDriver` (`backfill/scope_walk.rs`) hands out the next partition
and folds each `BackfillPartitionOutcome` back in, and a walk whose outcome
carried `ScopeWalkStep::StopScopeWalk` produces no further partition. Both plan
shapes - the fixed partition set and the open-ended page walk - go through it,
and the completion sentinel is withheld for the scope.

**An incident the store refused is not an incident.** `record_barriers` returns
the writer's inner result, and BOTH front ends refuse to announce a barrier they
could not persist: the backfill partition fails (the scope stays `Pending` and
the walk is retried), and the fusion walk returns the error instead of
`NoCursor`, so establishment retries under its ordinary error contract.
The writer commits the staged incident only after the ledger write succeeds,
so a refusal also leaves scope blocking and later ledger writes unaffected.
Accepting the failure would announce a barrier that a restart forgets, leaving
an operator with no durable object to block or waive. A writer that is GONE
(detach, shutdown) is a different case and is not a failure - there is nothing to
persist to and nothing to retry against.

At a barrier hit, both inventory front ends ask the account writer whether
EVERY barrier in that report is waived. The writer decides against its current
ledger, so a waiver or block racing the walk is ordered by the single writer.
The live incident owns crossing permission and supplies the waiver's operator
and timestamp. A retained entry supplies permission only after the incident is
gone, which allows cumulative reports to repeat an already accepted crossing.
An all-waived report is atomically converted into unresolved waived ledger
entries and persisted before the writer authorizes the crossing. One unknown or
unwaived key stops the whole report. A crossed barrier is accepted loss, never
proof, and the scope may then reach its completion sentinel. Blocking preserves
waivers on both records because an operator's accepted loss is terminal.

**A replaced walk records and crosses nothing.** `RecordBarrier` and
`CrossWaivedBarriers` ride no publication, so they carry the walk's own
`WalkStamp` (its scope and the scope fence it snapshotted at entry), and the
writer refuses either with `Error::Superseded`, ledger untouched, once a scope
or account reset has moved that fence. Accepting a stale barrier would park the
replacement walk at an incident about rows the reset deleted and ask an
operator to rule on it; an Outlook user who reset an account expects the reset
to stick. The backfill runner returns the `Superseded`, and fusion ends as
`Invalidated`, the way a fence-refused publication ends each. A report whose
domain names a different scope from the walk's is a producer contract breach
and fails the walk with `Error::Other`. A backfill walk's stamp also carries
its `backfill_floor`, the publication mint position when its attempt began. A
lost-page discard moves only the backfill receipt fence, so the floor is what
refuses a barrier from an attempt a discard replaced. That is reachable at
detach, which aborts the worker without joining it and then drains outstanding
discards. The comparison is by order, not equality. An unbounded discard burns
a fence above every id minted before it, while a ceilinged ack-path discard
fences one past an older walk's marker and leaves a later attempt current. A
retry takes its floor from its own discard's writer reply, so that discard
does not fence the retry. Fusion carries no floor.

An incident admitted before an account schema reset stays in the ledger the
reset keeps, as debt does. Writer order cannot tell "just before the reset"
from "long before it". The operator's block or waiver is a decision about the
account's mail that an engine-internal recovery does not revoke: a retained
`OperatorBlocked` incident keeps parking the scope's orchestrated backfill
until the operator waives it, the operator releases it, or a covering proof
removes it. The clear's staged ledger drops each incident's observed
`resume_from` position together with every owed deletion purge of either lane.

`SyncEngine::release_barrier` (`OperatorDecision::Release`,
`DebtLedger::release_barrier`) is the third operator door: it returns an
`OperatorBlocked` incident to `Undecided` without accepting any loss. A block
on a region that has since vanished (deleted mail, ids a schema reset
re-minted) otherwise had only the waiver as its way out, which declares loss
nobody has seen; an enterprise operator expects "look again" instead. The
release changes only the incident's policy, staged and persisted like the
other decisions. The incident stays and keeps withholding completion until a
covering proof removes it or a waiver accepts it; a walk that hits the wall
again re-records it under the same key and keeps `Undecided`. It answers
`false` with no write for an unknown key, an `Undecided` or `Waived` incident
(a waiver is never revoked) and a key naming only a debt entry: an entry's
block may be the automatic one an exhausted lineage budget sets, and re-arming
it is a budget decision, not a re-observation.

An `OperatorBlocked` barrier parks the scope's backfill BEFORE any wire work:
the orchestrator asks the writer (`WriterRequest::ScopeBarrierBlocked`) once
per scan candidate and, when blocked, records the park through
`BackfillScan::record_barrier_wait`, which sets the operator-blocked state
and advances the same retry schedule as a failed walk. A re-hit also requires
the writer to confirm the block before the orchestrator projects
`OperatorBlocked`. Users should see a retry for an undecided barrier and
an operator block only when one is in effect. The check runs on the single
account writer that
also owns every durable mutation, and the rescan tick is one second: without
recording the park, a blocked scope's retry deadline stays in the past and it
re-asks the writer every second for as long as the block stands. Recording it
puts the query on the same 5s-doubling-to-5min ramp, and a later waiver or
release lets the scope walk on the next elapsed tick.

Deferred fusion keeps a cursorless scope with a recorded barrier queued on its
own retry backoff. An operator-blocked incident parks provider work. Release
or waiver makes the scope eligible on its next attempt, with no detach
required. After rereading the durable lane, a walk that owes re-observation
starts from the beginning so its acknowledged terminal coverage can prove the
region. A resumed suffix alone cannot prove the missing prefix.

`bifrost-graph` reports its id-less-value case as `CheckpointBarrier`. The only
token at page granularity is a continuation of that delta session, dead as soon
as the walk takes its `deltaLink`, so recording it as repairable would create
debt nothing could ever discharge - silent permanent loss wearing a declared-debt
costume.

**Elsewhere, the scope converges DEGRADED rather than never converging.** A walk
that hits an unreadable but re-readable object records it and keeps going, so the
cursor establishes and the account enters its change stream; refusing every
checkpoint after the first failure would let one permanently broken object
cost the mailbox its entire backfill. Declared loss beats permanent
non-convergence; silent loss beats neither. For a barrier there is no third
option that preserves both progress and coverage, which is exactly why the
operator waiver is load-bearing rather than a nicety.

### Publication identity

Coverage reaches the durable record through the per-account `PendingCoverage`
ledger, keyed by an
engine-issued `AckToken`. It cannot ride `Checkpoint`, which is a published
type crossing the broadcast channel and back through `ack`.

Keying by scope is unsound: two backfill partitions of one scope are in flight
together, and the second's report overwrites the first's. Keying by `Checkpoint`
VALUE is also unsound, because `Checkpoint: Eq` is value equality and never
promised to identify a publication:

- `BackfillRunner` counts materialized entries and explicit removals, so a page whose
  content was entirely unrepresentable increments nothing, and with no progress
  marker the next `BackfillCheckpoint` is byte-identical to its predecessor while
  describing a different boundary and a different report;
- inventory fusion publishes its final checkpoint twice, on the final batch and
  again on `Done`;
- a later walk can produce the same cursor bytes as an earlier one while proving
  different coverage.

`MultiplexerEvent::ack_token()` therefore exposes a restart-safe token to the consumer.
The token contains the immutable checkpoint lane and coverage receipt as well as
its compact numeric identity. A consumer persists the whole token beside the
batch. If the writer restarts before the acknowledgement of a change
publication, the new writer ingests the original claim's debt from the receipt
unless a fence refuses it, so degraded coverage is not silently discarded, but
it writes no position from it (the prior-attachment rule in the writer
section). A prior attachment's backfill receipt imports nothing.
`SyncEngine::ack(account, token)` accepts both checkpoint and repair tokens;
repair tokens intentionally carry no checkpoint because they advance no cursor.
The token's receipt and claim fields,
and all receipt-minting methods, are crate-private. `number()` exposes only
compact identity; `checkpoint()` exposes the immutable checkpoint for inspection.
The event's public scope and checkpoint remain diagnostic views; acknowledging
never takes them as input. Account writers bind the receipt to their account id
before any publication. A caller must supply that same account when
acknowledging; a foreign account token is refused before live claim lookup or
receipt replay, including after process restart. A position issued by a prior
attachment, change cursor or backfill row, is withheld by `SyncEngine::ack`;
a change position handed to the next attach can be adopted there (see "Saved
acknowledgements at attach" in [stream.md](stream.md)).

`encode_ack_token(token, keys)` and `decode_ack_token(bytes, keys)` live beside
`encode_envelope` and `encode_ledger`. The application supplies an `AckKeyring`
of persistent 32-byte secrets, each with a one-byte id, and retains it
separately from batch storage for the whole token retention period. Tokens are
issued under the keyring's current key and name it by id; decoding selects the
key the token names. Rotation keeps the previous key in the keyring while any
batch signed under it may still need acknowledgement, so a secret rotation
does not force a resync. Ids are unique within a keyring and are not reused for
a different secret while tokens under the old one are retained. HMAC-SHA-256
authenticates the versioned framing before decoding; this protects stored
bytes, not against the application holding the key. The payload is not
encrypted. A token naming a key the keyring lacks is
`Error::AckToken(AckTokenFault::KeyUnknown)` (the id is an unauthenticated
selector, so this is "key unavailable", not proof of rotation, and is no reason
to discard the batch); a failed tag or malformed framing is
`AckTokenFault::Corrupt`; authenticated contents in a schema this engine cannot
read are `Error::SchemaIncompatible`.
The publication freezes its receipt after absorbing carried and superseded claims.
The standalone `PendingCoverage::supersede` operation updates only live claims,
not receipts already handed out, so it does not preserve that later fold across
a writer restart. Production publication uses the inline registration fold.
The token codec preserves report order and serializes each report's ingested debt
and proof through the ledger codec, including its error digest and repair target.
It does not reconstruct an operational `AccountError`: acknowledgement stores
diagnostics, not recovery advice. Barriers remain the walk's responsibility and
are not ingested by acknowledgement. Restored debt preserves existing operator
policy and retry history; restored proof stays on the staged ledger until the
checkpoint store succeeds, and a replay from a prior attachment never reaches
that write: at most its change debt is kept. Encoding does not grant permission to resume beyond an unreceived page. A repeated acknowledgement of the same
publication this attachment minted and settled is idempotent (one withheld or
whose write failed is re-evaluated); a prior attachment's change
token re-imports its debt each time it is replayed. A token whose receipt names the wrong lane is refused
without consuming any live claim. It is never defaulted to complete coverage.

Idempotency is carried by a per-lane watermark of the highest PERSISTED
publication, not by a record per acknowledgement. Within a lane publications are
sequential and supersession folds older claims into newer ones, so a persisted id
at or above the one being retried means everything it proved is durable. That is
one entry per lane, bounded by the account's scope count, and it never forgets:
a delayed consumer retry answers correctly however many acknowledgements have
landed since.

The watermark moves AFTER the store write lands, never before. A retried
acknowledgement of a write that failed replays from its receipt; it is never
reported already persisted for a checkpoint no store accepted.

Checkpoint registration, its coverage claim, boundary gating, supersession,
retirement and claim consumption are owned by that one
ledger, under one lock. The whole registration transition - carry-forward,
supersession lookup, removal, folding, and insertion of the survivor and its
boundary - is atomic, because two backfill partitions of one scope are in flight
together by design and any gap lets both leave a live entry for one key.

A publication's LANE is its supersession key and its acknowledgement key. Lanes
are one changes stream per scope, one backfill PARTITION per scope, and one
repair lane. The partition belongs in the backfill key: sibling partitions of a
scope neither subsume nor release each other. The public acknowledgement derives that lane from the token, so a checkpoint
publication cannot be consumed through the repair path. Internal claim lookup
also checks the exact checkpoint before consuming its live claim.

`retire`, `retire_publication` and batch `abandon` share one retirement
transition: remove the publication's boundary (including a subsumed registration),
carry its debt without clean proof, remove its claim and wake capacity waiters.
Lost delivery must not erase an outstanding obligation. Acknowledgement and
claim folding remain separate operations because neither capacity release nor
folding proves a durable checkpoint. Generation-specific quiescence publication
still belongs to `SyncControl`; a ledger-only retirement does not publish that
control notification.

Boundary release and retirement identify the publication, never the checkpoint
VALUE, for the same reason the claim does: equal values are routinely different
publications, and a value search reaches into a sibling that is still in flight.

Supersession FOLDS. When a newer publication
supersedes an older outstanding one for acknowledgement purposes, the survivor
absorbs the superseded claim; dropping it would stop the control path waiting for
the older checkpoint while quietly discarding its obligations. A consumer may
still acknowledge the superseded batch - it received it, and producers run ahead
of consumers - and that acknowledgement persists its checkpoint and admits only
the DEBT of the prefix it certifies (`ClaimLookup::Folded`), never its proof,
which rides the survivor. The debt cannot ride the survivor alone: the survivor
may never be acknowledged (a crash or detach right after this acknowledgement,
or a survivor whose send lost a race with delivery close and was retired), and
a position committed without the debt of its own prefix resumes the next
attachment past an object nobody recorded as missing. The debt comes from the
superseded token's own receipt, frozen after its registration's fold, in
either representation (a live claim or a decoded replay).
Every absorbed report keeps the generation of the walk that produced it, and
acknowledgement, replay, and debt carried by invalidation or a lineage change
use those per-report stamps. A claim-wide stamp let an older proof discharge
debt a newer walk observed, or made older debt require a newer proof than its
original observation warranted. `absorb` collapses adjacent equal
proofs only at equal stamps.


`DebtLedger::admit_folded_debt` admits the receipt's reports like any other
admission: every sighting they carry joins its key's entry (see "One entry,
many sightings" below), an absent key is inserted, and a discharged one reopens
whatever the stamps, because a generation is not an observation order (walks
overlap, and an imported receipt can stamp an entry above walks already issued)
and ignoring a real re-observation lets this acknowledgement commit a position
past an unrecorded gap. No sighting displaces another, so there is no
generation gate to get wrong: an older sighting in another domain stays owed
beside a newer one. The survivor's acknowledgement later ingests the same
reports through the ordinary path, as can a later prefix that folded them, a
replay of a retired claim's receipt, and the carried copy a later publication
or reset ingests after receiver departure. Each copy carries its sighting
identities (see "Sighting identity" below), so a copy of a sighting the entry
holds open, or one a bound repair closed, changes nothing. Across partitions
this is the only thing keeping partition A's debt alive when B supersedes it.

#### One entry, many sightings

A `LedgerEntry` is keyed by `ObligationKey`, which owns identity, policy and
the lineage; what is owed is its list of `Observation`s, each one sighting of
the gap (domain, walk generation, repair target, error, revision). A key seen
missing in disjoint domains A and B owes both: any single-domain entry loses
one, whether it keeps the old domain, takes the new one, or widens to
`Full(scope)` (which lets an `ExactReplay` of one region close the rest).

- Every admission (ingest, acknowledgement replay, folded admission, a crossed
  barrier) merges into the list. A sighting with an equal domain AND an equal
  repair target is the same evidence and coalesces, keeping the newer stamp;
  anything else is held beside it. Value-equal domains with different targets
  stay apart, because two unnamed snapshots compare equal while denoting
  different pages. Every admission stamps a fresh revision, even when it
  coalesces at the same stamp: neither a generation nor a target names one
  sighting, and a negative result read before a re-sighting must not close it.
  The one exception is a copy of a sighting the entry already remembers by
  identity, which is no admission at all (see "Sighting identity").
  A provider that rotates its repair token per walk grows the list until a
  proof or the repairs drain it.
- A covering proof closes each sighting it covers at that sighting's own
  generation; the entry discharges when none is left.
- A crossed barrier merges the removed incident's sighting as well as the
  crossing's, so a delayed crossing stamped older than the wall cannot let a
  proof the wall could never have cleared close the debt.
- The entry's `generation` is a high-water of every sighting merged since,
  kept across partial closes and reopens. It gates nothing; it keeps
  `latest_generation`, which seeds proof ordering after a restart, and the
  compaction audit from losing a stamp the ledger once held.

#### Sighting identity

One claim report reaches the ledger through several doors in one attachment:
its own acknowledgement folded (`ClaimLookup::Folded`), a later prefix's, the
survivor's `Apply`, a replayed receipt, the `carried` slot after
`carry_and_forget` or `abandon`, a reset's or lineage begin's invalidation
debt, the writer's `pending_debt` queue. A walk generation cannot tell these
copies from a new observation (one walk stamp labels several reports, and a
later attachment can reissue a generation), and the `carried` slot merges
claims, so no publication's share can be subtracted from it. So each report
carries an identity instead:

- `CoverageClaim::new` mints a random `ReportOrigin` per report. `absorb`,
  `debt_only`, `carry_forward`, the journal (`Accrual::DebtOnly`), the
  `RecordDebt` request and `pending_debt` keep it; a token's per-report ledger
  row carries it (ledger envelope v34), so a decoded token is the same
  evidence with the same identities, up to the alias cap below. A report built outside a claim (a partition's terminal summary)
  has none and is fresh evidence on every admission, the old behaviour.
- A sighting is `(origin, ordinal)`, the ordinal being the obligation's place
  in `report.obligations()`, barriers counted. One report may name a key
  twice with different targets; both are owed.
- An observation keeps every identity that coalesced into it. An entry keeps
  `repaired`: the identities of observations a bound repair closed
  (`close_bound`, so a discharge and a split alike). One repair answers every
  alias, since coalescing needs the same domain and target and refreshes the
  revision a result binds to.
- Admission strips every identity the entry remembers, open or repaired,
  before anything changes: no reopen, no fresh revision, no generation raise.
  An observation left with none is dropped; one that never had any is kept.
- A proof sweep records nothing. The survivor ingests its claim in order, and
  a proof ahead of a degraded report a folded prefix already admitted must
  leave that report owed when the survivor reaches it. So a copy of a
  proof-closed sighting reopens it: a redundant repair per surviving copy, or
  `OperatorBlocked` in a spent lineage, accepted over loss. That is the residue, reachable when
  a carried copy outlives a receipt whose acknowledgement proved it.
- Each list keeps at most `SIGHTING_HISTORY_CAP` identities, oldest evicted.
  Eviction forgets an identity, never evidence, and compaction drops an entry
  with its history; a copy presented after either is fresh evidence again.
  Membership is exact: a false match would suppress a real gap.

### One atomic transition

`CheckpointStore::apply_transition` advances the checkpoint and writes the
resulting ledger together under the attachment fence. They cannot be two calls: checkpoint
first loses the debt, ledger first records debt for progress that never
committed. `put_change_cursor` / `put_backfill` remain as conveniences for writes
that carry NO coverage report, and they read the ledger and write it back
unchanged: "this write says nothing about coverage" means the debt survives, not
that coverage is complete. A convenience that stamped `Complete` would make a
durable record certify coverage nothing proved.

Two mutations have no cursor to ride: a barrier incident (nothing advanced, by
definition) and an operator decision. Both go through the account writer and
persist the writer-owned ledger without a checkpoint transition.

The writer loads its authoritative ledger before dispatching its first request.
A failed load refuses ledger-dependent requests with a store error and retries
on the next request; it never substitutes an empty ledger. Cursor-only reads
remain available, and an unavailable barrier-policy query conservatively parks
work. No publication claim is consumed while the ledger is unavailable.
Operator waive and block decisions mutate a candidate ledger and adopt it only
after persistence succeeds, so a failed decision cannot leak into a later write.

Claims are applied when the CONSUMER acknowledges, never when the account emits.
An unacknowledged report may describe entries the consumer never persisted, so it
cannot prove anything. The one exception is `ingest_debt_only`, used for a
backfill partition's terminal summary, which has no checkpoint of its own: it
records obligations but never proof, because over-reporting debt costs a degraded
scope while under-reporting it costs objects nobody sees again.

### Sentinel eligibility is decided by the writer

`BackfillRunner` reports `complete` per partition, but that flag is NOT
authoritative for the durable sentinel. Debt from a sibling partition can be
acknowledged after the runner decides and before the sentinel reaches the writer,
and the sentinel makes the next attach skip the walk entirely - so writing it
over an open obligation converts a declared gap into a permanent one. The writer
therefore evaluates `DebtLedger::completion_permitted` against the ledger AS IT
STANDS at the moment it processes the sentinel acknowledgement, and withholds the
marker if the scope owes anything unwaived. The consumer's acknowledgement still
succeeds; the marker simply does not become durable, so the next attach re-walks.

A withheld sentinel is NOT reported as a durable checkpoint. `persist_ack_request`
answers `Committed`, `AlreadyPersisted` or `Withheld`, and the withheld arm skips both
`PendingCoverage::settle_checkpoint` and durable snapshot publication,
RETIRING the publication instead - the same treatment a failed store write gets.
Settling would let a retried acknowledgement answer `AlreadyPersisted` for a row
the store never accepted, and announcing would put the backfill-complete boundary
into the `DurableCheckpointSet` every later `pause` / `checkpoint_now` reports,
while the next attach re-walks the scope. Retiring still releases boundary
waiters, so nothing wedges. Nothing durable is invented; the snapshot is not
advanced.

Note `seen` counts materialized entries and explicit removals, so an object that never
became an entry is not in that total - the count cannot be used to detect any of
this.

Degraded coverage is surfaced to the consumer as a
`WarningKind::Engine(EngineNotice::DegradedCoverage { .. })`, and open debt is
enumerable through `SyncEngine::debt`. Durable debt that nothing reports, or
that nothing can list, is only half a fix. Both front ends use
`InventoryWalk::warn_coverage` to announce replayable incomplete coverage on the
FIRST incomplete page of each walk and on the terminal summary; later
incomplete pages of the same walk add no warning (their obligations still reach
the debt ledger). Enterprise mail users must see that a live folder is
incomplete even when automatic replay can repair it, and a stream that ends
before its summary must not hide the page's degraded coverage - but one warning
per page of a large degraded folder is noise they cannot act on. Barrier warnings
remain distinct and follow durable barrier recording. Crossing a waived barrier
does not announce a stop.

### Repair

`SyncEngine::repair_debt` runs one pass: it reads the ledger back, asks the
account to re-read what it could not represent, publishes what came back, and
discharges only what the consumer acknowledged. Caller-driven rather than
scheduled, because repair is remote work against an account that may be
throttled or degraded and the consumer knows better than the engine when to
spend that budget. Caller-driven repair still uses the account's sync scheduler
admission, checks provider-declared scope throttle keys and account holds after
admission, and retains an activity guard through the pass. Under a Pause or
CheckpointNow boundary it waits for `Run`, exactly as a bulk mutation campaign
does (`SyncControl::wait_until_running`), then re-reads the ledger before
planning: an enterprise user who asked for a repair expects it to run once the
barrier lifts, not a transient `Error::Paused`. `Stop` refuses with
`Error::Paused`; shutdown cancels the wait and the pass. The orphan-teardown
timer uses the same gate in refusing mode and retries on its next tick.
The refreshed ledger is another wait boundary: repair rechecks the scopes it
actually plans, the current incarnation and holds after that read, releasing
admission and activity before waiting or replanning on refusal.
A dropped queued admission frees its scheduler lane slot at once: `admit`
prunes cancelled waiters before its capacity check, and the dispatcher never
hands a permit to a cancelled waiter.
Provider deferrals and stream termination record all throttle observations.
The public low-level `repair::run_repair_pass` remains available for callers
that own their own admission; `SyncEngine::repair_debt` supplies these gates.
Both return how many requested sightings the pass's writer turns closed or
replaced, counted from the writer's verdicts once each turn is durable, never
from the account's answers: a refused split, a stale binding, a non-covering
proof and a deferred attempt count nothing, so a failed attempt is never
reported as progress. An accepted split counts though its residue stays owed:
the sighting was answered and its debt moved onto the children. A scope whose
recovered ids were published parks its resolutions until the consumer
acknowledges the batch; they apply then, if their bindings still hold, and are
not in the count.
It takes no coverage ledger: the writer publishes the recovered ids against
its own ledger, so the delivery gate passed in must be bound to that same
ledger. It takes no debt ledger either: it plans from the writer's own,
read through the handle.

**A repair result answers only the sighting it was planned against.** A pass
plans one request per open sighting with a repair target
(`DebtLedger::repairable` yields a `RepairCandidate` each), so a key seen
missing in two domains is repaired once per sighting. Every evidence write to
a sighting (insert, rediscovery, a replayed or imported receipt, a split's
children, a crossed barrier) stamps a fresh `EntryRevision`, and every
`RepairResolution` carries the `RepairBinding` (revision plus the walk
generation a split stamps its proofs with) of the sighting it was planned
from. The writer applies a result - discharge, split or attempt charge - only
while the entry is open and still holds a sighting at that revision
(`DebtLedger::binds`), and `discharge_repaired` and `replace_obligation` take
the binding, not a generation; anything else is refused and the next pass
plans against what the entry now holds. A result closes ONLY its own sighting,
for an object target too: an `OutOfScope` answer for scope A says nothing
about the same object missing in scope B, and a recovery was published to the
scope that owed it. `CoveredBy` is checked against the bound sighting's
domain; a split consumes the bound sighting, its children take that sighting's
domain, and the parent stays open on any other. A split's proved domains still
enter the global proof sweep at the binding generation, as any coverage proof
does, but only inside the answered sighting's scope: a split proving a domain
in another scope is refused whole (`ProofOutsideScope`), since its proofs
would discharge debt the request never named while its recovered ids were
published under the scope that did. The walk generation cannot decide binding: a prior attachment's receipt
can carry a generation this attachment's walks have not reached so a fresh
observation lands under it unseen, and a replay is indistinguishable from a
new observation. Revisions are process-unique and never encoded, so a decoded
entry is a fresh incarnation and a result planned against another writer's
ledger matches nothing.

`Account::repair_inventory` takes a stream of `InventoryRepairRequest` and
yields correlated outcomes. Not `get_stream`, which hydrates known ids at a
projection and cannot express region replay, completeness proof, or
authoritative absence. The default implementation refuses PER REQUEST rather
than terminating the stream, so every attempt gets its answer and unsupported
repair classifies straight to `OperatorBlocked` instead of burning a transient
budget on a capability that will never exist.

Correlation is by engine-issued `RepairAttemptId`, not by `ObligationKey`. The
key identifies durable debt, not one execution: an attempt may be retried after
a stream terminates, a stale event may arrive from an abandoned stream, and the
same key may be reopened at a newer generation - so key-only correlation risks
applying an old result to a newly reopened instance. Exactly one terminal
outcome per accepted request; a duplicate or an unknown attempt is dropped. An
outcome is paired with its request's target, and a region proof with the
planned domain, BEFORE any recovered id is collected, by the same rules the
writer applies again at apply time (`check_region_proof` in
`cursor/ledger.rs`): a region is answered only by `RegionRecovered` or
`Replaced`, an object only by `ObjectRecovered` or `DefinitivelyIrrelevant`
(whose evidence speaks for one object), and a proof naming another scope, a
`CoveredBy` that does not cover, a split with a barrier child, a child reusing
the request's key or lineage root, or an uncovered empty residual, or an
unknown proof shape is provably invalid. Such
an answer publishes nothing and becomes `RepairResolution::Refused`, charged
as a deferral is, only while the entry is still `Automatic`
(`DebtLedger::charge_result`). `Terminated` explains why a
stream stopped and does NOT answer for outstanding requests: those become LOCAL
deferrals, because recording a conclusion nobody reached is the same invented
certainty the coverage model exists to prevent.

`DefinitiveIrrelevance::detail()` supplies the account's support detail for
irrelevant-object resolutions. Its exhaustive match in `bifrost-types` requires
every new evidence variant to state its detail; the engine retains that text
rather than substituting an empty fallback.

Ledger entries retain the account-minted `InventoryRepairTarget`. Without it the
executor cannot reconstruct a request at all - key, domain and error are engine
or diagnostic facts, and the error in particular must never serve as a repair
descriptor because classifications change between revisions.

**Repair publishes ids, never object state, and that is what removes the race it
looks like it should have.** Walk pages deliver entries as `Change::Inventory`
observations a consumer may seed a baseline from; repair runs outside any
baseline walk and guarantees only that its event carries an id, so it keeps the id, discards the entry and publishes
`ObjectChange::Created`. A repair publication therefore carries no payload that could overwrite a newer
representation and nothing to insert after a tombstone; a stale repair `Created`
is resolved, like a stale walk entry a consumer treats as a hint, by hydration
returning not-found. So there is no conditional application, no tombstone
requirement, no version-relation hook, and no lease held against polling. This
matters because `ServerVersion` could not have arbitrated it anyway - `ETag` and
`StateAt` are equality tokens, `ModSeq` orders only within a UIDVALIDITY epoch,
and the type derives `Eq` and not `Ord` for exactly that reason.

The entry still crosses the ACCOUNT boundary on `ObjectRecovered`, because
building it is the proof that the representation failure which raised the
obligation has healed; an id alone would only prove the object still exists. The
engine validates it (one entry, matching id, right request kind), keeps the id,
and drops the rest.

**One publication, and one writer request, PER SCOPE.** A pass plans across
every repairable obligation in the ledger, which can span scopes, so the
recovered ids are grouped by the scope they were recovered from and each group
is broadcast as its own `MultiplexerEvent` with `EventScope::Cursor(scope)`.
`MultiplexerEvent::scope` is the routing key a consumer files or filters on, so one batch stamped with whichever
scope happened to be recovered first delivers scope B's ids as scope A's, or
drops them. The RESOLUTIONS are grouped the same way, which is what keeps
discharge honest after the split: an obligation discharges only on an
acknowledgement of the batch that actually carried its id, never on a sibling
scope's batch. Within a scope the pass is still all-or-nothing.

Discharge happens on the consumer's explicit `ack` acknowledgement
of the repair publication,
and both halves are recorded as `DischargeEvidence::RepairedAndPublished`.
Neither alone suffices: an account recovery nobody was told about leaves the
consumer unaware, and a published id with no successful account result merely
repeats an id. An unacknowledged recovery costs an attempt and stays owed. The
bar is deliberately no higher than the successful path's: a durably acknowledged
announcement of the object is the most any walk ever achieves for it, so demanding proof
of successful hydration would fuse two failure domains - coverage asks whether
enumeration announced the object, hydration asks whether a projection can be
fetched now, and a later hydration failure belongs to the hydration lane and its
`ItemOutcome`.

`DefinitivelyIrrelevant` discharges and publishes NOTHING: absence from an old
inventory snapshot is not a deletion to apply against current state. It is a
typed account conclusion, never a status code - a 404 may mean deleted, moved
out of scope, permission lost, wrongly routed, or not yet replicated. Google's
variant is `AbsentUnderCursorBridge`, and it rests on the Gmail cursor being
anchored at the historyId sampled BEFORE the walk that raised the obligation, so
any deletion since is carried by the change stream. Under a different cursor
model the same `NotFound` would not be dischargeable.

Region discharge needs proof, never just entries. `RegionRepairProof` is
`ExactReplay` (identity-checked: the account consumed the exact region its own
token named), `CoveredBy` (checked with `CoverageDomain::covers` against the
bound sighting; one that does not cover is a refusal charged to an
`Automatic` entry, or an account answering every pass with it would keep the
sighting planned for ever), or
`Partitioned` (the account asserts the split where the extent is opaque and the
lattice cannot do set algebra over it). A split's residual children each take
the answered sighting's whole domain, so a non-empty residual conserves the
extent by construction. An empty residual claims its proofs accounted for
everything, and is refused (`ResidueUnaccounted`) unless the union of the
split's own proofs, retained proofs excluded, covers the answered domain; an
account that consumed an opaque region whole answers `ExactReplay`. A residual
holding a barrier is refused whole (`BarrierResidual`): a repair has no walk
position to record an incident against, and a target-less entry would be debt
nothing retries, so the parent stays owed and the charged refusals bound the
loop into an operator-visible block. A `RegionRecovered` with entries has a
proof that counts those entries as accounted for, so its
`RepairResolution::Replaced` carries `needs_delivery` and waits for the
acknowledged publication exactly as an object recovery does: without it, the
region stays owed and the pass costs an attempt. A proof-only `Replaced`, or a
recovery with no entries, applies at once.

Retry budgets accrue per LINEAGE, counting completed outcomes only. A crash
after provider work but before acknowledgement must cost a repeated attempt, not
a consumed budget. Per-key budgets would be evaded by re-minting an equivalent
obligation each pass, so `replace_obligation` is an atomic parent-to-children
swap - appending would double-count the extent and replay the parent forever -
and children inherit the lineage. A child already open under a different
lineage, or whose key is another live lineage's id, is refused outright
(`ChildCollidesWithForeignLineage`) rather than silently given two lineages; a
child reusing its parent's or its lineage's own key is refused
(`ChildReusesLineageKey`); and a split arriving for a parent that is no longer
`Automatic` - an operator blocked or waived it, or its budget ran out, while the
result was in flight - is refused (`PolicyNoLongerRetrying`) and charges
nothing, because accepting it would discharge the only entry carrying that
decision and hand the debt to fresh `Automatic` children.

**Where the budget lives.** A lineage's identity is its root key: an entry with
`parent: None` is its own lineage, and a child's `parent` names the root
directly - lineages are flat by construction, and the codec refuses a row that
is not. The count lives in the ledger's own `lineages` table (a
`LineageBudget { attempts, exhausted }` per lineage id), NOT on any entry.
Because a replacement always discharges its parent, a count on the root entry
would put the one cap on a key-rotating loop onto a discharged entry:
compaction would have to pin discharged roots, and expiry would write
`OperatorBlocked` onto the discharged root while every open child kept its own
`Retrying` policy, so the cap would never bind after the first split.

One private `settle_lineages` pass runs at the end of every public mutator. It
keeps a row exactly while the ledger RETAINS a member of its lineage, open or
discharged, whatever that member's policy. A discharged member counts because
`upsert` reopens a rediscovered entry with its history intact, so dropping the
row at discharge would let a provider alternating a covering walk with a
rediscovery reset the budget every cycle; the row goes when compaction folds
the last member, which keeps the table bounded by the entry map. It blocks
every open `Automatic` member when the row is exhausted. Entries carry no
attempt count: `DebtLedger::lineage_budget(key)` returns the retained member's
`LineageBudget { attempts, exhausted }` by reference, or none for a folded or
unknown key. Waived and `OperatorBlocked` members are never written, and
discharged entries are never touched. Exhaustion is sticky - a later charge with a larger budget does not
reopen a lineage - so a member that joins a spent lineage later (a closed
sibling rediscovered, say) comes back blocked.

Charging: `record_attempt(key)` charges `key`'s lineage only while `key` has an
OPEN entry. A result for an obligation discharged while its attempt was in
flight charges nothing, folded or not; that cannot let a loop escape the cap,
because a key with no open entry is never planned again. A result for a key
re-raised as a fresh occurrence meanwhile charges nothing: the writer checks
the binding before it charges, and the re-raised sighting carries a fresh
revision. Every repair result that closes nothing - a refusal (a malformed or
colliding split, a non-covering `CoveredBy`, an unknown proof, an outcome
refused before publishing), a deferral (the account's own, or one the pass
made for an unanswered request, an unusable recovery or an unknown outcome),
and a recovery or region proof never delivered - is charged through
`charge_result`, which charges only an entry still `Automatic`: one an
operator waived or blocked while the result was in flight is no longer
retried, so no result for it, a provider deferral included, says whether
automatic retry of the lineage works, and charging it would spend the budget
its automatic siblings share. The writer calls `record_attempt` for no
repair result. A `Stalled` replacement is charged through
`charge_lineage` with a lineage the writer's repair handler
(`engine/writer/repair.rs`) resolved via `open_lineage` BEFORE the swap, since
the swap closes the answered sighting, and with it the key when that was its
last open one.
Progress is judged across closure, granularity and repair authority, not
extent equality: turning one opaque region into three addressable objects is
progress at identical extent, while repartitioning into equally opaque children
is not, and only the multi-dimensional test gets both right. A proof is
progress only when it leaves no residue (the split's own proofs were checked to
cover the sighting): every residual child takes the answered sighting's whole
domain, so the ledger cannot see a partial proof shrink what is owed, and
crediting one would let an account repeat the same partial proof with a fresh
child key every pass and never be charged. The ledger does not remember what a
lineage proved: that measures novelty but bounds nothing, since an account can prove a
new sliver of an unbounded window forever. The cost is that a provider making
real partial progress over more passes than the budget blocks the lineage for
an operator.

**Unverified against a live provider:** region repair has no provider implementing it (Graph's
region is a barrier by construction), so `ExactReplay`, `Partitioned` and
lineage splitting are exercised by tests rather than by a live provider.

### Ledger compaction

The entry map is bounded, like its two neighbours: `proved` drops any proof
that can no longer contribute to an open obligation or barrier, and
`record_proof` removes every barrier a retained proof or union covers. Repair
churns entries fast enough that retaining every discharged entry for audit
would grow without bound.

**Only `Discharged` entries compact, into a per-scope count plus an audit root.
Every `Unresolved` entry stays a live entry, waived ones included.** The line
falls out of `ProofStatus`. `Discharged` is TERMINAL: something proved the
coverage and nothing transitions it again, so a count plus a root loses nothing
anyone could act on. `Unresolved` is not terminal even when waived - a waiver is
a policy decision that stops the entry blocking completion and leaves the proof
`Unresolved` forever by design, and a later walk with a covering domain can
still discharge it. Compacting a waived entry would destroy an `ObligationKey`
an operator may still need and a proof may still land on. That is also what
preserves the proved-versus-waived distinction BY CONSTRUCTION rather than by
bookkeeping: only the proved side folds, so the waived entries are exactly the
ones left in the table in full.

`DischargeAudit` is `{ count, root: [u8; 32], latest_generation }` per
`CursorScope`. The root is a DETECTION root: the 256-bit wrapping SUM of
per-entry SHA-256 fingerprints over (key, generation, evidence discriminant).
Folding a candidate history and comparing detects a divergence - a discharge
that quietly vanished, a corrupted durable row - and that is the whole claim.
It is NOT proof of exact history: a sum of digests is weaker than its summands,
two histories can in principle fold alike, and nothing here defends against an
adversary who picks obligation keys. Addition rather than XOR because a key
discharged, folded, rediscovered and folded again must count twice, and XOR
would cancel it. `DischargeAudit::fold` and `discharge_fingerprint` are public
so an audit can rebuild a root without reimplementing the framing.

The fingerprint is SHA-256 because the additive fold makes the summands'
collision resistance load-bearing: a 128-bit FNV-1a folds two short-key
histories to identical count, generation and root, and a regression test keeps
that pair.

**The audited history is narrower than the word suggests.** Only
`(key, generation, evidence KIND)` enters the fold. Repair attempt ids, covering
domains, `ReplacedByChildren` child lists and `ProvedIrrelevant` reason text are
INVISIBLE to the root at any hash strength - they are diagnostic payloads that
legitimately change between revisions, and hashing them would make the root
disagree with itself across a refactor. An audit comparing roots is comparing
which obligations closed at which generation by which kind of proof, and nothing
else.

It deliberately cannot answer "was key K discharged" on its own. Open debt is
the actionable state and is retained in full; an exact index means retaining the
keys, which is the growth this removes; and a probabilistic index errs by
reporting DISCHARGED for something that never was, which is the silent-loss
shape the whole coverage model exists to prevent.

Compaction runs at the END of `ingest` / `ingest_debt_only`, in the single
writer, once the entry map crosses `COMPACTION_THRESHOLD` (512);
`compact_discharged` is public for a consumer that knows a repair burst just
closed. Running only at a fold boundary is what makes it safe against a
concurrent transition rather than merely unlucky to race one, and the removal
itself is inert by construction: `discharge_repaired` and `replace_obligation`
already bail on `!is_open()`, and the foreign-lineage check only fires on an
open entry, so a removed terminal entry and a present one give the same answer.

That includes the lineage. The retry budget lives in the ledger's `lineages`
table and a child's `parent` is an
identity rather than a link anything dereferences, so every discharged entry
folds and nothing is pinned. `DischargeEvidence::ReplacedByChildren` also names
entries, and no reader dereferences that list for a decision either - it is
evidence, not a link.

Accepted cost: a compacted key rediscovered later is raised as a NEW entry, with
`first_seen_unix_seconds` at now and - unless its key is still a live lineage
id - the budget at zero, where an uncompacted discharged entry would have kept
both. The exception is a compacted lineage ROOT re-raised while members of its
lineage are still retained: its lineage id is its own key, it finds that row,
and it rejoins the lineage's budget, the conservative direction. The entry was proved covered before it
was folded, so a re-raise after proof is a fresh gap rather than a continuing
one. `DebtLedger::is_empty` counts the audit table for the same reason: a caller
that skips writing an "empty" ledger must not erase the only surviving record
that those obligations existed. Its contract is "every durable part is empty" -
entries, barriers, audit table, retained proofs and lineage rows - so an empty
ledger encodes the same as `DebtLedger::default()`, which is what
`get_ledger` returns for an absent row, and a backend may treat the two
interchangeably. Retained proofs count because proof pruning happens only in
`record_proof`: `discharge_repaired` and the parent discharge in
`replace_obligation` can close a proof's last open target without pruning it,
an acknowledgement token's per-report evidence ledger holds a proof and nothing
else by design, and proofs feed `latest_generation`, which seeds proof ordering
on restart.

Pruning stays in `record_proof` alone by decision, not oversight. A dead proof
left by repair, or by a rediscovery at a newer generation, costs durable bytes
until the next `record_proof` reconsiders it. Pruning in those mutators as
well can remove the sole holder of the `latest_generation` maximum, which
seeds restart ordering, and in `replace_obligation` a prune moved after the
swap would count the residual children (which take the parent's domain) as
targets and keep the split's own proofs alive for nothing. `record_proof`,
called before the swap, is the prune point.

A split's residual children are stamped with a generation the writer issues
from the coverage allocator when it applies the result, strictly above the
binding generation the split's proofs carry. A child is the repair's own
observation, not the planning walk's: stamped at the binding generation it was
dischargeable by the split's own proofs joined with any retained proof that
filled the gap (another open target in the scope keeps both alive), or by a
walk issued after the binding that proved the parent's extent before the
repair saw the child. The fresh stamp admits only walks issued after the
residue was recorded; a walk already in flight costs a redundant repair.

A proof discharges an entry at an EQUAL generation, by decision, in either
order. A walk's completion is cumulative, so a later clean report of the same
walk that omits a gap says the walk resolved it; and an earlier same-walk
proof of a domain that meets debt the walk raised there afterwards (kept
alive by another target, then swept on another proof) can only arise if the
proof claimed ground the walk had not yet enumerated. Strict ordering would not
stop a `Complete` domain that claims more than the acknowledged enumeration
walked (a prefix, or a resumed suffix, reported over the whole scope), and it
would strand a barrier that a split proof at the binding generation clears.
Soundness rests on what may prove, settled once in the engine rather than per
producer:

- **A page never proves.** A page has walked a prefix of the domain its report
  names, and no provider coordinate lets it name that prefix (Gmail and Graph
  delta have none), so `PagePublisher::publish_inventory` records an ordinary
  page's report as debt only (`PageClaim::Debt`, the report through
  `CoverageClaim::debt_only`).
- **Only a walk's completion proves**, and only for a walk that began at the
  domain's start. The producer contract is that the completion report is
  cumulative over the whole walk (`InventoryBatch` coverage doc). Fusion
  publishes it on the terminal `Done`, recording debt only when the walk was
  resumed from an acknowledged position, which walked a suffix while naming the
  whole scope. The backfill runner HOLDS each page until the next stream event
  and publishes the last data page with the completion's report
  (`PageClaim::Terminal`), so the proof reaches only a receiver that also got
  the walk's last data page; a separate proof-only publication after it would
  let a receiver that never saw that page acknowledge the proof. A clean empty
  partition sends an acknowledgement-bearing empty batch with the verified
  extent. A folder that emptied can then discharge its released barrier
  before the completion sentinel makes the walk durable. A completion holding
  a barrier flushes the held page debt-only before it is judged, because the
  barrier records the last accepted checkpoint as its resume point.
- **Incomparable barrier regions get a fresh whole-scope retry.** A positional
  or provider-defined region, or a UID range from a retired UIDVALIDITY,
  cannot be proved by overlapping successor coordinates. Once the barrier is
  eligible for retry, request full inventory from the beginning. An
  acknowledged complete full-scope report can supersede the old region at the
  normal proof generation. This lets a recreated folder finish syncing
  without asking the operator to accept loss.
- **A partition's completion proves only the partition it walked.** The
  runner holds the completion's domain to `CoverageDomain::for_partition` of
  the request (`backfill::extent::terminal_extent`; page bounds compared
  without the snapshot rule, since a report is compared with its own request).
  Within the request, the last page carries the proof (`PageClaim::Terminal`).
  Same scope and wider (a `Full` report over a window) closes the window but
  proves nothing (`PageClaim::TerminalDebt`): beyond the request the report is
  not evidence, and narrowing it would rebind its debt. Another scope, epoch or
  unrelated coordinate is a contract violation: the held page is flushed as
  debt and the partition terminates, since the completion may describe another
  enumeration and its `end` cannot stand for the window either. A wider
  completion with a barrier follows the same refusal path before judgment.
  This keeps a retry from blocking on inventory outside the requested partition.

An acknowledgement proves only that the acknowledging receiver committed the
publication it names, not the walk's earlier pages: a receiver that joined
mid-walk could otherwise acknowledge a completion over pages another receiver
lost. For backfill this is closed by the walk's undelivered watermark. Every
runner-minted page carries the scope's reading from the start of the WALK
(`run_partition`'s `undelivered_before`, one reading for every partition of the
walk) in its receipt, as the completion marker does. When the writer
acknowledges a page whose reading no longer matches, it writes no row and admits
no proof; the claim's debt is kept, and the consumer is answered
`Withheld(WalkNotWhole)`. This covers every lookup arm, the receipt replay
included. Registration folding on the backfill lane keeps a predecessor's
proof only when its receipt carries the survivor's reading. A page evicted at
the registration cap is counted as lost, because the departure sweep can no
longer see it. `BackfillScan::begin_walk` re-checks the previous attempt's
baseline, so a loss landing between selection and the next walk restarts that
walk from scratch rather than becoming its baseline. A loss recorded while the
writer awaits the store, after its check, is handled by the completion
marker discard: the walk's discard removes the row, but
the proof stands.

Fusion cannot use a loss count: its checkpoint-free pages are never registered,
so their loss is recorded nowhere, and its terminal `Done` installs the change
cursor, which a proof check alone would not withhold. It runs inside an
ESTABLISHMENT WINDOW instead (`cursor::establishment`, held with the fences on
`PendingCoverage`). The walk opens it after its lineage decision and before its
first send; opening over an undisturbed, unconfirmed window extends it back
over the previous attempt. Any numbered receiver's departure while a window is open
DISTURBS it, in one ledger transition: every change publication of the scope
from the window's opening up to then becomes void, and its outstanding change
registrations are retired with their debt carried, so none can fold into a
later token. Joining leaves the receiver holding the prefix in place. Then:

- a change registration of a disturbed scope is refused before the mint: the
  walk answers `FusionOutcome::Undelivered` (the owner retries), and an
  installed live drive's next publication is refused, which terminates it with
  the scope-restart error, so the scope is walked again;
- a controlled live drive does not wait for that publication: it asks the
  window at its start and again on every disturbance while it waits on the
  provider (`PendingCoverage::disturbances`, an account-wide wake the drive
  answers by re-asking for its own scope), and a disturbed scope gets the same
  fenced scope-restart termination. A closed delivery ends it quietly instead,
  and a pause or stop already in force wins. The start check is also what
  catches a voided cursor a reattach staged and cut over: its first drive
  restarts the scope before publishing;
- the cursor install checks the window too (best effort at that instant: a
  later disturbance is caught by the rules around it);
- the ack writer answers a void publication `Withheld(WalkNotWhole)` BEFORE any
  claim, fence or watermark is consulted, in the same ledger transition as the
  claim lookup (`claim_checkpoint_unless_void`), so neither a later row's
  watermark nor a disturbance landing mid-lookup can answer it durable: no row,
  no proof, the receipt's debt re-imported. "Void" is judged when the consumer
  SUBMITS the acknowledgement (`WriterHandle::ack`, under the coverage guard,
  carried as `AckRequest::admitted_whole`), not when the writer reaches it: an
  acknowledgement submitted before the disturbance is not refused for it, so a
  sole consumer that acknowledges `Done` and then drops its receiver during a
  detach still receives a durable acknowledgement if its write lands.
  Its retired claim is answered from the receipt or the folded watermark.
  Admission carries no receiver identity.
  Overlapping numbered receivers that acknowledge certify the prefix in one
  shared consumer state. Each retry is judged at its own submission. An admitted acknowledgement
  answered `AlreadyPersisted` (a later row landed first, its own exact cursor
  possibly never) is remembered as landed, so its retry gets the same answer;
  a void publication can therefore now be written or answered durable when the
  disturbance landed between submission and dispatch, not only during the
  store write. A handle built without the coverage (test
  doubles) leaves the judgment at dispatch;
- the window closes only when a change row numbered at or above the walk's
  terminal `Done` is durably written undisturbed. An intermediate page's row
  certifies only its own prefix. A void publication whose write landed anyway
  (the disturbance landed while the write was pending) is remembered, so a retry is answered durable as
  before;
- a change acknowledgement of an unconfirmed window writes a restart intent
  atomically with its row. The acknowledgement clears its own intent only
  when the terminal window is confirmed undisturbed. If a receiver departs
  during the store call and the process exits before the live drive's restart
  is durable, attach uses the intent to retire the row and record the scope's
  rebaseline before resuming or adopting any saved receipt. A crash before
  confirmation is saved can also cause an extra walk. Enterprise users expect missing mail
  to be offered again after a crash;
- a reset, lineage begin or account reset clears the scope's state.

The restart rides the scope's first admitted, undeferred drive.
Acknowledgements submitted after the disturbance write no row, and any row
from an earlier submission carries the restart intent. A turn deferred by
`defer_changes` returns before the check. On IMAP, the only provider that
defers, a deferred changes turn means establishment is deferred too for the
same capacity state, so asking there
would broadcast `Terminated` and raise a declined recovery on every poll
without restarting any sooner. A downstream provider that defers changes while
establishment could proceed also waits for its next undeferred turn. A
terminally parked poll task does not restart a voided scope: a receiver
departure is no reason to retry a provider failure already classified
terminal, and a reattach clears the park. A reattach's cutover admission does
not consult the window either, so a voided staged cursor is installed and its
first admitted drive restarts it before opening the provider stream; refusing
it at admission would leave the scope cursorless with nothing owning its
establishment, and the void window still blocks its acknowledgements. An
ordinary live change batch has the same
replacement hole (A departs with a batch unacknowledged, B acknowledges a
successor) outside any establishment, and so does a live batch sent while no
numbered receiver is live (its registration is retired, its cursor still
installed); this window does not cover it. The window's scope restart is NOT a
recovery for it: a provider whose fresh establishment is `Ready` samples a
server head past the lost batch and past anything that arrived since, and a
same-lineage re-walk keeps rows the lost batch deleted, so applying this
window to the live lane would lose mail the engine delivers today. Replaying
from the last durable row is not one either (a snapshot-diff cursor cannot
replay a deletion, and provisional reattach rows are not a certified floor).
It is a live delivery gap instead, answered by a rebaseline sweep of the
scope: see "Live delivery gaps" ([rebaseline.md](rebaseline.md)) under the rebaseline demands.

Restart seeds the allocator from durable rows only, so a receipt the previous
attachment minted can carry a generation this attachment issues again. No
durable high-water mark is needed while no such receipt's proof can persist:
every pre-restart receipt fails `minted_here`, a foreign backfill receipt is
withheld before lookup, and a foreign change receipt contributes debt only,
its proof staged on the candidate the foreign withhold drops.

The proof-retention sweep that ends every `record_proof` indexes the
open targets by scope once per sweep rather than scanning every target per
proof. Each scope stores the oldest target overall and by time, UIDVALIDITY,
stable page snapshot, or exact provider region. Unstable page snapshots
cannot join. The mixed-workload retention test compares against the scan.

The discharge pass builds one `ProofIndex` per `record_proof`. Per scope, a
full proof and exact provider-region proofs need only their newest generation.
Time, UID and stable page intervals use a balanced index ordered by interval
start, with UIDVALIDITY and snapshot identity selecting their buckets. The
index skips subtrees outside the coverage frontier or generation cut and
takes an entirely eligible subtree's furthest endpoint in one step. This
keeps acknowledged inventory moving without relaxing the requirement that
every part of a discharged target have sufficiently recent evidence. The
mixed-workload discharge test compares against the original union scan.

### Restored generation baseline

Before exposing registrations or starting producers, attach loads the durable
ledger and seeds the coverage counter strictly above every retained entry,
barrier, proof and compacted discharge audit generation. A failed load refuses
attach and closes the opened account; it never starts an unseeded producer.
The lifecycle guard excludes the preceding attachment's writer during this
handoff. The writer still owns ledger mutations, while PendingCoverage issues
walk numbers from that restored baseline. Issuance remains synchronous for the
shared coverage owner: forwarding every walk number through the writer would
add an asynchronous round trip without changing this restored ordering.
Delayed rediscovery cannot lower a
debt or barrier generation. Exhaustion refuses to wrap the counter. The first
covering walk after restart can therefore settle old debt, as a mail user
expects, without waiting for an attachment-local counter to catch up.
Publication numbers retain their separate instance identity.

### Repair counts, waived-barrier warnings and audits

Repair pass counts come from the writer's verdicts (see "Repair"): deferred,
unanswered, refused and stale results count nothing, and resolutions parked for
a consumer acknowledgement are not counted. An operator must not see a failed
repair attempt as progress.

Waiving a barrier suppresses only its barrier warning. Non-barrier obligations
on that same page still produce the ordinary incomplete-coverage warning and
count only those remaining obligations. Operator acceptance of one region must
not hide unrelated missing mail. Backfill and inventory fusion validate removal
projection before judging a page's barriers, including crossing waived barriers:
a page the engine cannot project must neither install a blocking incident nor
cross an accepted incident for removals it could never deliver. Completion
reports carry no removals and require no removal projection.

- `DebtLedger::latest_generation` includes all terminal rows and per-scope
  discharge audits. Audits currently have no eviction path: `audit_for` adds
  scopes and `fold_discharged` merges generations. A bounded audit cache would
  require a separately persisted generation high-water mark before eviction.
- A newly recorded barrier inherits a retained entry's operator decision.
  If a snapshot contains both forms of the key, crossing uses the
  incident's decision and preserves its waiver in the resulting entry.

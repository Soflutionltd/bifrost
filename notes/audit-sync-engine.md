# Audit: sync engine and state (engine/, cursor/, delivery/, types.rs)

Scope: `crates/sync/src/engine/`, `crates/sync/src/cursor/`, `crates/sync/src/delivery/`,
`crates/sync/src/types.rs`, checked against `notes/original-bifrost-sync.md`,
`notes/original-sync-engine.md`, `notes/original-sync.md` (with
`notes/original-account-trait.md` as context). I followed questions into
`crates/types/src/wire/cursor.rs`, `crates/types/src/cursor.rs`,
`crates/sync/src/engine_errors.rs` and `crates/sync/src/control.rs` where the
answers lived. No `reference/`, `docs/`, other notes or git history were read.
Code comments were read as claims; where I relied on one I say so.

Severity labels on defects: P1 = silent data loss or permanent wedge a user would
hit; P2 = wrong behaviour in a plausible path; P3 = smell or latent hazard.

---

## 0. Summary verdict

The plan described an engine whose state model was simple: a protocol emits a
`Checkpoint` inside a `Batch`, the consumer persists `(items, checkpoint)` in one
transaction, the engine keeps an in-memory cursor registry and an envelope codec
with a migration chain. About 200 lines of `AccountSlot`, a `CursorRegistry`, a
three-method `CheckpointStore` (`put_change`, `put_backfill`, gets).

What exists is a durable, fenced, generation-versioned, single-writer state
machine with an acknowledgement protocol, an outbox-style replayable ack token,
a durable "debt ledger" of coverage obligations with operator waivers and a
SHA-256 additive audit root, scope lineages for identity generations, attachment
fences, lane generations, retirement ops, provisional rows, and a numbered-receiver
broadcast gate. My scope alone is roughly 41,000 lines including inline tests
(about 30,000 production); the sync crate is about 91,000 lines of `src` plus
27,000 lines of integration tests. The plan's whole engine, every module, would
plausibly have been 8-12k.

Three headline judgements:

1. **The ack-driven, engine-owned durability model is a real and mostly
   argued departure from the plan, and the plan was internally inconsistent
   here, so some departure was forced.** But the code resolved the
   inconsistency the expensive way: it made the engine the owner of durable
   state and then had to build an outbox protocol (ack tokens with replayable
   receipts, attachment fences, provisional rows) to keep the engine's store
   consistent with a consumer store it cannot transact with. The plan's other
   reading - the consumer persists engine state *inside its own transaction* -
   would have made most of that machinery unnecessary. This is the single
   biggest structural choice in my scope and I think it went the wrong way.
   Section 3.

2. **The `CheckpointStore` trait has become the hardest component in the
   system to implement correctly, and it is the one the consumer must
   implement.** Fourteen methods, five kinds of atomic compare-at-point-of-effect
   obligation, a mandated ordering helper, compaction rules, idempotent retirement
   ops that survive clears, and a `#[macro_export]` delegation macro to help
   wrappers get it right. The only implementation in the repository is in-memory.
   An enterprise client's correctness now depends on ratatoskr reproducing these
   semantics in SQLite by reading doc comments. Section 4.

3. **The broadcast ring is the wrong primitive once acknowledgement exists.**
   The plan chose `broadcast` when the output was fire-and-forget. With acks,
   coverage claims and backfill flow control bolted on, the code needed a
   1,500-line `ChangeDelivery` numbering gate to recover facts a single-consumer
   channel gives for free - and it still loses live changes on lag, in a way I
   believe can become permanent (P1 suspected, section 7.1).

On the plan tension I own (cursor envelope from a newer engine version): the code
kept the plan's classification (newer = `SchemaIncompatible`) but not its
ownership (who builds the error), builds it in three different places, heals it
in two different ways, and the *ledger* envelope - which the plan never imagined -
does not heal at all. Section 5.

---

## 1. Kept, changed, or lost: load-bearing plan decisions in scope

| Plan decision | Status | Notes |
|---|---|---|
| `SyncEngine` + builder, `attach(id, factory) -> Control`, `detach`, `shutdown`, `invalidation_sink`, `unsubscribe_push` | Kept | Same names. `attach` returns `SyncControl`. |
| `attach` flow: open, read capabilities, spawn multiplexer/backfill/push | Kept, grown | Now also: claim attachment fence, restore proof order from durable ledger, preflight every stored row, account-wide schema clear, per-scope lineage judgement, purge-blocked scopes, deferred inventory worker, supervisor, orphan-teardown retrier, bandwidth feed, control applier. |
| `detach` does not tear down server push subscriptions; separate `unsubscribe_push` | Kept | Plus `detach_with_teardown`, `remove_account`, `reattach`. |
| `AccountSlot` with ~10 fields, `ArcSwap<Arc<dyn Account>>` hot swap | Kept in spirit | `ArcSwap<Incarnation>` (account + generation), and the slot has roughly 40 fields. The generation pairing is a good, argued change (`types.rs` `Incarnation` doc). |
| `account_changes_stream -> EngineStream<SyncEvent<Batch<Change>>>` over broadcast; lag surfaced as a warning, not silent | Changed | Returns `ChangesReceiver` yielding `MultiplexerEvent { scope, event: Arc<SyncEvent<Change>>, checkpoint, publication }`; lag becomes `WarningKind::ChangeStreamLagged`. Not a `Stream` impl; `recv`/`try_recv` only. A second door, `account_changes_observer`, was added. |
| `Control` drop = graceful pause (checkpoint_now semantics) | Not verified in scope (control is another auditor's). |
| "Every `Batch` with `checkpoint: Some` triggers a synchronous `put_change`/`put_backfill` before the worker moves on" | **Lost, deliberately** | Persistence is now on consumer `ack(token)`, through a single writer task. The plan's own `sync-engine.md` said "ChangeCursor advances only on consumer ack", which contradicts this line; the code chose the ack reading. |
| Consumer persists `(items, checkpoint)` in one transaction | **Changed** | Consumer persists items plus an encoded `AckToken`; the engine persists the checkpoint in its own store afterwards and replays from the receipt after a crash. Two stores, bridged by an outbox token. |
| `CheckpointStore` trait + in-memory impl; storage-agnostic | Kept in name, unrecognisable in size | 14 methods vs the plan's handful. Still storage-agnostic. |
| Cursor envelope is **`pub(crate)`**, version engine-managed, consumers see only typed `ChangeCursor`/`BackfillCheckpoint` | **Changed** | The codec moved to `bifrost_types::wire::cursor` and is `pub` (re-exported from `bifrost_sync::cursor::envelope`). It is now a consumer-facing utility: the store trait is typed, so the consumer's store calls `encode_envelope`/`decode_envelope` itself. That inverts the plan's "consumers never see the envelope". |
| Envelope wire format: magic 0xB5, 3 reserved, u32 LE version, kind byte, scope, payload | Kept, nearly byte-for-byte | Varints replaced by u32 LE lengths (argued in a comment). `bincode` dropped for a hand-rolled codec with exhaustive, append-only tags - better than the plan for a durable format. |
| Migration chain `migrate_vN_to_vN1`, `MIN_MIGRATABLE`, same-version + synthetic forward/backward tests | Kept as a stub | `migrate_change_cursor` is a stamp; `MIN_MIGRATABLE == ENGINE_VERSION == 1`. But the protocol payload layer (`OpaqueChangeState::open`) is exact-match only, so the migration story the plan cared about ("20-hour re-sync") does not exist at the layer where versions actually change. Section 5.3. |
| Newer-version envelope -> `SchemaIncompatible` | Kept | Section 5. |
| `Fatal::SchemaIncompatible` surfaced; "consumer must clear the cursor"; "consumer can preserve inventory and only re-establish the cursor" | **Changed** | The engine clears automatically, account-wide, including every backfill row and completion marker, and re-walks inventory. Argued in code (ids minted under a disowned encoding). |
| Cancellation token tree engine -> slot -> workers | Kept | `root_cancel.child_token()` per slot, children per worker; plus per-scope liveness tokens in the registry. |
| `BoundaryRequest {Run, Pause, CheckpointNow, Stop}` | Kept (`crate::cancel`) | Not in my scope to judge. |
| `CursorRegistry` keyed by scope with a membership side index for `scopes_for_hint` | Kept, then grown | Plus incarnations, per-scope delete generations, topology generation, drive leases, liveness tokens, park verdicts, model/reach shape sets, lifecycle epochs. |
| Dependency policy: sync depends only on bifrost-types, not bifrost-net | **Lost** | `bifrost-net` is a normal dependency (`BandwidthMeter`, `BandwidthRegistry`, `BandwidthBudget` appear in `SyncEngine`, the builder, `attach` and `SyncControl`). Section 6. |
| `EngineConfig`, `ConcurrencyBudget` public | Kept | `types.rs`. `BackfillPolicy`/`BackfillStrategy` (TimeWindowed/UidRange/PageCount) replaced by account-advertised `InventoryPartitioning` plus two chunk knobs. |
| Clock skew: measure once per session, shift partition edges, `Warning::ClockSkew` | **Lost** | `BackfillConfig::clock_skew_warn` exists and its own doc says "read by nothing". A dead public knob. |
| `metrics` crate counters/histograms behind a feature | Lost (not in my files; tracing only) | I found no `metrics` dependency in `Cargo.toml`. The plan said these names were "settled, part of the public surface". |
| `dashmap`, `arc-swap`, `uuid`, `tokio-util` | Kept | `chrono` -> `jiff`; `bincode` dropped; `sha2` added for the ledger audit root. |

---

## 2. Argued or drifted

I classify each departure by whether some point in the code weighs it against the
plan's concern (argued) or whether it accreted fix by fix (drifted). Comments are
the only evidence available to me without history, so "argued" means "a comment
states the trade-off", not "the owner agreed".

**Argued, and the argument answers the plan's concern:**

- Ack-driven persistence (coverage.rs header, `delivery` docs). The plan wanted
  "checkpoint never durable ahead of the items it covers"; the ack does exactly
  that. The argument is sound; the cost it imposes is not weighed anywhere
  (section 3).
- Account-wide schema clear instead of per-scope healing (`attach.rs`
  preflight comment, `recovery/schema.rs` header): "a release that moves the
  envelope makes EVERY row unreadable at once ... healing each row per scope ...
  deleted the only evidence ... every completion marker survived to suppress the
  inventory walk". This is a real defect the plan's per-scope reading would have
  had. Good argument.
- Strict equality in `ChangeCursor::validate_envelope` with migration confined to
  decode (`wire/cursor.rs` `migrate_change_cursor` doc). Explicitly considers and
  rejects the range alternative. Good.
- Hand-rolled exhaustive-tag codec over bincode (`TAG_RESERVED` doc). Better than
  the plan.
- `Incarnation` pairing account + generation (`types.rs`). Answers a race the plan
  could not see.
- Per-scope delete generation separate from topology generation
  (`cursor/mod.rs` `RegistryState::scope_generations`). Answers a real
  over-fencing problem.

**Drifted - built one fix at a time, never weighed against the plan:**

- **The `CheckpointStore` trait's growth.** Every method carries a comment of the
  form "an earlier revision did X and lost Y". Nothing anywhere weighs the
  aggregate against the plan's "consumers wire their own; in-memory reference for
  tests". The trait went from "a key-value shim" to "a transactional state machine
  the consumer must implement", one defect at a time. This is the clearest instance
  in scope of the standing lesson "a fix that opens a new hole one layer up": each
  fix moved an invariant from the engine into the store contract, where nothing
  tests it except the in-memory impl.
- **The debt ledger's durable format** (`LEDGER_ENVELOPE_VERSION = 24`).
  Twenty-four schema versions of a pre-release durable format, most of them
  "adds tag N to the error vocabulary". The ledger serializes `ErrorDigest`
  (kind, scope, operation, provider, protocol, diagnostics), so every addition
  to `bifrost-types`' error taxonomy is a durable-format bump in the sync crate.
  Nobody chose that coupling; it arrived with "keep the last error as evidence".
- **`ChangeDelivery` numbering** (delivery/mod.rs "Three separate defects came
  from approximating that"). Each defect patched the broadcast; nobody asked
  whether broadcast was still the right primitive.
- **Public registry surface.** `CursorRegistry::claim_drive` is documented as
  "NOT the door a drive path may use ... stays only because removing a published
  item is not this crate's call". `publish_if_generation` is similarly kept
  "unchanged for callers that only hold the account-wide value". These are
  internals that leaked into `pub` and are now kept alive by the
  never-delete-a-capability rule. The rule was written for consumer capabilities,
  not for engine-internal synchronization primitives nobody outside can use
  correctly.
- **Two contradictory statements on multiple acknowledgers.** `types.rs`
  (`BackfillConfig::lane_capacity`): "Two acknowledging receivers are not a
  supported shape for this engine". `delivery/mod.rs` (`note_receipt`): "Several
  numbered receivers are a supported shape". Every receiver from
  `account_changes_stream` is numbered and may ack. The contract is unsettled.

---

## 3. The durability model: plan vs code, and which is better

### What the plan said (two incompatible things)

- `sync-engine.md`: "The consumer atomically persists `(items, checkpoint)` in one
  transaction", and separately "A `ChangeCursor` advances only on consumer ack".
- `bifrost-sync.md`: "Every `Batch` with `checkpoint: Some(c)` triggers a
  synchronous `CheckpointStore::put_change` ... before the worker moves on. This
  is the consumer-side guarantee."

The second is not actually safe: the engine would persist a checkpoint before the
consumer committed the items. The first is safe if the consumer's transaction is
the only durable write.

### What the code did

Engine-owned durability with a consumer ack: the producer registers a coverage
claim and mints an `AckToken`; the consumer commits its items (and, if it wants
crash-replay, the encoded token); it calls `SyncEngine::ack(token)`; the single
writer task applies `CheckpointTransition { checkpoint, ledger, row_tag,
expected_generation }` atomically to the consumer-provided `CheckpointStore`.

### Why I think this is the wrong resolution

The consumer already owns a transactional store - it has to, for the items. The
engine's state that must be atomic with those items is small: a checkpoint and a
ledger delta. If the engine handed the consumer an opaque "state delta" (bytes, or
a typed value with an encoder) to commit **in the same transaction as the items**,
then:

- There is no second store to keep consistent, so no attachment fences against a
  store that runs writes after the engine stopped awaiting them, no provisional
  rows, no lane generations compared "at the point of effect", no ack-token
  receipts replayable across process restarts, no "a store failure is evidence the
  consumer took delivery; a rejection is evidence about the caller" taxonomy.
- The consumer's "persist the ack token beside the batch and replay it after
  restart" obligation, which a consumer will forget and which then silently stalls
  progress, disappears.
- The engine's read path becomes "load my state blob at attach", which is exactly
  the plan's model.

What it would not remove: the in-memory coverage claim bookkeeping (still needed to
compute the delta), the debt ledger semantics, the backfill flow control. Those are
real. But I estimate that a third to a half of `engine/writer/` (about 6,600 lines),
`cursor/store.rs`, `cursor/ack_token.rs`, the provisional-row and fence logic in
`reattach/`, and much of `coverage.rs`'s receipt/replay handling exist to manage the
two-store problem the code chose.

The code's position is defensible only if consumers are expected not to have a
transactional store, or to want engine state physically separate. ratatoskr is an
enterprise client with a local database; it has one. **Recommendation: rewrite
toward the plan's first reading** - engine state rides the consumer's item
transaction, `CheckpointStore` shrinks to `load(account) -> blob` plus
`clear(account)`, and `ack` becomes "I committed delta N" with no durable work on
the engine side. This is the largest available simplification in the crate.

---

## 4. `CheckpointStore`: the consumer's burden

`cursor/store.rs` defines 14 trait methods (`claim_attachment`,
`apply_transition`, `invalidate_scope`, `read_change_lane`, `read_backfill_lane`,
`clear_account_checkpoints`, `get_change_cursor`, `get_backfill`, `put_ledger`,
`get_ledger`, `put_change_cursor`, `put_backfill`, `read_change_metadata`,
`retire_lane`, `get_scope_lineage`, `begin_scope_lineage`; two are "DO NOT
OVERRIDE" provided conveniences). An implementer must get right:

- attachment epochs, durable, strictly increasing, surviving `clear_account_*`,
  compared atomically with every write's effect;
- lane generations per `(account, scope, lane)` that can be cleared when the
  account reset counter advances, compared atomically, returning
  `Error::Superseded` on mismatch;
- retirement ops: per `(account, scope, lane)` high-water op, durable across
  clears, idempotent re-submission;
- backfill row selection via the mandated `backfill_checkpoint_is_later`, never by
  `items_done`, including "when updating an index";
- compaction via `backfill_checkpoint_compacts` inside `apply_transition`;
- row tags written in the same transaction as change rows;
- lineage begin: replace lineage, write ledger, delete every backfill row of the
  scope, optionally delete the change row, compare two generations, return new
  ones - atomically;
- historical calendar tag 3 vs 6 indexing compatibility;
- "a mutating invocation is terminal when it returns ... no work from that
  invocation, including internal retries, may take effect after the reply".

None of this is checked against a real backend in the repository. There is no
conformance test suite a consumer can run against their store (I looked for
something exported for that purpose and found only the in-memory impl and the
delegation macros). A consumer who gets one rule subtly wrong produces exactly the
silent-loss shapes the engine spent its complexity preventing.

Verdict: **worse than the plan, structurally.** If the engine-owned model is kept,
the minimum is an exported conformance suite (`bifrost_sync::store_conformance`)
that any `CheckpointStore` can be run through. Better is section 3's rewrite, which
deletes most of these obligations.

Smaller store findings:

- **P2: `SyncEngineBuilder::build` silently defaults to
  `InMemoryCheckpointStore`.** An enterprise consumer that forgets
  `.checkpoints(...)` gets a working engine that forgets every cursor, ledger and
  fence on restart, and re-syncs the whole account every launch with no warning.
  Make the store a required builder argument, or log loudly.
- P3: `get_backfill` doc says the engine calls it "infrequently (resume path,
  observability)", but attach and recovery go through `read_backfill_lane`, and
  `get_backfill` is a provided wrapper over it. The guidance about indexing is
  attached to the wrong method.
- P3: `delegate_store_generations!` / `delegate_store_bookkeeping!` are
  `#[macro_export]` macros whose existence is itself a signal: wrapping a store
  correctly is hard enough that the crate ships a macro so wrappers do not get the
  versioned reads wrong.

---

## 5. Plan tension owned: a cursor envelope from a newer engine version

### What the plans said

- `bifrost-sync.md`: `version > ENGINE_VERSION` -> "emit
  `RecoveryClass::SchemaIncompatible` from the **protocol crate** via the
  description path, surfaced as `Fatal::SchemaIncompatible`. The **consumer must
  clear** the cursor".
- `sync.md`: the engine builds an `AccountError` with
  `SyncStateErrorKind::SchemaIncompatible` / `StateCause::SchemaIncompatible`,
  no protocol, deriving `Engine(SchemaIncompatible)`; but "future engine version
  ... **if they came from the consumer's checkpoint store, keep them as local
  engine errors and return from `attach`**"; and "`SchemaIncompatible` handling
  clears cursor state and re-establishes. It must not be converted to terminal."
- `sync-engine.md`: `SchemaIncompatible` is for "cursor envelope_version **older**
  than the engine can migrate", "consumer can preserve inventory and only
  re-establish the cursor".

So: three different owners (protocol crate, engine, consumer), two different
outcomes (consumer clears; engine clears), and one plan that does not mention the
newer direction at all.

### What the code does

Classification is consistent: **newer and older outside the window are the same
thing**, `SchemaIncompatible`, in both the outer envelope
(`wire/cursor.rs::decode_envelope`, `env.version > ENGINE_VERSION`) and the
protocol payload (`CursorDecodeFault::FutureVersion` maps to
`StateCause::SchemaIncompatible` in `types/src/cursor.rs`). The doc on
`decode_envelope` argues it: both describe "a durable row this revision cannot
read", and that is the only classification the healing paths key on.

Construction is **not** in one place. There are three builders:

1. `bifrost_types::wire::cursor::decode_envelope` -> `DecodeError::SchemaIncompatible`
   -> `bifrost_sync::Error::SchemaIncompatible` (`error.rs`). A plain engine error,
   produced inside the **consumer's** store implementation, since the store is
   typed and the consumer decodes.
2. `engine_errors::cursor_decode_failure` -> `AccountError` with no protocol,
   `StateCause::SchemaIncompatible`, deriving `Engine(SchemaIncompatible)`; used by
   `classify_envelope(.., CursorOrigin::Stored, ..)` and by `run_establish` when
   the store answers `Error::SchemaIncompatible`.
3. Protocol crates via `CursorDecodeFault::builder(protocol, operation)` for an
   inner payload whose `PayloadVersion` is newer (or older - exact match only).

Healing goes **two different ways**:

- At attach (`attach.rs` preflight) the store error is handled **locally**:
  `unreadable = true`, then `writer.reset_account_for_schema_recovery()` inline,
  never through recovery dispatch. This matches `sync.md`'s "keep them local and
  return from attach", except it does not return - it heals.
- On a running account it goes through `RecoveryPlan::Engine(SchemaIncompatible)`
  -> `handle_schema_incompatible` (`recovery/schema.rs`): raise the account fence,
  delete every registered cursor, clear the account's rows with retry/backoff,
  re-establish; on exhaustion pause with `RetryBudgetExhausted` and park the reset.

`classify_envelope` adds a provenance split the plans did not have and that is a
genuine improvement: a **fresh** cursor from a protocol with a bad outer version is
an implementation contract failure (terminal `Internal`), not a migration, so a
buggy provider cannot trigger account wipes.

### Is it fine?

Partly. The classification is consistent and well argued. Three things are not:

**(a) P2: Downgrade wipes everything, and the code says so.** `attach.rs`:
"Corruption and downgrade take the same path, conservatively: those signals cannot
be told apart from an encoding change." But they *can* be told apart: the version
field is right there and `CursorDecodeFault::FutureVersion` already distinguishes
it. An enterprise user whose IT rolls back a client version (this happens) loses
every cursor and backfill marker for every account, and pays the full cold start;
when IT rolls forward again, rows written by the older engine are older than the
current version, and since `MIN_MIGRATABLE == ENGINE_VERSION` they are wiped
again. Two full re-syncs of a 150-300 GB account for a rollback-and-restore. The
plan's "consumer must clear the cursor" for the newer direction was the better
call: a newer row should refuse to attach with a distinct, typed error
(`Error::WrittenByNewerEngine { found, supported }`) so the application can tell
the user "update the app" instead of silently destroying state a newer binary
could still use. Older-than-window should keep auto-healing.

**(b) P2: the ledger envelope has no healing path at all, in either direction.**
`restore_proof_order` (`engine/writer/mod.rs`) calls `store.get_ledger` and
propagates the error with `?`; `attach` propagates that. A consumer store that
decodes a ledger newer than `LEDGER_ENVELOPE_VERSION` (or below
`MIN_MIGRATABLE_LEDGER = 3`) returns `Error::SchemaIncompatible`, and the account
**fails to attach, every time, forever**. Nothing in the engine clears it, and
`clear_account_checkpoints` deliberately preserves the ledger (it takes "the
account's existing ledger with retired debt folded in"), so even the cursor
schema clear cannot reach it - and in a downgrade it would need to read the ledger
it cannot read. `ledger_envelope.rs` says a consumer's "healing path can key on"
the error, i.e. healing was pushed to the consumer without any engine API to do it.
Given the ledger bumps far more often than the cursor envelope (24 vs 1), this is
the version mismatch a user will actually hit on a downgrade.

**(c) P3: the "migration story" is nominal.** The plan's reason for the envelope
was "format changed, throw away the cursor means a 20-hour re-sync". The outer
envelope has a stamp-only migrate function, which is fine. But the layer that will
actually change - the protocol's `OpaqueChangeState` payload - uses
`OpaqueChangeState::open`, which refuses **any** version other than the exact
current one (`RetiredVersion` and `FutureVersion` both -> `SchemaIncompatible`),
and that classification triggers the **account-wide** clear. So any protocol crate
that bumps its payload version forces a full re-sync of every scope of every
account of that protocol, not even just the affected scope. The plan's concern is
unanswered at the layer where it matters. Fix: give `open` a migration hook per
protocol (`fn migrate(version, bytes) -> Option<bytes>`) and make an unmigratable
payload a per-scope `RestartScope`, not an account-wide schema reset - the
account-wide argument (ids minted under a disowned encoding) is about the outer
id encoding, not about one protocol's cursor bytes.

### Who builds it, settled?

Settled once for classification, not for construction or dispatch. I would put
the decision in one place: the decoder returns a typed
`DecodeFault { Older, Newer, Malformed }`; the engine (not the protocol, not the
consumer) maps `Older` to the account clear, `Newer` to a typed attach refusal,
`Malformed` to the clear with a different warning. Protocol payload faults map to
per-scope restart.

---

## 6. Other plan tensions as they appear from my scope

Not owned, reported because the answers are visible here:

- **Does bifrost-sync depend on bifrost-net?** Yes, a normal dependency.
  `bifrost-sync.md` said explicitly not ("The engine never opens a socket").
  The reason is bandwidth: `SyncEngineBuilder::with_bandwidth_meter`,
  `with_bandwidth_registry`, per-account `BandwidthBudget` applied by the control
  applier and held through attach cleanup. That is a legitimate need (the plan's
  own `Control::bandwidth_cap`/`bandwidth_observed`), but it could have been met by
  a trait in `bifrost-types` that net implements. As is, the engine cannot be
  tested or compiled without the transport crate, which is the exact
  "dependency-direction inversion" the plan said made the engine clean. Also note
  `SyncEngine::with_bandwidth_registry` exists **twice** - on the builder and on
  `SyncEngine` itself (consuming `self`) - a redundant second door.
- **Where `Priority`, `Control`, `AccountId` live.** `Priority` and `AccountId`
  are in `bifrost_types` (imported in `engine/mod.rs`); `SyncControl` is in
  `bifrost_sync::control`. Consistent with the account-trait plan, not with
  `bifrost-sync.md`'s "re-exported `Control`, `Priority`" from the engine.
- **Semaphore vs token bucket.** `scheduler::BudgetGate` / `ConcurrencyBudget`
  are built in the builder (semaphore-shaped, as planned). Out of scope beyond that.

---

## 7. Bugs, suspected bugs, smells

### 7.1 P1 (suspected, needs a test): live changes lost on lag can become permanently lost

`ChangesReceiver::on_lag` calls `SyncControl::abandon_pending_checkpoints`, which
calls `PendingCoverage::abandon_checkpoints`. That carries coverage **debt**
forward and records backfill page loss against the walk watermark (so a backfill
completion marker is refused - good). For the **live change lane** nothing similar
happens:

- the cursor registry was already advanced in memory when the lost batch was
  published (`publish_if_drive_generation*` installs the cursor under the write
  lock as the batch is sent);
- the next live batch on that scope is drawn from the advanced cursor;
- `walk_whole` in `engine/writer/acknowledge.rs` returns `true` for any
  non-backfill checkpoint, and `completion_refusal` applies only to backfill
  markers, so an ack of the **next** live batch persists a change cursor beyond
  the lost batch's changes;
- the changes stream only reports what happens next.

The consumer is told "re-read from the last durable checkpoint", but there is no
engine door to rewind a live scope to its durable position short of detach and
attach, and an ack the consumer sends for a later batch before acting on the
warning makes the loss durable. That is the silent-loss shape the rest of the crate
is built to prevent. I did not find a rewind or a live-lane fence in `control.rs`,
`coverage.rs` or the writer, but I did not read every path; verify with a test that
lags the ring, acks the following live batch, and detaches/attaches.

The fix that fits the structure: on lag, fence each live scope with a pending
publication (refuse later live acks for that scope, like the backfill watermark)
and roll the registry cursor back to the lane's durable position so the next drive
re-reads. The fix that fits section 8: replace broadcast with a bounded
single-consumer channel so live changes cannot be overwritten at all.

### 7.2 P2: ledger schema mismatch wedges attach permanently

Section 5(b).

### 7.3 P2: downgrade destroys state that could be preserved

Section 5(a).

### 7.4 P2: silent in-memory default store

Section 4.

### 7.5 P3: dead public config

`BackfillConfig::clock_skew_warn` is documented as read by nothing. The plan's
clock-skew handling was lost; the knob remains as a promise nobody keeps. Either
implement skew measurement or remove the field (removing it removes no capability,
since it does nothing).

### 7.6 P3: unsettled multi-acknowledger contract

Section 2. Decide: one acknowledger per account (then `account_changes_stream`
should refuse a second numbered subscription while one is live) or several (then
`types.rs` is wrong and the ack/coverage paths need to say which receiver's ack
counts).

### 7.7 P3: registry internals published

`CursorRegistry` is `pub` with `claim_drive`, `publish_if_generation`,
`publish_if_drive_generation`, `park_scope_for_drive`, `scope_cancel`,
`with_drive`, `replace_topology_preserving_cursors`, and the generation types
(`DriveGeneration::new` exists "so a consumer outside the crate" can build one).
None of these can be used correctly from outside: they are fences against the
engine's own tasks. Their own docs warn callers off. Breaking API is ruled fine
pre-1.0; these should be `pub(crate)`. This is narrowing an engine-internal item's
visibility, which `AGENTS.md` lists as fine without a ruling.

### 7.8 P3: attach.rs deferred inventory worker

`run_deferred_inventory_establishment` is a ~360-line loop with a queue of
4-tuples `(inventory, until, parked_generation, provenance)`, five `continue
'queue` re-queue sites each restating the tuple, three fence/epoch rechecks, and a
comment explaining that a missing shutdown arm is relied on by teardown tests
("arming it means restaging them"). That last one is a test shaping production
behaviour: a wedged `discover_memberships` keeps the worker alive until detach's
abort, on purpose, because the tests stage stragglers that way. It should get the
shutdown arm and the tests should stage stragglers differently.

### 7.9 P3: comment drift in attach doc

`SyncEngine::attach` documents its flow "per `bifrost-sync.md` -> attach" as five
steps. The function does roughly fifteen, in a different order (fence claim and
ledger restore precede discovery; establishment precedes spawn). The doc cites a
plan file path that no longer exists under that name.

---

## 8. Built without a plan

| Thing | What it is for | Would an Outlook user / consumer notice its absence? |
|---|---|---|
| **Debt ledger** (`cursor/ledger.rs`, ~2,700 prod lines; `ledger_envelope.rs`, ~1,100) | Durable record of coverage obligations an inventory walk could not discharge (items it could not represent), with proof (Unresolved/Discharged) and policy (Automatic/OperatorBlocked/Waived) axes, lineage retry budgets, barrier incidents, compacted discharge audit with SHA-256 additive root, operator waive/block. | Partly. "Some items in this folder could not be synced; retry / ignore" is a real enterprise need - Outlook shows sync issues in a Sync Issues folder. The proof/policy split is good design. The audit root, the lineage budget table, the 24 durable versions, and the error vocabulary serialized into the durable format are machinery serving machinery. A user would notice nothing if the ledger stored a short reason code instead of a full `ErrorDigest`. |
| **Ack tokens with replayable receipts** (`ack_token.rs`, `coverage.rs` receipts) | Lets an ack arrive after a writer restart and still apply. | Only because of the two-store model (section 3). |
| **Attachment fences, lane generations, retirement ops, row tags, provisional rows** | Keep a consumer store from applying stale writes from a previous attachment or a superseded lane. | Only because of the two-store model. |
| **Scope lineage** (`cursor/lineage.rs`, `begin_scope_lineage`, `Change::MembershipGeneration`) | When a provider's identity generation changes (IMAP UIDVALIDITY-like), announce a retirement so the consumer sweeps rows of the old generation, and refuse acks from the old lineage. | Yes - a UIDVALIDITY reset that leaves duplicate or ghost messages is exactly what users notice. The plan handled it as `RestartScope` without telling the consumer to sweep, which was a gap. Better than the plan. |
| **`ChangeDelivery` numbered receivers + observer door** (`delivery/mod.rs`, ~1,500 lines) | Make "can any live receiver still ack this page" exact on a broadcast channel. | No. It exists because broadcast was kept. A single-consumer channel removes the question. The observer door is a nice touch but is a broadcast-tap that could be a separate unacked tap. |
| **Backfill bound** (`engine/backfill_bound.rs`, 1,144 lines) | Flow-control cold start so it cannot overrun the ring. | Yes, the behaviour (no lag-and-rewalk during cold start) is noticeable. The plan demanded "no layer accumulates unboundedly; consumer poll slows producer" - this is that, implemented on top of the wrong primitive. |
| **Reattach transaction** (`engine/reattach/`, ~3,600 lines) | Replace the account connection (credentials, capability change) with a staged topology cutover that can abort without destroying durable rows. | Yes for the behaviour ("a user who loses network expects a retry, not a re-auth"). The size is driven by provisional-row compensation, again the two-store model. |
| **Supervisor / parked repairs / deferred schema reset / purge-blocked scopes** (`engine/recovery/`, `engine/supervisor.rs`) | Serialize recovery; carry obligations across pauses; one folder whose purge the store refuses does not block the account. | The scope-local-failure handling is good and Outlook-shaped ("sync the mailbox with that one folder late"). |
| **Passthrough** (`engine/passthrough.rs`, 1,302 lines) | Read-only hydration/blob/PIM forwarders through the engine so they share admission and throttles. | Yes; the plan put `download_to` on the engine. Not audited in depth. |
| **Panic containment around provider `close`** (`within_caught`) | A provider panic during close must not strand the id. | Reasonable, cheap. |
| **Viewed scopes** (`set_viewed_scopes`) | UI tells the engine what the user is looking at, so those scopes poll first. | Yes. It is the plan's "most-active scope" idea, driven by the UI instead of an EWMA, which is better. |

---

## 9. Scale: where the growth went

Rough production line counts in scope (inline tests excluded where I could locate
the `mod tests` boundary):

- `cursor/coverage.rs` ~3,500, `cursor/ledger.rs` ~2,700,
  `cursor/ledger_envelope.rs` ~1,100, `cursor/store.rs` ~1,200,
  `cursor/ack_token.rs` ~700, rest of `cursor/` ~1,900.
  **About 11,000 lines of state bookkeeping** against the plan's envelope +
  registry + store shim (perhaps 800).
- `engine/writer/` ~6,600.
- `engine/reattach/` ~3,600.
- `engine/recovery/` + `supervisor.rs` ~3,500.
- `engine/attach.rs` + `establish.rs` + `backfill*.rs` ~4,500.
- `delivery/` ~1,500.

So the growth is overwhelmingly in **durable state consistency**: ack/receipt
replay, fences, generations, provisional rows, ledger evolution. Very little of it
is in things a user sees (multiplexing, push, backfill scheduling - those live in
the other auditors' scopes and are comparatively modest). The user-visible wins in
my scope - lineage sweeps, scope-local failure, schema clear that actually
re-walks, flow-controlled cold start - account for perhaps a quarter of the code.
The rest is the cost of the two-store model plus the broadcast primitive, each fix
paying for the previous fix.

The comment density is extraordinary: many functions have more comment than code,
and most comments are defect histories ("an earlier revision did X"). That is
honest and occasionally invaluable, but it is also the symptom: the design is
explained by the sequence of failures that shaped it rather than by a model a
reader can hold. When the only way to understand why a line exists is to read the
story of the bug it fixed, the model is too complicated.

---

## 10. What I think of the current code, independent of the plans

**Good:**

- The engineers (agents) clearly understood concurrency hazards: lock orders are
  stated, `Notify` permit semantics are handled correctly
  (`wait_for_real_subscriber` enables the future before checking), cancellation
  tokens are minted under the same lock as the state they guard, drive leases
  survive deletes for the right reason. Individual pieces are careful.
- Proof vs policy in the ledger is a genuinely good model.
- The exhaustive, append-only tag codec is the right way to write a durable format.
- The `Fresh` vs `Stored` cursor provenance split is a sharp idea that protects
  users from a buggy provider wiping their state.
- Scope-local failure handling at attach is exactly the enterprise-Outlook
  behaviour the yardstick asks for.

**Bad:**

- **No one can hold this in their head.** `CursorRegistry` alone tracks cursors,
  membership index, incarnations, per-scope delete generations, liveness tokens,
  park verdicts, model shapes, reach shapes, lifecycle epochs, a topology
  generation and drive leases; there are at least seven distinct "generation" or
  "epoch" or "fence" concepts across scope, lane, account, attachment, topology,
  walk and publication. Each is justified locally. Together they form a lattice of
  invalidation tokens where correctness depends on comparing the right pair at the
  right lock. I would not want to maintain it, and I would not trust a change to it
  that was not accompanied by a model checker.
- **The consumer contract is defined by doc comments.** Both the store contract and
  the ack contract (persist the token, replay it, poll every numbered receiver or
  drop it, use the observer for UI) are obligations a consumer will discover by
  failing.
- **Tests shape production** in at least one place (7.8), and internals stay `pub`
  because of a deletion rule meant for consumer capabilities (7.7).
- The durable ledger format is coupled to the evolving error taxonomy (24 versions).

**What I would do, with no resource constraints:**

1. Move engine durable state into the consumer's item transaction (section 3).
   Shrink `CheckpointStore` to load/clear. Delete ack receipts, attachment fences,
   lane generations, provisional rows, retirement ops. Keep the ledger semantics,
   serialized as part of the state blob.
2. Replace the broadcast with a bounded single-consumer stream that applies
   backpressure all the way to the producers, as `sync-engine.md` asked ("consumer
   poll on the outer Stream slows the batch producer ... no layer accumulates
   unboundedly"). Offer observers as an explicitly lossy tap. This deletes
   `ChangeDelivery` numbering, the lag path and suspected defect 7.1, and most of
   `backfill_bound.rs`.
3. Decouple the ledger's durable format from the error vocabulary: store a stable
   reason code plus a support-only text blob, not a reconstructed digest of the
   live taxonomy.
4. Split newer-version from older-version handling (section 5) and give protocol
   payloads a migration hook with per-scope fallback.
5. Make `CursorRegistry` and its generation types `pub(crate)`; consolidate the
   generation lattice into one per-scope `ScopeEpoch` that every invalidating event
   bumps, compared once at publication.
6. Require the checkpoint store in the builder; drop or implement `clock_skew_warn`;
   collapse the duplicate `with_bandwidth_registry`; replace the bifrost-net
   dependency with a bandwidth trait in bifrost-types.

On the plan vs the code overall: the plan underestimated the problem (it had no
answer for identity generations, partial enumerations, or a consumer dropping
mid-walk), and the code is right that those needed answers. But the plan's
*architecture* - consumer owns durability, engine is a stateless driver over typed
cursors, backpressure flows end to end - was sounder than the one the code arrived
at, and most of the code's size is the cost of having left it.

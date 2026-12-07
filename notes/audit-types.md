# Audit: bifrost-types (error model and Account trait) against the owner's plans

Scope: `crates/types` (error model, `Account` trait, the vocabulary around
them), plus how jmap, imap, smtp, google, graph, carddav, caldav and dav-core
map onto it. Plans read: `notes/original-error-model.md`,
`notes/original-error-model-convergence.md`,
`notes/original-error-model-roadmap.md`, `notes/original-account-trait.md`.
Not read: `reference/`, `docs/`, other notes, git history. Code comments were
read as claims and several were checked (results below).

Owned plan tension: where `Priority`, `Control` and `AccountId` live.

---

## 1. Summary verdict

The error model is the healthiest part of what the owner designed. Its core
spine survived intact and was in two places made *stronger* than the plan:
the kind is now derived from a typed `PrimaryCause` instead of being passed
alongside it, so the plan's `KindCauseMismatch` and `CursorInvalidWithoutScope`
build errors became unrepresentable rather than checked. Central derivation of
`RecoveryClass`, opaque `AccountError`, builder funnel, three-lane outcomes,
`AttemptCause`/`TransmissionState` as the single side-effect evidence carrier,
typed wire vocabularies, consent-tiered exports: all kept.

Around that spine the crate has grown roughly an order of magnitude. Three
growths matter structurally:

1. **`AccountError` became a saga ledger.** `PartialCommit` (steps,
   compensations, an `OperationPlan`, replay safety, target-local legs, ~970
   lines plus ~1,230 lines of tests) now rides inside the error. It answers a
   real problem the plan did not model (multi-leg writes that commit some legs
   before failing) but it makes the error type carry an execution history and
   a planner. That is the single biggest change of character.
2. **Throttle pacing moved into the error and the trait.** `Throttle`,
   `ThrottleBudget`, `ThrottleKey`, `HoldTarget`, `throttle_holds()`,
   `displaced_throttle`, `HINTLESS_HOLD_WAIT`, `Account::throttle_keys`, and a
   tokio clock dependency in the types crate. The plan had one
   `throttle_scope: Option<ThrottleScope>` hint. The new design is argued and
   in substance better (see 4.6), but its machinery lives in the wrong crate.
3. **`Account` is now a god trait.** The plan's trait had about 17 methods,
   all sync-shaped. The current trait has 108 `#[admission]`-tagged methods
   spanning mail sync, push sessions, mutations, compose/send/schedule,
   search, containers, settings, filters, contacts, directory/GAL, calendar,
   cloud attachments, reactions and throttle declaration. The PIM growth came
   from plans outside my brief (comments cite `S1-W1`..`S4-W1`), so I do not
   call it unplanned, but its *shape* (one trait for everything, with CalDAV
   and CardDAV implementing dozens of mail stubs) is not what the
   account-trait plan's "single-account, sync contract" framing implies.

Owned tension, short answer: `AccountId` and `Priority` live in
`bifrost-types`; `Control`, `AccountControl` and `PauseReason` moved to
`bifrost-sync`. The placement is right. But **`Priority` is dead on arrival
below the engine**: `Account::set_priority` is plumbed through every provider
into `AccountNet::set_priority`, stored in a mutex, and read by nothing except
tests. Details in section 5.

---

## 2. Kept, changed, or lost: load-bearing decisions

Legend: KEPT, CHANGED-BETTER, CHANGED-NEUTRAL, CHANGED-WORSE, LOST.

### 2.1 Error model core

| Plan decision | Code | Verdict |
|---|---|---|
| `AccountError` opaque, all fields private | Private `Arc<AccountErrorInner>`; accessor-only | KEPT |
| Builder is the only construction path | `AccountErrorBuilder::try_build` plus a few `pub` convenience constructors (`unsupported`, `account_closed`, `invalid_page_cursor`) that themselves go through the builder | KEPT |
| `build()` renamed `try_build()` returning `AccountErrorBuildError` (phase-5 amendment) | Done; error enum has grown to 13 variants, mostly partial-commit validation | KEPT, grown |
| `AccountErrorBuilder::new(kind, primary_cause)` + `KindCauseMismatch` check | `new(PrimaryCause)`; `PrimaryCause::kind()` is "the sole projection from a primary failure to its public taxonomy". Mismatch is unrepresentable | CHANGED-BETTER |
| `CursorInvalid` without scope: plan first said fall back to `RestartAccount`, amendment said build error | `StateCause::CursorInvalid { scope }` carries the scope in the type, so neither fallback nor error is needed | CHANGED-BETTER |
| `RecoveryClass` derived centrally, only producer | `recovery::derive` / `recovery::suggest` are `pub(crate)`; providers cannot pass a recovery | KEPT |
| Four mutually exclusive helpers | `is_retryable`, `requires_reconciliation`, `requires_engine_action`, `is_terminal` all present and exhaustive | KEPT |
| Terminal decomposition (`AuthLost`..`UnknownPermanent`) | All present, plus `Cancelled`, `ProxyCredentialsRejected`, `InternalFailure` | KEPT, extended |
| `Retry` carries only safe dispositions; `Reconcile` is separate | Kept. `ReconcileAdvice` grew `retry_hint` and `throttle_scope`; `ReconcileReason` grew `PartialCommit`, `ThrottledMidFlight`, `InternalFailureAfterSend`; `ReconcileAction` grew `ObserveOnly` | KEPT, extended |
| `RetryAdvice { not_before, min_delay }` -> `retry_hint: Option<RetryHint>` (amendment) | `RetryHint::{After, At, Until}`; `Until` is a tokio monotonic instant | KEPT, extended (see 6.4) |
| `EngineDirective::CapabilityChanged` removed, capability shift -> `RestartAccount` | Done exactly; `StateCause::CapabilityChanged { delta: Option<_> }` forensic only | KEPT |
| `EngineDirective::OperatorOverrideRequired { reason: String }` | `reason: OperatorOverrideReason` enum with typed budget-exhaustion variants and an `Other { detail: DiagnosticText }` | CHANGED-BETTER |
| `EngineDirective` set | Added `DisableScope(CursorScope)` for per-folder revocation | CHANGED-BETTER (argued against the enterprise yardstick) |
| `RemediationAction` engine variants removed (amendment) | Done; added `CheckProxySettings`, `ReportBug` | KEPT |
| `Fatal(AccountError)` private, `TryFrom` only | Exactly as amended; used once in sync (`RecoveryPlan::Terminal(Fatal)`) | KEPT |
| `ServerCause::Error { status: Option<u16> }`, no sentinels | Kept; builder seeds `diagnostics.status` from it | KEPT |
| `into_builder()` for decoration, not reclassification | Kept and tightened: appended causes are excluded from classification via `classification_cause_count`, so decoration can never change recovery. Except: see 9.2 (`scope()` can still retarget a directive) | CHANGED-BETTER, one hole |
| `idempotency_override` reserved for exceptions | Kept, now monotone (`false` wins) | CHANGED-BETTER |
| `TransmissionState` only on `AttemptCause` | Kept; `AttemptCause` grew `answer: AnswerEvidence` (`UnreadableSuccess`) | KEPT, extended |
| `Transport + Acknowledged` rejected at build | `AccountErrorBuildError::TransportAcknowledged`; derive degrades to `InFlight` defensively | KEPT |
| `CauseChain` non-empty, outermost/root/iter | Kept | KEPT |
| `StdError::source()` returns outermost `Cause` | Returns `original_error` when one exists (after `revoke_foreign_scope`), else outermost cause | CHANGED-NEUTRAL |
| `DiagnosticInfo` is NOT part of the consumer surface; filtered accessors are the only diagnostic doors | `pub fn diagnostics(&self) -> &DiagnosticInfo` is public ("apply the caller's consent policy") and sync persists it whole, support-only text included, in the ledger digest | LOST (see 4.3) |
| `TelemetryView` structured only | Kept | KEPT |
| Three serializable support tiers | Kept; consented/internal tiers now include partial-commit exports | KEPT |
| `message_key` stable, append-only, dotted | Kept; `unsupported` became `unsupported.operation`, new keys added | KEPT (one rename, pre-1.0) |
| `WireCause` is diagnostic-only; consumer branching on it is a library bug | Code comment on `wire_vocabulary!` now says the enums are "the typed vocabulary consumers branch on". In practice sync does not branch on wire causes | DRIFTED in stated intent, KEPT in behaviour |
| Known provider codes typed, no `Unknown { code }` string matching | Kept and mechanised (`wire_vocabulary!` generates enum, `code()`, `from_code()`, `KNOWN`). Graph `Unknown` only routes to status classification | CHANGED-BETTER |
| `Protocol(Unknown)` -> `UnknownPermanent` unconditionally | Kept | KEPT |
| `PartialResponse` non-idem -> `Reconcile [CheckTarget, DedupeByClientId]` | Now `DedupeByClientId` only when `reconcile_dedupes_by_client_id()` says the op can create a duplicate | CHANGED-BETTER |
| Server 5xx -> retry/reconcile by tx state | Kept for HTTP; SMTP/LMTP 5xx carved out to `ProviderRefused` by checking `protocol` inside the central table | CHANGED-WORSE in placement (see 4.5) |
| `AccountOperation` fine-grained, `is_idempotent()` does not hedge | Grew from ~45 to 82 variants. `BulkDestroy`, `DraftDiscard`, `Expunge`, `ContainerRename`, `FilterUpdate`, `EventRsvp`, `PushSubscribe` reclassified non-idempotent, each with a written reason | CHANGED-BETTER in substance, but see 9.1 (non-exhaustive default) |
| `ErrorScope` has no `Option<String>` ids | Kept, and ids are now typed newtypes (`MailboxId`, `ObjectId`, `PrincipalId`...). Grew `Owner`, `Namespace`, `Submission`, `CloudFile`, `UploadSession`, `Filter`, `DirectoryGateway`, `Recipient`, `Event` | KEPT, extended |
| `Provider` / `Protocol` top-level | Kept; `Provider` gained `Google` vs `Gmail` split; `Protocol` gained `Ews`, `ManageSieve`, `Lmtp`, three Google APIs, `Unknown` | KEPT |
| Each protocol crate has one `pub(crate) fn into_account_error` | Each has a central mapper, but construction is spread over dozens of named factory functions (jmap `sync/error.rs` alone has ~70) and several files per crate (graph: 6) | CHANGED-NEUTRAL |
| `bifrost-net` context-aware conversion | `NetErrorContext` + `into_account_error_with_throttle_scope` | KEPT |

### 2.2 Batch / streaming outcomes

| Plan decision | Code | Verdict |
|---|---|---|
| Three lanes, closed `BatchItemOutcome` and `ItemOutcome` | Kept | KEPT |
| `BatchOutcome` immutable, built by `BatchOutcomeBuilder::finalize(expected)` | Kept; `finalize` treats `expected` as a multiset (an id submitted twice needs two outcomes) | CHANGED-BETTER |
| `BatchItemId` is the required, caller-correlated key | `BatchOutcome<T, K = BatchItemId>` and `ItemOutcome<T, K = ObjectId>` are generic over the key; `SubmissionIndex` and `ObjectId` are used as keys | CHANGED-NEUTRAL (the plan's "caller must supply an id" survives only for SMTP `BatchItem` inputs) |
| `iter()` yields **submission order** | `iter()` yields builder push order; docs say "the iterator position carries no submission meaning" | LOST. The plan's "recipients in the order I typed them" guarantee is gone; correlation by key still works |
| Multi-target Account methods return `Result<BatchOutcome<T>, AccountError>` | `message_reactions` and `push_subscribe` (via `PushSubscription`) do. `send_message` returns `SendReceipt` with `recipients_not_accepted: Vec<RecipientNotAccepted>` instead of a recipient `BatchOutcome` | CHANGED-NEUTRAL (argued, see 3) |
| "Unknown transmission state is treated as transmitted": return `Ok` with uncertain items | `SendReceipt` doc: "unknown submission acceptance returns `Err`" | CHANGED, argued against the plan (see 3) |
| `MutationSuccess::{Applied, Skipped}` | Plus `Moved { replacement }` and `Downgraded { actual: MutationEffect }` | CHANGED-BETTER (the Gmail TRASH-for-delete case is a real wrong answer otherwise) |
| NotFound absorption per operation | `AccountOperation::skips_absent_target()` table plus `AbsenceEvidence::{Unqualified, Ambiguous, Local}` and `permits_absence_inference()` | CHANGED-BETTER: absence is now evidence-qualified, not blindly absorbed |

### 2.3 Warnings

| Plan decision | Code | Verdict |
|---|---|---|
| Warning uses `DiagnosticText` everywhere | Kept | KEPT |
| Warnings are outside the error model: no `AccountError`, no `RecoveryClass` | `Warning.error: Option<AccountError>`, plus `scope` and `strategy_downgrade` fields | CHANGED (argued: "advisory evidence, never an instruction to retry") |
| `WarningKind::Other` carries no payload | `WarningKind::UidCountMismatch { expected, actual }` and `Engine(EngineNotice)` carry payloads; `StrategyDowngraded` is a bare variant whose payload lives in a separate optional field | CHANGED-WORSE in shape (see 9.6) |

### 2.4 Account trait

| Plan decision | Code | Verdict |
|---|---|---|
| Dyn-safe by construction, erased `AccountStream`/`AccountFuture`, `close(&self)` | Kept; compile-time `_dyn_safe` check | KEPT |
| `CursorScope` vs `MembershipScope` split | Kept. `MembershipScope` gained `Owner(PrincipalId)`, documented as "never a container" | KEPT, one smell (9.7) |
| `ChangeCursor { scope, server_state, advanced_through, envelope_version }`, `OpaqueChangeState { protocol, envelope_version, bytes }` | Kept, with typed `PayloadVersion` / `TraitEnvelopeVersion` newtypes and `OpaqueChangeState::open` | CHANGED-BETTER |
| `establish_initial_cursor` -> `Ready` / `EstablishViaInventory` | Kept | KEPT |
| `discover_cursor_scopes` / `discover_memberships` return `SyncEvent<Batch<_>>` | Now `SyncEvent<CursorScope>` (Batch is inside `SyncEvent::Batch`) | KEPT |
| `inventory_stream` returns `SyncEvent<Batch<InventoryEntry>>` | Dedicated `InventoryEvent` with `InventoryCompletion` and a coverage ledger | CHANGED (new subsystem, see 6) |
| `get_stream(ids, projection)` | Now `ItemOutcome<HydratedObject>` per amendment | KEPT |
| `push_subscribe` / `push_unsubscribe` / `push_stream() -> WatchEvent` | `push_subscribe` returns per-scope `PushSubscription`; `push_stream(lane, stop, gate) -> PushSessionEvent` with a 13-clause session contract (S1..S13); `push_lanes`, `push_withdraw_scope`, `push_restore_scope` added | CHANGED, large (see 6) |
| `bulk_set_flags(targets, flags, op, key: IdempotencyKey)` | `bulk_set_flags(targets, op: FlagOp)`; `IdempotencyKey`/`RunId` live in sync as engine bookkeeping | CHANGED-BETTER: the plan itself said the key never reaches the wire, so it never belonged in the provider contract |
| `close` is local teardown only | Kept, and enforced generically by `ClosingAccount` (macro-generated admission gate) | CHANGED-BETTER |
| `AccountFactory::open() -> Arc<dyn Account>` | `open(account_id) -> OpenedAccount { account, skipped_scopes }`, plus `forget_account` | CHANGED-BETTER (degraded shared mailbox does not block primary) |
| Capability change is a recovery event, no live channel | Kept on the trait. Sync additionally emits `AccountControl::CapabilitiesChanged(CapabilityDelta)` to the consumer after a replacement open | KEPT |
| `MutationReplaySafety::ReplayToken` reserved | Present in capabilities | KEPT |
| `Fingerprint` / `ServerVersion` | Kept; `ETag` and `StateAt` are now typed, protocol-bound versions | CHANGED-BETTER |
| "Account is single-account by contract" | One `Account` now composes IMAP + SMTP + ManageSieve + CalDAV + CardDAV legs (`account_compose.rs`), and owns foreign/shared principals (`Owner`, `PrincipalId`, `revoke_foreign_scope`) | CHANGED (product-driven; see 7) |

---

## 3. Argued or drifted

**Argued (a reason that answers the plan's own concern):**

- Kind-from-cause (`PrimaryCause::kind`). The plan's concern was drift between
  kind and cause; the change removes the possibility instead of checking it.
- `CursorInvalid { scope }` in the cause. Same reasoning, stated at the site.
- `is_idempotent` reclassifications. Each one is defended in the comment in
  terms of the plan's own concern ("misclassifying a non-idempotent op as
  idempotent can cause recovery to choose Retry::SameRequest where the correct
  action is Reconcile"). The IMAP `RENAME old new` argument for
  `ContainerRename` is particularly good.
- `reconcile_dedupes_by_client_id`. Answers the plan's `PartialResponse` row
  by removing dedupe advice nobody can act on.
- `ThrottleScope` losing `Tenant` and `Provider`. The doc comment gives the
  reason (Graph meters per app per mailbox, so a tenant hold paused mailboxes
  it never throttled) and replaces cross-account pacing with declared
  `ThrottleBudget`s. That answers the plan's concern ("pause at the right
  granularity") with better data.
- SMTP 5xx -> `ProviderRefused`. RFC 5321 5yz is permanent; the comment cites
  the defect it fixed (a 554 at DATA told the consumer to resend). The
  *outcome* is argued; the *placement* is not (see 4.5).
- `SendReceipt` returning `Err` for unknown acceptance. Argued in UX terms
  (a receipt signals success). It contradicts boundary invariant 3 of the
  convergence plan. My view: for a single-target send the plan's invariant
  does not apply cleanly, and the `Err` carries `Reconcile` advice anyway, so
  nothing is lost. Acceptable.
- `MutationSuccess::Downgraded`. Argued with the Gmail `batchDelete` 403 ->
  TRASH case that re-destroyed mail forever.
- Moving `IdempotencyKey` out of the trait. Never argued explicitly in code I
  read, but the plan's own text ("engine bookkeeping only... do not emit on
  the wire") is the argument.

**Drifted (accreted without weighing against the plan):**

- Public `AccountError::diagnostics()` and whole-`DiagnosticInfo`
  persistence. The plan made this the explicit non-goal ("DiagnosticInfo is
  not part of the consumer surface; the visibility tag is not the consumer's
  enforcement point"). The code comment ("apply the caller's consent policy")
  reverses that rule in one line and nobody reconciled it with the tiered
  exports.
- `BatchOutcome::iter()` ordering. The plan pinned submission order; the code
  quietly redefined it as push order with a doc line, no reason given.
- `Warning` carrying `AccountError`. Argued locally, never reconciled with the
  plan's "Warnings do not flow through AccountError" rule. The practical
  hazard (a consumer reading `warning.error.recovery()` and retrying a
  successful parent) is exactly what the plan wanted to prevent; it is now
  prevented only by a doc comment.
- `WireCause` stated as consumer-branchable vocabulary. Comment drift only, but
  it inverts the plan's position and invites the dependency the plan called
  "on borrowed time".
- The PartialCommit planner, the throttle hold machinery, the push session
  contract, coverage/repair ledgers: each was argued fix-by-fix in the code
  comments, but there is no point visible in the code where anyone asked
  whether the error type, or the types crate, should be where these live.

---

## 4. Is the drift fine? Departure-by-departure judgement

### 4.1 Kind derived from `PrimaryCause` - better

The plan's builder took both `kind` and `primary_cause` and then validated
they agreed. That is two sources of truth with a runtime check. The code made
the cause the source and the kind a projection. The plan was wrong to keep both
inputs; the code is right. Same for scope-in-cause. This is the best single
change in the crate.

### 4.2 `into_builder` classification freezing - better

The plan's `into_builder` recomputed derived fields from the whole chain,
meaning a decorating `push_cause(Attempt(InFlight))` could flip `Retry` to
`Reconcile` (or worse, the reverse). Freezing a classification prefix is the
correct reading of the plan's "decoration, not reclassification" intent. One
hole: `scope()` (section 9.2).

### 4.3 Public `diagnostics()` and persisted support-only text - worse

The plan's consent tiering is the one privacy guarantee in the error model. It
is now advisory. `bifrost-sync`'s `ErrorDigest` (all-`pub` fields) clones the
whole `DiagnosticInfo`, and `bifrost_types::wire::ledger::encode_diagnostics`
writes "full historical diagnostics, including support-only text" into the
consumer's durable store. An enterprise deployment that ships a support bundle
from the ledger, or syncs the store, leaks text the producer tagged support-only
(server prose, possibly addresses). The fix is cheap: persist and expose a
`support_consented()`-shaped snapshot, keep `DiagnosticInfo` crate-private, and
make the digest export go through the same tier functions.

### 4.4 `iter()` push order - mildly worse

Keyed correlation is enough for correctness, so this is not a defect. But the
plan's reason (UI renders recipients in typed order without a second index) was
a real consumer convenience, and the builder already records `order`; making
producers push in submission order, or sorting by a supplied index at
`finalize`, would restore it at no cost.

### 4.5 SMTP 5xx carve-out inside `derive` - right answer, wrong place

The central table now branches on `Protocol`. That makes recovery depend on a
field the plan treated as telemetry, and makes correctness depend on every
SMTP/LMTP producer remembering to stamp `.protocol(..)`. A forgotten stamp
silently turns a permanent refusal back into a resend of a whole message body.
The SMTP boundary already distinguishes 550/552/553/554/555 by hand; it should
emit a primary cause whose kind is already permanent (a
`ServerCause::Refused { status }`, or `Request(PreconditionFailed)`), and the
central table should stay protocol-blind. Rewrite toward the plan's layering.

### 4.6 Throttle redesign - better in substance, wrong in placement

The plan's `ThrottleScope { Request, Mailbox, Account, Tenant, Provider }` was
too coarse and too guessy; the code's "providers declare the budgets their work
consumes, errors stamp the budgets they hit, the engine holds by key" is a
better model and the Graph-per-mailbox argument is convincing. But:

- `throttle_holds()` (a ~60-line policy function deciding which hold target
  applies, with a hard-coded 1 s fallback) is engine policy living on the error
  type.
- `RetryHint::Until(tokio::time::Instant)` makes `bifrost-types` depend on
  tokio and makes a supposedly serializable advice value process-local. It is
  correctly documented, but it means `RetryAdvice` cannot be persisted or
  compared across processes, and every consumer of the types crate drags in
  tokio's clock.
- `ThrottleKey` (which contains `AccountId`) is an engine bucket key; only
  `Account::throttle_keys` forces it into types.

Recommendation: keep `ThrottleBudget` and the stamped `Throttle` evidence in
types; move `HoldTarget`, `throttle_holds`, `HINTLESS_HOLD_WAIT` and the
`ThrottleKey` lifting into sync; replace `RetryHint::Until` with a
received-at wall/monotonic pair resolved in the engine, or accept tokio
explicitly and say so in `lib.rs`, whose "zero workspace-internal
dependencies" claim is already untrue (it depends on `bifrost-types-macros`).

### 4.7 `PartialCommit` inside `AccountError` - defensible problem, heavy answer

The plan's model assumed an `Account` call is one wire write, so
`(kind, operation, transmission_state)` is enough to decide retry vs
reconcile. That was wrong for compound provider operations (Graph send =
create draft + send; IMAP move fallback = COPY + STORE + EXPUNGE; JMAP
submission + implicit `Email/set`). The code is right that a single leaf
classification can lie about replay safety once an earlier leg committed. The
plan's `Reconcile(PartialCompletionSignal)` was too thin.

But the answer (a typed step ledger, compensations, application evidence, an
`OperationPlan` with prerequisites and planned directives, target-local legs,
seven validation build errors, `leg_recovery` separate from projected
`recovery`) is large, and it all lives inside the error. Consequences:

- Every `AccountError` now has two recoveries (`recovery()` and
  `leg_recovery()`), and readers have to know which to ask.
- `throttle_observations()` walks into partial-commit steps to collect sibling
  holds, so throttle pacing depends on the ledger too.
- The `severity()` ordering exists to fold legs.

Would an enterprise Outlook user notice its absence? Yes, in a narrow but
painful way: without it, "send failed" after Graph already created the draft
leads to duplicate drafts or duplicate sends on retry. So the capability
should stay. I would restructure it: a write's result type should carry the
ledger (`Result<T, WriteFailure>` where `WriteFailure { error: AccountError,
committed: PartialCommit }`), leaving `AccountError` as the leaf
classification the plan designed. That is a big but mechanical change and it
would cut the error type's conceptual load roughly in half.

### 4.8 `AccountOperation` growth and parallel tables - fine in substance, fragile in form

82 variants with four hand-maintained per-variant tables
(`is_idempotent`, `skips_absent_target`, `reconcile_dedupes_by_client_id`,
`ledger_tag`) plus `#[admission(..)]` attributes on the trait. Three of the
tables are exhaustive matches; `is_idempotent` is not (section 9.1). A single
declarative table (macro like `wire_vocabulary!`, or a `const fn` returning a
`OperationTraits` struct from one exhaustive match) would make each new
operation answer every question once.

### 4.9 The `Account` surface as a whole

The sync-contract half of the trait is recognisably the owner's design, with
improvements (per-scope push results, factory `OpenedAccount`, closing gate,
cursor identity generations). The rest is a product API bolted onto the same
trait. One trait for everything costs:

- CalDAV and CardDAV implement every mail method as `Unsupported`; IMAP's
  `StubAccount` and the sync tests' mocks implement ~100 methods.
- Capability gating is split between `pim_methods` flags and default bodies
  that return `Unsupported`; some doors are flag-gated, some deliberately not
  (`cancel_scheduled_send`, `scheduled_sends_list`, `bulk_move_from`), and the
  rule is stated per method in prose.
- Each method carries a contract paragraph; several (`push_subscribe`,
  `push_stream`, `repair_inventory`, `changes_stream`) are long enough that the
  trait file is the real spec.

I would split the trait into a sync core (`Account`: discovery, cursors,
inventory, changes, hydration, blobs, bulk mutations, push, close) and
capability-specific facets (`MailCompose`, `MailContainers`, `Contacts`,
`Calendars`, `Directory`, `Filters`, `Settings`) exposed as
`fn contacts(&self) -> Option<&dyn Contacts>`. Unsupported becomes `None`,
which is checkable once, instead of a runtime error per call; CalDAV stops
pretending to be a mail account; composition becomes "IMAP returns the
CalDAV leg as its `calendars()` facet" rather than routing tables. This is the
rewrite I would argue for hardest. It does not remove any capability.

---

## 5. Owned tension: where `Priority`, `Control` and `AccountId` live

The plans disagree. The account-trait plan lists `Control` and `Priority` as
defined in `sync-engine.md`; the error-model plan's Phase 1 inventory puts the
`Control` trait in `bifrost-types/src/events.rs`; the phase-5 amendments put
`AccountControl`/`PauseReason` in the "shared surface" phase and `ThrottleKey`
(with `AccountId`) in `bifrost-types::error`.

Where the code went, settled once and consistently:

- **`AccountId`**: `bifrost-types::ids`. Needed by `AccountFactory::open`,
  `Account::throttle_keys`, and `ThrottleKey`. Correct.
- **`Priority`**: `bifrost-types::events`. Needed because `Account::set_priority`
  is a trait method and `bifrost-net` (which depends only on types, not sync)
  stores it. Placement is correct given that method exists.
- **`Control`, `AccountControl`, `PauseReason`**: `bifrost-sync::consumer`.
  Correct: they are the engine's consumer handle and engine-produced signals;
  no provider touches them. The plan's Phase 1 note putting `Control` in types
  was wrong.

The problem is not placement, it is that **`Priority` does nothing below the
engine**:

- `bifrost-sync::control` calls `account.set_priority(..)`.
- Every HTTP provider (jmap, google, graph, caldav, carddav via dav-core)
  forwards to `AccountNet::set_priority`, which writes a `Mutex<Priority>`.
- Nothing in `bifrost-net` reads `AccountNet::priority()`: not `rate.rs`,
  `concurrency.rs`, `budget.rs`, `exchange.rs` or `retry.rs`. The only callers
  are the caldav/carddav unit tests that assert the setter stored the value.
- IMAP stores it in an `AtomicU8` that is never loaded (the comment explains
  IMAP deliberately does not schedule on it, then forwards to composed DAV
  legs, which also ignore it).
- Defaults disagree: sync starts at `Normal`, `AccountNet` at `Foreground`.
- The `Priority` doc comment claims "`#[repr(u8)]` so the discriminant is
  stable for `AtomicU8` storage in hot per-request paths (see bifrost-net's
  AccountNet)". AccountNet uses a `Mutex`, and no hot path reads it. False.

So the plan tension "how priority reaches the net rate governor" resolves as:
it reaches net's storage and stops. The engine's own four-lane scheduler does
use `Priority`, so foreground-vs-bulk ordering exists at the engine level, but
a consumer driving an account directly, or two accounts contending for one
provider budget, gets no prioritisation. Two honest options, owner's call:
wire it (net admission orders waiters by priority within the account and the
shared budget), or remove `set_priority` from the provider contract and keep
`Priority` engine-internal. Leaving it as a no-op that every provider must
implement is the worst of both.

Related dead/reserved surface in this area: `PauseReason::TenantThrottle` is
documented "reserved... the engine never emits this reason".

### Other tensions as they touch types (not owned, briefly)

- **Newer-engine cursor envelope**: classified in types, once.
  `OpaqueChangeState::open` returns `CursorDecodeFault::FutureVersion`, and
  `CursorDecodeFault::builder` maps it (and `RetiredVersion`,
  `ProtocolMismatch`, `Malformed`, `IdentityMismatch`) to
  `StateCause::SchemaIncompatible`; `ScopeMismatch` to `CursorInvalid`. The
  plan's `SchemaIncompatible` meant "older than the engine can migrate"; the
  code also uses it for "newer" (an app downgrade). That loses nothing but
  bandwidth and is consistent. Providers call the shared builder; good.
- **Tenant-wide throttle scope**: gone from types entirely; replaced by
  provider-declared `ThrottleBudget`s. Drives engine behaviour, not
  observability only.

---

## 6. Built without a plan (in or around types)

| Thing | What it is for | Would a user/consumer notice its absence? |
|---|---|---|
| `ClosingAccount` + `bifrost-types-macros::closing_account` + `#[admission]` on every method | One generated gate so post-close calls refuse uniformly; new trait methods cannot compile without an admission policy | Yes: removed accounts that keep syncing or sending are a real bug class. Good design, worth keeping |
| `PartialCommit` ledger | Replay safety for compound writes (4.7) | Yes, as duplicate drafts/sends; keep the capability, move it |
| Throttle budgets/holds/keys, `Account::throttle_keys` | Cross-account and per-mailbox pacing | Yes under Graph throttling; move policy to sync |
| `push.rs`: lanes, sessions, `SessionStop`, `PushGate`, `LaneLease`, 13-clause session contract | Replaces the plan's single `push_stream() -> WatchEvent` with supervised, independently reconnecting lanes | Yes: IMAP needs several IDLE sessions, Graph needs webhook maintenance. But `LaneLease`/`LaneLeaseGuard` (concurrency primitives) do not belong in a types crate |
| `coverage.rs`, `repair.rs`, `InventoryEvent`, `InventoryCompletion`, `Account::repair_inventory` | A proof ledger so an inventory checkpoint never certifies objects it skipped | Yes, as permanently invisible messages. The plan did not see this failure mode; the code's module doc states it well. Heavy but justified |
| `wire/` storage codecs (cursor, ledger, partition) in types | Stable byte encodings of types-owned enums so adding a variant forces a storage decision at compile time | Consumers of sync's persistence would notice. Belongs next to the ledger (sync) unless consumers persist these themselves |
| `account_compose.rs` | Routing typed scopes to composed CalDAV/CardDAV legs | Needed only because of the single-trait design (4.9) |
| `AccountConveniences` extension trait | Product helpers (`set_starred`, `apply_label`, `mark_replied`) driven by declared capability shapes | Yes for consumers; correctly kept off the provider contract |
| Calendar recurrence expansion (`calendar/recurrence_dates.rs`, 1,300 lines), `EventRange` | Shared RRULE/zone logic | Yes for calendar UIs; but this is behaviour, not vocabulary, and would sit better in its own crate |
| `UnsupportedReason`, `FieldViolation` | Precise "why is this unavailable" and "which payload part can't be stored" without parsing prose | Yes (UI can explain). Good |
| `OpenedAccount::skipped_scopes`, `Page::skipped_scopes`, `ContainerList::skipped_scopes` | Partial-availability lanes for shared/delegate mailboxes | Yes, strongly (enterprise shared mailboxes). Good |
| `Created<T>`, `Updated`, `DraftUpdated`, `SendReceipt` sub-structures | "Acknowledged but unidentified" and post-commit follow-up outcomes instead of `Err` after commit | Yes. These are the plan's boundary invariant applied to single-target writes; good |
| `revoke_foreign_scope`, `ScopeRevoked`, `DisableScope` | A revoked delegate folder quarantines only that scope | Yes; exactly the enterprise yardstick |

---

## 7. Scale: where the growth went

`crates/types/src` is ~20k lines. The plan's error module was sized at
"~3x the 188-line `error.rs`" with ~100 tests; the error module is now ~11k
lines (recovery 2,346; partial + tests 2,200; cause 1,405; builder 1,139;
account_error 1,107; scope 1,059). The provider-side translation layers add
~15k more (jmap 4,748; google 2,594; imap 1,886; graph 1,723; smtp 1,624;
dav-core 1,173; net 1,111).

Where it buys something a user notices:

- Per-operation idempotency and absence semantics (no double sends, deleted
  mail vanishes instead of erroring).
- Partial availability lanes for shared mailboxes.
- Typed refusals (`UnsupportedReason`, `FieldViolation`, `ProxyCredentialsRejected`
  vs `AuthLost`, which prevents password prompts and directory lockouts).
- Inventory coverage proof (no permanently missing mail).
- Partial-commit replay safety (no duplicate drafts/sends).

Where it is machinery serving machinery:

- `severity()`, `leg_recovery`, `throttle_observations`, `displaced_holds`:
  folding multiple legs' recoveries and holds into one error, needed only
  because the ledger lives inside the error.
- `ScopeFields` fixed-capacity serializer for `ErrorScope` (a hand-rolled
  serde shape to avoid declared-length drift in length-prefixed formats that
  nothing in the workspace uses for support exports).
- `EngineDirectiveIdentity` mirroring `EngineDirective` for campaign dedup.
- Four parallel `AccountOperation` tables plus a ledger tag table.
- Doc comments that carry review history ("a finding asserting the reverse
  arrangement ... has been filed twice. Read the derives before re-filing it a
  third time" on `ReconcileAdvice`). These are artefacts of the review loop,
  not information about the code.

Rough split, by my reading: about half of the error-module growth is
user-visible behaviour, about a quarter is the cost of putting the
partial-commit and throttle policy inside the error, and the rest is
validation, serialization and defensive comment mass.

---

## 8. What I think of the current code, independent of the plans

Good:

- The classification core is genuinely well designed: typed primary cause ->
  projected kind -> central derivation, with appended evidence unable to
  reclassify. It is easy to reason about and hard to misuse.
- Enterprise behaviour decisions are recorded at the code that implements
  them, with the user expectation that settled them. That makes disagreement
  possible.
- Exhaustive matches are used almost everywhere a new variant should force a
  decision (`skips_absent_target`, `reconcile_dedupes_by_client_id`,
  `ledger_tag`, `message_key::derive`, `ProtocolKind -> Protocol`).
- Tests pin behaviour at the right layer (recovery table rows, decoration
  invariance, idempotency monotonicity).

Bad:

- The types crate is no longer a types crate. It owns a proc-macro-generated
  admission gate, a push lease, tokio-clock retry deadlines, throttle hold
  policy, storage codecs, an operation planner, recurrence expansion and
  account composition routing. Every crate in the workspace recompiles when
  any of it changes, and every consumer depends on all of it.
- The `Account` trait is too big to hold in one head, and its contracts are
  prose. A new provider author must read ~1,900 lines of trait docs to know
  what "correct" means.
- Comment density is extreme and partly historical. Many comments narrate the
  defect that was fixed ("Before this row a permanent refusal at DataFinal
  derived Retry(SameRequest)..."). That is useful once; as a standing comment
  it buries the invariant. Several comments are stale or false (section 9).
- Unused parameters on the central functions (`derive(_scope, ..)`,
  `suggest(.., _scope, ..)`) show the table's inputs drifted away from the
  plan's `(kind, scope, operation, cause)` without anyone tidying the
  signature.

Would I want to maintain it? The error classification core, yes. The trait
and the partial-commit/throttle machinery inside the error, not in this shape.

---

## 9. Defects, latent defects and smells found along the way

Separated by kind, per AGENTS.md.

### Latent defects

**9.1 `AccountOperation::is_idempotent` defaults new operations to idempotent.**
It is `!matches!(self, <non-idempotent list>)`, so a newly added write
operation that someone forgets to list is idempotent, derives
`Retry(SameRequest)` on an in-flight transport drop, and can double-apply.
The sibling tables (`skips_absent_target`, `reconcile_dedupes_by_client_id`,
`ledger_tag`) are exhaustive; this one, the most safety-critical, is not.
Make it an exhaustive match.

**9.2 `AccountErrorBuilder::scope(ErrorScope::Cursor(_))` can retarget an
engine directive after build.** `scope()` rewrites the primary cause's cursor
scope (`cursor_scope_mut`), and `into_builder()` keeps the primary cause, so
`err.into_builder().scope(ErrorScope::Cursor(other)).try_build()` turns
`RestartScope(a)` into `RestartScope(other)` (or `DisableScope`, or
`DowngradeCapabilityForScope`). That contradicts the stated
"decoration, not reclassification" contract and the `with_throttle` doc's
claim that decoration "cannot ... redirect cursor recovery". The rebind exists
for dav-core's collection-to-account routing; it should be a distinct,
explicitly named method on a fresh builder, and `scope()` on a rebuilt builder
should not touch the primary.

**9.3 Support-only diagnostic text is persisted and publicly exposed.**
`AccountError::diagnostics()` is `pub`; `bifrost-sync::cursor::ledger::ErrorDigest`
copies it with `pub` fields; `wire::ledger::encode_diagnostics` writes
support-only text to durable storage. See 4.3.

**9.4 SMTP permanence depends on the protocol stamp.** See 4.5. A producer
that omits `.protocol(Smtp|Lmtp)` on a 5xx turns a permanent refusal back into
a whole-message resend.

**9.5 `Priority` is write-only below the engine.** See section 5.

### Smells / stale claims

- `Priority` doc: "`#[repr(u8)]` so the discriminant is stable for `AtomicU8`
  storage ... see bifrost-net's AccountNet". False; net uses a `Mutex`.
- `ThrottleKey` doc refers to `AccountErrorBuilder::throttle_budget`, which
  does not exist (the door is `with_throttle`).
- `account.rs` section comment: "return `Err(Error::Unsupported)`" names the
  old pre-convergence `Error` type.
- `lib.rs`: "Zero workspace-internal dependencies" is false
  (`bifrost-types-macros`), and the crate depends on tokio.
- **9.6** `Warning` has `kind: WarningKind::StrategyDowngraded` plus a separate
  `strategy_downgrade: Option<StrategyDowngrade>` field; the payload belongs in
  the variant. Same for `scope`/`error` being free-floating optionals that
  only some kinds use.
- **9.7** `MembershipScope::Owner(PrincipalId)` is documented as "never a
  container or lifecycle cursor identity" inside an enum whose name says it is
  a membership. Ownership annotation should be its own field on
  `InventoryEntry`.
- `WireCause::GoogleCalendar(GmailSignal)`, `GooglePeople(GmailSignal)`,
  `GoogleDrive(GmailSignal)`: the vocabulary type is named for one API and
  reused for four. Rename to `GoogleSignal`.
- `recovery::derive` and `recovery::suggest` take an unused `_scope`.
- `RecoveryClass::Cancelled` counts as terminal, so `Fatal::try_from` accepts
  an "account closed" error; any operator-notification queue fed by `Fatal`
  must filter cancellations itself. Consider making `Cancelled` its own
  helper bucket.
- `PauseReason::TenantThrottle` is a permanently reserved, never-emitted
  variant.
- `smtp::message_error_to_account_error` is `#[allow(dead_code)]` with "no
  production caller"; fine under the capability-preservation rule, noted only.
- SMTP classifies some replies by prose hints (`reply_mentions(response,
  QUOTA_HINTS)`, `POLICY_HINTS`). The plan forbade string-matching recovery
  for Graph; SMTP without enhanced status codes may have no alternative, but it
  should be confined to the no-enhanced-code path and tested as such.
- `ReconcileAdvice` doc comment is a note to future reviewers about a
  twice-filed finding, not documentation.

---

## 10. Recommendations, in priority order

1. Make `is_idempotent` exhaustive (9.1). Small, safety-critical.
2. Close the `scope()` retarget hole on rebuilt builders (9.2).
3. Restore the plan's consent boundary: make `DiagnosticInfo` non-public,
   persist a consented-tier snapshot in the ledger (9.3).
4. Move SMTP permanence to the SMTP boundary and make `derive` protocol-blind
   again (4.5).
5. Decide `Priority`: wire it into net admission, or drop `set_priority` from
   the provider contract (owner's call; it is a capability question).
6. Move throttle hold policy (`throttle_holds`, `HoldTarget`,
   `HINTLESS_HOLD_WAIT`, `ThrottleKey` lifting) and storage codecs (`wire/`)
   to sync; keep only evidence types in `bifrost-types`; decide explicitly
   whether types may depend on tokio.
7. Lift `PartialCommit` out of `AccountError` into a write-failure envelope
   returned by write doors, restoring `AccountError` as a leaf classification.
8. Split `Account` into a sync core plus optional facets (4.9).
9. Fold the per-operation tables into one declarative table.
10. Cut historical narration from doc comments down to the invariant and the
    user expectation that settled it.

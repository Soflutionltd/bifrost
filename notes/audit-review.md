# Review of the five plan audits and of the orchestrator's synthesis

Subject: `notes/audit-types.md`, `audit-net.md`, `audit-sync-engine.md`,
`audit-sync-planning.md`, `audit-sync-reaction.md`, and the synthesis written
from them. Checked against the code and the nine `notes/original-*.md` plans.
`reference/`, `docs/` and other notes were not read.

How to read the verdicts: I read code; I ran nothing (no `brokkr`, no test, no
ablation). "Confirmed" means the code says what the report says it says.
"Suspected" means the reading supports it and only a test settles it. None of
the five audits ran anything either, so every behavioural claim in them has the
same status.

---

## 1. Bottom line

- The reports are mostly accurate on facts. Of the load-bearing claims I
  checked, all but a handful hold as stated. The errors I found are listed in
  section 3; none of them reverses a headline, but several change its weight.
- The "durability went the wrong way, rewrite toward the plan" verdict is the
  one I would hold most loosely. The direction is defensible, but the report
  argues it with a wrong account of what the ack token does, the plan it
  appeals to is one of two contradictory plan readings, and the savings are
  an unmeasured estimate. The best argument for it is one no report found
  (section 2.2).
- The synthesis is a fair compression of the headlines but it misstates
  several things: Priority is not "read nowhere", the plan did not have a
  one-store design, "Inbox last" is not in any report, two of the seven listed
  "defects" are not defects today, and several of its "found by N agents"
  counts are wrong. It also omits findings that matter more than some it kept
  (section 5).
- I found three things nobody reported, one of them possibly large (section 6).

---

## 2. The load-bearing claims

| Claim | Verdict |
|---|---|
| Durability model went the wrong way; rewrite toward the plan | Direction defensible; argument partly wrong; "toward the plan" is half true. |
| `CheckpointStore` is the hardest thing in the system and the consumer must write it | Confirmed. The count is 16 methods (13 required, 3 provided), not 14. |
| Broadcast is the wrong primitive once acks exist | Agree. The "~1,500 lines" figure is not a measurement of anything. |
| Newest-first backfill dead; no resume inside a partition | Half right. Wrong for Graph, and the IMAP facts are wrong. |
| Priority is dead | Dead in `bifrost-net`. Alive in the sync scheduler. |
| A newer cursor envelope wipes the account | Confirmed, but it is the least likely form of the problem. The live form is protocol payload bumps. |
| Observability is gone | Narrowed: no per-connection span in imap or smtp (see 2.9). |

### 2.1 Live-change loss on lag

The remaining door is the not-reached branch of `drive_changes_stream` (a batch
sent while no numbered receiver exists): its cursor is still installed, so a
receiver subscribing later and acknowledging a successor commits past a batch
nobody persisted. It needs a recorded delivery gap and a reconciliation walk,
and is tracked as BUG-549, with receiver departure.

### 2.2 The durability model

What the plans actually say:

- `original-sync-engine.md` (the public contract): the checkpoint travels
  inside the batch; "the consumer atomically persists `(items, checkpoint)` in
  one transaction"; a cursor "advances only on consumer ack".
- `original-bifrost-sync.md` (the internal layout): `SyncEngine` holds
  `store: Arc<dyn CheckpointStore>`; "every `Batch` with `checkpoint: Some(c)`
  triggers a synchronous `CheckpointStore::put_change`"; "the
  `CheckpointStore` trait is the engine's only persistence contract; consumers
  wire their own".

So an engine-held store that the consumer implements is in the plan. The code
kept that store and added the ack ordering that the other plan demanded. The
engine report says the plan was inconsistent; that part is right. Calling the
proposed design "the plan's" is true of one document and false of the other.

Where the report's argument is wrong:

- It describes the ack token as an outbox whose replay advances the engine
  after a crash, and says a consumer that forgets to persist tokens "silently
  stalls progress". Through `SyncEngine::ack`, a receipt this attachment did
  not mint (`minted_here` false) writes no position on either lane, only its
  coverage debt. Only a change receipt handed to the next attach can advance
  the row, and only when it descends from the stored row.
- The durable token buys debt survival across a restart, and, handed to
  `SyncEngine::attach_resuming`, the lost live position on a snapshot-diff
  provider (see below).

Residue of the snapshot-diff ghost window (a crash between the consumer's
commit and the ack): the live change lane is closed when the consumer hands its
saved tokens to `attach_resuming` (row ancestry orders a receipt against the
stored row). What remains: the plain `attach` door; an inventory establishment
whose `Done` acknowledgement never landed (any inventory-established provider:
the re-walk never removes what the consumer holds), including one whose final
page was acknowledged but not its `Done`; an untagged stored baseline; and the
retirement a prior attachment decided but died before making durable. With one
transaction these windows would not exist.

What the report underweights:

- `MultiplexerEvent` already hands the consumer the checkpoint, and the token
  already carries the checkpoint and the reports. The data needed for a
  consumer-side commit is already delivered; what is missing is an engine that
  reads its position from what the consumer committed.
- The decisions `persist_ack_request` makes at ack time (completion-marker
  eligibility against the ledger as it stands, withholding on an unwhole walk,
  purge settlement) would have to move before the consumer's commit. That is a
  redesign of the writer, not a deletion of it.
- The fences exist because engine-initiated resets (scope purge, lineage
  begin, account clear) race consumer acks on a second store. They go away
  only if resets become ordered events on the same stream the consumer
  applies. The report does not say this, and it is the actual design work.
- "A third to a half of `engine/writer/`" is an estimate nobody measured.

My view: the direction is right, the claim that most of the crate's size
follows from it is unproven, and it should not be started as a rewrite. See
section 4.

### 2.3 `CheckpointStore`

`bifrost_sync::store_conformance` now checks a consumer's store through the
trait. What it cannot check black-box remains unchecked anywhere: crash
atomicity and terminality after return, a raw-byte index under the historical
calendar tag 3, and compaction hidden behind a completion marker.

### 2.5 Backfill, resume and cold start

Confirmed:

- No account in the workspace advertises `TimeWindowed` or `PageCount`. JMAP,
  CalDAV and CardDAV return `Full` explicitly; Google and Graph take the trait
  default; IMAP returns `UidRange`.
- `BackfillPlan::resume` for a `Fixed` plan is binary: completion marker or
  walk every partition.

Wrong or missed in the planning report:

- "IMAP returns `UidRange` for QRESYNC folders only." The condition in
  `FolderEntry::observe_selection` is sticky UIDs plus a SELECT that reported
  UIDVALIDITY and UIDNEXT. QRESYNC is not involved.
- "For every protocol, an interrupted backfill restarts from zero." Not for
  the establishment walks of Graph and of MODSEQ IMAP folders, which resume at
  an acknowledged page. The claim holds for the backfill lane (JMAP Email,
  Gmail) and for Basic IMAP folders.
- "Newest-first is dead." `uid_windows` plans downward from `max_uid`, so IMAP
  backfill is newest-first. For `Full` it is whatever order the provider
  enumerates. The report's own body says this; its headline does not. The
  accurate statement is that nothing in sync owns the promise.

One point about the "dead code" framing: `TimeWindowed`, `PageCount`, the
open-pages resume and the work-item scheduler path are published surface, and
the first two are variants a downstream `Account` implementation can advertise.
"No production account selects it" was established by searching this
workspace, which is the argument `AGENTS.md` says never settles a deletion.
The report does defer to the owner for some of these; the synthesis says only
"dead in production".

### 2.6 Priority

Residue: IMAP mail opens are not ranked ahead of walks; Graph full-width
background batches spend the Interactive reserve; claims are held through
credential and absorbed retry waits (all filed in `notes/todo.md`).

### 2.7 Retries

Residue: an absorbed short 429 still publishes no sibling hold on Graph (filed
in `notes/todo.md`).

### 2.8 Version mismatches

Confirmed: `wire::cursor::decode_envelope` returns `SchemaIncompatible` for
both directions, and attach's preflight answers one unreadable row with
`reset_account_for_schema_recovery`, an account-wide clear.

Corrections:

- The sync-reaction report says the wipe "is the plan's decision". It is not.
  `original-bifrost-sync.md` says the consumer must clear the cursor for that
  scope; `original-sync.md` says a future engine version read from the
  consumer's store stays a local engine error returned from `attach`. Both
  plans refuse; neither wipes. The engine report has this right.
- The types report says the newer-direction classification "loses nothing but
  bandwidth". The other two call it P2. The synthesis reports agreement where
  there is a disagreement.
- The outer envelope is the unlikely case: `CHANGE_CURSOR_ENVELOPE_VERSION` is
  1 and has never moved. The versions that move are the protocol payloads:
  Graph's is 6, JMAP's 3, DAV's 2. `OpaqueChangeState::open` is exact-match,
  both `RetiredVersion` and `FutureVersion` map to `SchemaIncompatible`, and
  that drives the same account-wide clear. So every one of those bumps is a
  full re-sync of every account of that protocol, upgrade direction included.
  The engine report has this as 5(c), ranked P3 below the downgrade case. I
  would rank it first: it is the form that has already happened, several
  times, and its fix (a per-protocol migration hook, per-scope fallback) is
  the plan's "migration story" at the layer where versions change.

### 2.9 Observability

Residue only: no per-connection span in imap or smtp, and no jmap, graph or
google span beyond the net request span their calls run in. The rest is filed
in notes/todo.md (Observability residue).

---

## 3. Report by report

### audit-types.md

Right: the error core survived and got stronger (kind derived from
`PrimaryCause`, scope carried in `StateCause::CursorInvalid`); 108
`#[admission]` methods; `diagnostics()` is public; `derive` branches on
`Protocol::Smtp | Lmtp`; `derive` and `suggest` take an unused `_scope`;
types depends on tokio and on `bifrost-types-macros`.

Overstated: 4.3 and 9.3, the consent boundary. The persistence is deliberate
and documented (`wire::ledger::encode_diagnostics`: "including support-only
text"), and sync's read door is tiered: `SyncEngine::debt` strips through
`DebtLedger::without_support_text`, and `debt_support_consented` is the door
that returns the text. The report did not find that tiering and concludes the
boundary is "now advisory". What is left is narrower: support-only text is at
rest in the consumer's database, `ErrorDigest.diagnostics` is a public field,
and the consumer's store implementation sees the full ledger. That is a
departure from the plan's "not part of the consumer surface" which wants a
ruling, not a bug.

Understated: its own section 5 point that priority defaults disagree.

Recommendations: 1 and 2 are right and small. 4 (SMTP permanence at the SMTP
boundary) is right and closes a latent resend. 7 and 8 are judged in section 4.

### audit-net.md

Right on everything I checked: priority; tracing; IMAP and SMTP depending on
net unconditionally; `RequestCost` defined and never implemented.

This is the most reliable of the five. Its estimate that 600 to 900 lines of
lifecycle bookkeeping follow from `AccountId` arriving after construction is
an estimate, like every size attribution in these reports.

### audit-sync-engine.md

Right: the durability model as built; the store trait's obligations; the two
contradictory statements on multiple acknowledgers (`BackfillConfig`'s doc
against `note_receipt`'s); `clock_skew_warn` read by nothing;
`with_bandwidth_registry` existing on both the builder and the engine.

Wrong: the role of the ack token (section 2.2); "14 methods".

Understated: 7.1, which the code half-admits; 5(c), which is the live version
of the schema problem.

Missed: the ledger read preceding the cursor preflight.

### audit-sync-planning.md

Right: fixed-plan resume; the multiplexer that was built is
not the one planned (per-scope tasks, a registry scan that respawns them, no
most-active scope, no Inbox preference); `LiveSupersedes` unpopulated by
design; the scheduler's dispatcher being better than the plan's.

Wrong: the IMAP partitioning condition; "every protocol restarts from zero".

"Uncapped poll retry" (bug 7) is misfiled. A poll loop that gives up on a
retryable error would break the yardstick ("a user who loses network expects a
retry"). The real smell is that the delay never grows and a `Terminated` is
broadcast on every attempt.

### audit-sync-reaction.md

Right: the recovery dispatch landed as planned and is used everywhere; the
ingress, the push supervisor and the throttle-budget model are improvements;
the EWS special case in `mutation/campaign.rs` is the one place the engine
classifies by protocol; bulk doors take `Vec` targets and return one report at
the end; `partition_by_account` has no engine caller; `TenantThrottle` is never
emitted.

Wrong: the wipe being "the plan's decision" (section 2.8).

Overstated: 3.5. `CheckpointLane::of` has an `unreachable!` on a
non-exhaustive `Checkpoint`, and `DurableStream::of` maps the same case to
`Unkeyed`, so the two copies do disagree. But `Checkpoint` has exactly two
variants. The panic needs a third one added to `bifrost-types`. It is a P3
hazard and a duplicated mapping, not a defect.

Its "argued inside a subsystem, drifted at a seam" observation is the most
useful single idea in the five reports, with the caveat in section 5.

---

## 4. Are the recommendations the right moves?

In the order I would take them, not the order the synthesis lists them.

4. **Protocol payload migration hook with per-scope fallback, and a typed
   refusal for a newer row.** Right. This is the plan's unanswered concern.
6. **Departure and readerless sends still lose delivery (BUG-549).** Receiver
   numbering, departure sweeps and establishment windows exist for them.
7. **Inbox-first cold start beyond deferred establishment.** A reattach during
   cold start still establishes the remaining folders serially under the
   reopen lock, and the backfill lane (JMAP, Gmail) walks in hash order.
8. **Durability toward a consumer-side commit.** Right direction, wrong as a
   rewrite. After item 6 a large part of what the engine report attributes to
   "two stores" is gone, and what remains can be measured. An intermediate
   step exists that keeps the trait: let the consumer obtain the transition
   for a token and apply it inside its item transaction, then confirm. This
   codebase's own standing lesson is that each fix to teardown or ordering
   moved the hole; a rewrite of the writer by the same process, with no stated
   model and no loss tests, will reproduce the lattice.
10. **Split net into a light crate.** Residue: bifrost-sync still depends on
    bifrost-net for bandwidth types that now live in bifrost-net-core.
11. **Split `Account` into a core plus facets; move `PartialCommit` into a
    write-failure envelope.** Both defensible, both large and mechanical, both
    with no effect a user can see. The envelope also has a cost the types
    report does not weigh: the ledger currently flows wherever an
    `AccountError` flows, including per-item outcomes and stream terminations,
    and a result-type envelope has to be threaded through each of those. These
    are the last things I would do, not structural verdicts 5 and 6.

Recommendations I would not act on as written: deleting the time-window and
open-pages planners, the work-item scheduler path, `LiveSupersedes` or
`partition_by_account` on the strength of "nothing here uses it". Those are
capability removals and go to the owner, as two of the reports say and the
synthesis does not.

---

## 5. The synthesis

### Misrepresents

- **"Priority plumbed everywhere and read nowhere (all 5)."** Read by the sync
  scheduler. Dead in net. Raised by four reports, not five.
- **"The engine-owned second store forced an outbox protocol ... Recommend
  rewriting toward the plan."** The engine-held `CheckpointStore` is in
  `original-bifrost-sync.md`. The plans contradict each other and the engine
  report says so. The token is not an outbox for positions.
- **"Newest-first backfill dead in production."** The time-window and
  page-count planners have no in-workspace user. IMAP's backfill is
  newest-first.
- **"No resume inside a partition."** Not true of Graph's establishment walk.
- **"A newer cursor envelope wipes the account (2)."** The wipe is in two
  reports and a third (types) calls it harmless.
- **"lib.rs still claims otherwise (3)."** One report found the `lib.rs` claim.
- **"Tenant throttle ... rated better than the plan (all)."** Four; the engine
  report does not address it.

### Over-weights

- **The defects list.** Two entries are not defects today:
  `DurableCheckpointSet::new` cannot panic until `Checkpoint` gains a third
  variant, and "uncapped poll retry" is correct behaviour with a pacing smell.
  "Support-only diagnostics persisted and public" is a design departure with a
  consent-tiered read door, which wants a ruling. The other four are real.
- **"Sync no - its size is mainly the cost of the two-store model, the
  broadcast primitive and per-scope poll tasks."** Three reports give three
  different breakdowns, none measured: the engine report says a third to a
  half of the writer; planning says a third contract validation, a third
  fences, a third features; reaction says 40 percent teardown and lifetime.
  A good share of the growth answers problems the plan did not see and the
  reports rate as improvements: identity generations, partial enumeration and
  the debt ledger, reattach, engine-owned push sessions, throttle budgets.
  "The plan's architecture was sounder" is the engine report's sentence, and
  the same report says the plan "underestimated the problem".
- **Structural verdicts 5 and 6** sit beside 1 to 4 as if equal. 3 and 4 lose
  users' data or time. 5 and 6 are about how the code reads.
- **"Inside a subsystem, changes were usually argued; across subsystems, they
  drifted."** One report's observation, promoted to a finding about the whole
  workspace. It holds only with that report's wide definition of a seam, which
  includes sync-to-consumer. The largest drifts (the store trait, delivery
  numbering, the multiplexer topology, resume semantics, dropped inventory
  content) are all inside the sync crate.

### Omits

- **Protocol payload version bumps force an account-wide re-sync.** The form of
  the schema problem that has already been paid.
- **bifrost-sync depends on `bifrost-net` for bandwidth types only, and so
  compiles reqwest, hyper and h2.** SMTP and IMAP no longer do.
- **The multiplexer the plan described was never built.** It appears only as
  "per-scope poll tasks" in the last line.
- **Bulk mutations take a `Vec` and report once at the end.** The plan's
  flagship mutation scenario has no progress.
- **SMTP permanence depending on a protocol stamp** inside the central table.
- **`pause` waits on consumer acks**, and `SyncControl` as one object doing
  seven jobs.
- **`bifrost-types` is no longer a types crate.**
- **Disagreements between reports**: the schema wipe.
- **That nothing was run.** The synthesis carries "suspected P1" once and
  states the rest as fact.

"Plan wrong, code right" is accurate as a list.

---

## 6. Things no report raised

### 6.2 The flow-control tests run a shape production does not

`InventoryPartitioning::PageCount` is set by the stubs in
`backfill_lane_flow_control.rs`, `backfill_scope_fence.rs`,
`backfill_barrier_scope.rs` and `parking_tests.rs`. Those include the largest
integration file in the crate. Production accounts run `Fixed` plans (`Full`
or UID windows), whose resume and marker logic is the simpler branch. The
planning report says the open-pages machinery guards nothing in production; it
does not say that a large part of the test suite's weight sits on it.

### 6.3 Unbounded retained history, documented in place

The `BackfillConfig::lane_capacity` doc states that publication records are
retained until acknowledged, that this is "unbounded PER PARTITION", and that
the `Full` plan has one partition per scope, "so there it is unbounded over
the whole scope's backfill". JMAP Email is the named case. The read-driven
bound stops the ring overrunning; it does not bound this. A consumer that
batches acknowledgements coarsely grows the ledger with the folder.

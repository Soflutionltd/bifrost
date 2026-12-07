# BULKDRAIN2 design: stop a bulk submission at detach without losing decided verdicts

Chain design for the todo entry "Detach can discard completed bulk verdicts a
provider already holds". Settled in spar session
01a252bf-7f8c-7403-9121-290b2a82531a (codex, profile review). The last link
deletes this file.

## Verified premise

- `crates/sync/src/engine/bulk.rs` `run_bulk_pipeline` stops polling the
  provider stream when `slot.shutdown` fires and drops it;
  `campaign.finish_submission(.., shutting_down = true)` turns every
  unanswered handoff into `Unresolved`, finalised as `Unconfirmed`.
- Gmail (`crates/google/src/account/mutation.rs`) holds a decided batch in
  `MutationPhase::Pending` behind a `StrategyDowngraded` warning and behind
  the `Terminate` path's `Terminated`; bisection also accumulates outcomes in
  `MutationProgress` across requests inside one operation.
- IMAP (`crates/imap/src/account/mutate.rs` `submission_stream`) runs folder
  groups in a spawned task and queues batches in an mpsc of
  `STREAM_CAPACITY`; a dropped receiver loses them. Worse than the entry said:
  the task pulls targets from the engine's `stream::iter` input on its own, so
  after detach it can admit and dispatch a whole further folder group before
  its next `send` fails. That is new server work after detach today.
- Graph and JMAP are inline `async_stream`s with no stop fence. Graph
  releases decided verdicts before each request (GBULK rule). Graph and the
  versioned JMAP path use `ready_chunks`, which emits a partial chunk when
  input goes Pending, so an input-side fence can itself trigger dispatch.

## Rejected shapes

- Drain after provider close (engine keeps the stream, waits for close, then
  polls). The stop lands too late: IMAP admits new groups through every detach
  phase before close; a teardown drop guard certifies teardown exit, not that
  the submission's incarnation was fenced (a reopen-lock timeout closes the
  replacement while a reattach tail owns the old one); root shutdown cancels
  every slot then detaches serially, so the pre-close wait is unbounded from
  the campaign's side.
- Verdict-first everywhere with the engine unchanged. Fine for inline
  providers, impossible for IMAP's owned-task producer without giving up the
  property that a dropped consumer does not cut a compound mutation in half.
- Ready-only drain (`now_or_never` until Pending) with no provider change. A
  poll of an inline stream can start a new request.
- Stop carried as a sentinel in the target stream. The provider would have to
  poll input to see it, and a spawned producer that already consumed EOF or a
  provider waiting on a connection cannot.

## Rulings

1. **Explicit per-submission stop.** Every bulk door on `Account`
   (`bulk_set_flags`, `bulk_move`, `bulk_move_from`, `bulk_destroy`, and the
   four `_if_version` doors) takes a stop handle, either as a parameter or as
   a `BulkSubmission<T> { targets, stop }` argument. A published token type in
   `bifrost-types`. The engine passes one per submission, tripped when
   `slot.shutdown` fires. Defaults and wrappers forward it: `ClosingAccount`,
   dav-core `unsupported`, composed IMAP+CalDAV, the
   `bifrost_types::mutation::versioned_mail_stream` adapter (which must stop
   pulling outer targets while still forwarding the active inner stream's
   verdicts), and every test stub.
2. **Close and stop converge on one admission gate.** A provider's `close()`
   trips every live submission's stop; registration is ordered against close,
   so a submission created concurrently with close starts stopped.
3. **Admission is the transition that grants permission to start one unit,
   ordered against stop** - not a token check before an outer future that can
   wait for a transport permit or issue several requests. Per provider:
   - IMAP: keep an owned task per admitted unit so a dropped consumer does not
     cut it; scheduling becomes pull-driven and stop is raced on every input
     path (including the invalid-destination path) and checked before each
     folder and each generation unit. Continuation rule stated per leg: once a
     COPY or STORE has taken effect, that unit's own STORE / EXPUNGE / fallback
     legs may finish (tolerating close taking the connection, reporting the
     evidence held); a unit still waiting for SELECT or its mutation turn is
     not admitted. A folder label alone does not authorize the rest of the
     group. Publication has bounded ownership (reserve result capacity before
     admitting a unit, or a one-shot per unit) so a decided verdict never
     waits on a drain to begin. The task exits on stop or receiver drop, never
     parked on input.
   - Graph: no new EWS item write, ETag preflight, REST partition (several
     can be in flight through `FuturesUnordered` in `batch.rs`) or
     source-absence probe after stop; requests in flight may settle.
   - JMAP: no new `Email/set` and no eligibility read after stop; an
     eligibility read already done grants no permission to start its write.
   - Gmail: the existing fence covers the outer operation; bisection's inner
     requests must be gated too.
4. **Verdict-first.** A provider publishes each outcome when it becomes
   final, never holding one behind a warning, a `Terminated` or another
   request (Gmail `Pending` and bisection accumulation included).
5. **Stopped-before-dispatch is a per-target bulk outcome.** A
   `StoppedBeforeDispatch` case on the bulk mutation surface, in the same item
   lane as success, failure and uncertainty; not a `Terminated` (cannot name
   ids in a mixed batch), not a separate `SyncEvent` (second channel for
   exactly-once accounting), not `ItemOutcome` itself (it also serves
   hydration), and not `Failed` with Unsent evidence: `record_item` routes
   every `Failed` through refusal and recovery classification, and
   `AccountClosed` derives `RecoveryClass::Cancelled`, which the planner
   sends to an operator-override directive. The new case bypasses refusal,
   retry and recovery.
6. **Engine accounting.** `begin_submission` stops marking the whole cohort
   `InFlight` up front: the engine tracks the input handoff, so a target the
   provider never pulled is `Unsent` by the engine's own proof. A pulled
   target answered `StoppedBeforeDispatch` counts as answered for this
   attempt without erasing history: if an earlier attempt may have landed,
   the target stays `Unconfirmed`; an earlier established result stands. A
   pulled target with no verdict at the deadline is `Unconfirmed`.
7. **Engine drain.** On shutdown the campaign trips the submission stop,
   releases activity and admission (a pause or reattach may wait on
   activity), and keeps polling the stream until it ends or a deadline of one
   `detach_timeout` measured from when the campaign observes shutdown; the
   deadline wins even against a stream that keeps returning ready events.
   Verdicts are recorded normally. Close stays independent of the campaign.
8. **Scope fence.** No account-wide drain, no promise that admitted work
   completes, no redesign of transmission evidence outside bulk mutation.

## Acceptance test (engine level, hermetic stub provider)

One committed move unit carrying a replacement id and a second unit already
buffered. Cancel the slot while the provider's close is deliberately blocked.
The campaign returns the replacement id inside its own budget; the buffered
sibling never dispatches and reports `Unsent`; an earlier unanswered attempt
stays `Unconfirmed`; dropping the campaign leaves no producer parked on input
or publication. Plus per-provider hermetic tests of the fence (IMAP duplex
transcript: stop after a committed MOVE, next folder never SELECTed; Gmail:
held batch delivered; Graph and JMAP stub transport: no request after stop).

## Link plan

1. types + sync engine (large): stop token type, `BulkSubmission` or extra
   parameter on every bulk door, `StoppedBeforeDispatch` outcome, default
   impls and `versioned_mail_stream`, `ClosingAccount`, dav-core, all test
   stubs compiling with a no-op stop; campaign handoff tracking, the drain
   loop and accounting rulings 5 to 7; the acceptance test; reference/types.md
   and reference/sync.md contract text replacing the "stops polling" ruling.
2. IMAP (large): pull-driven owned-unit producer, per-leg continuation rule,
   bounded publication, close trips stops; reference/imap.md.
3. Google (medium): bisection gating, verdict-first `Pending` removal, close
   trips stops; reference/google.md.
4. Graph (medium): fences at every request kind including concurrent
   partitions; reference/graph.md.
5. JMAP (medium): fences in `mutation_stream`, `versioned_stream` and
   `write_eligible`; reference/jmap.md.
6. Green link: loop the full gate, close the todo entry, delete this file,
   commit.


### Link 1 implementation

- Every `Account` bulk door takes `BulkStop` after its input stream and
  returns `BulkMutationStream`. `BulkMutationOutcome::Outcome` wraps the
  existing item outcomes. `StoppedBeforeDispatch` carries an object ID.
  The versioned adapter forwards the same handle to each active inner
  stream and stops pulling the outer stream when stopped.
- `BulkAdmissionGate` registers live handles, orders dispatch permission
  against close and stops registered submissions on close. ClosingAccount's
  generated wrapper registers bulk handles and forwards them. ClassedAccount
  forwards the handle under the original work class.
- The engine records a handoff when input is actually polled. It stops the
  input on shutdown or submission completion. Each stop is a child of the
  slot shutdown token so a provider task sees the fence before the campaign
  is polled again. The provider stream gets one detach timeout after the
  campaign observes shutdown. Activity and scheduler admission
  are released before polling for further verdicts. A caller dropping its
  campaign also trips the stop.
- A stopped verdict bypasses recovery, as does an input handoff that never
  happened. Untaken targets can still be retried after a retryable stream
  termination, with no read-back for that attempt. Keeping the earlier
  result or uncertainty prevents a stopped retry from rewriting prior evidence.
- Hermetic tests cover the blocked-close move and its replacement ID, stopped
  and untouched siblings, earlier uncertainty, the deadline against a stream
  of ready events, and the versioned adapter's active inner stream.
- Provider overrides accept the handle and lift their existing streams into
  the bulk outcome lane. Links 2 through 5 still need to install each
  provider's dispatch and close fences and publish stopped outcomes and
  decided verdicts at the boundaries specified above. No open design decision
  was handed back by link 1.

### Link 2 implementation

- IMAP bulk streams accept the stop and register it against synchronous
  close admission. Poll-driven demand gates input, folder and generation
  scheduling, and each MODSEQ group. Stop and receiver drop wake pending
  input and folder preparation. Buffered targets stopped before dispatch
  receive their own outcomes. The versioned adapter seeds the inner worker
  with the target it already took so a stop cannot strand that handoff.
- The driver checks the first write's fence after bandwidth admission.
  An acknowledged COPY or effective STORE retains ownership of its own
  continuation, including fallback, EXPUNGE and verification. The same
  folder selection can serve a later MODSEQ group only under fresh admission.
- Each group publishes verdicts before the next group. A STORE's already
  decided subset publishes before the applied subset's continuation, and
  preparation verdicts precede a stream termination. Output ownership is
  bounded by the admitted unit and buffered window, including on shutdown.
- Hermetic transcripts cover native MOVE, COPY fallback, verdict-first
  destroy, stop during SELECT, close while input is pending, and a stop
  at the versioned handoff. The IMAP reference records the contract. No
  open design decision was handed back.

### Link 3 implementation

- Gmail registers bulk submissions against account close and fences every
  wire attempt through net's dispatch guard after transport admission.
  Label refresh, label bodies, bisection subdivisions and the TRASH fallback
  use the same fence. Buffered targets with no write evidence report
  `StoppedBeforeDispatch`.
- The stream publishes each request's final verdicts before any further
  request, warning or terminator. Partial label writes and interrupted
  admitted requests retain uncertainty. A ready response wins a simultaneous
  stop, preserving the existing Gmail close behavior for unanswered writes.
- Hermetic coverage checks close between bisection requests, stop racing a
  queued write's transport grant, and verdicts preceding downgrade warnings.
  The Google reference records the contract. No open decision was handed back.

### Link 4 implementation

- Graph registers every active bulk submission with its own close gate.
  Its REST and EWS funnels use net's shared wire dispatch guard after
  transport admission. Independent REST partitions and individual EWS item
  writes retain their admitted replies, and a stop wakes requests waiting
  for their first dispatch. Buffered targets receive stopped outcomes,
  including partial versioned chunks released by `ready_chunks`. Versioned
  move and destroy retain a target taken by the outer adapter even if stop
  lands before that target's inner stream is polled.
- Destination proof, Exchange ID translation, ETag refresh and move source
  probes use the same fence. Translation failures are published per mailbox
  before another mailbox is queried. When stop prevents a move 404 probe,
  Graph publishes the original refusal without inferring source absence.
- Hermetic Graph transcripts cover partial versioned input, close between
  EWS item writes, a healthy partition alongside a held sibling, and verdict
  preservation when stop prevents a source-absence probe. The Graph
  reference records the contract. No open design decision was handed back.

### Link 5 implementation

- JMAP registers bulk stops against close and checks each HTTP attempt at
  net's dispatch boundary, after transport admission. Stop wakes requests
  that have yet to dispatch. An admitted attempt retains its response and
  transmission evidence.
- Both route buffers and versioned ready chunks answer targets taken but
  never dispatched with `StoppedBeforeDispatch`. Email/get, the pending
  submission queries and their fallback reads, and Email/set each use the
  same fence. An eligibility read cannot admit the write.
- Local routing failures and final eligibility verdicts are published
  before another request. Conflict retries rebuild eligibility for the
  remaining targets. Hermetic transcripts cover stop during input and
  transport admission, between eligibility and a write, and between
  groups. All five stop regressions fail with the fences disabled.
  The JMAP reference records the contract. No open design decision was
  handed back.
- JMAP passed 5503 tests across seven sweeps. The full workspace check
  reached Clippy and reported only concurrent IMAP and sync failures.

# OBSERV residue: design and link plan

Chain for the notes/todo.md entry "Observability residue (OBSERV,
2026-12-07)". Rulings below were settled in spar session
01a25125-d95f-7cd2-9dc3-2510f3a84028 (codex, review profile). The yardstick
throughout: what an enterprise Outlook deployment's support engineers and
tracing backend expect. Scope test for every link: the change observes an
existing delivery, commit, connection or ownership boundary. A new
acknowledgement guarantee, an exporter-independent link system or a pool
redesign is out of scope and gets filed, not built.

## Rulings

### (a) Consumer context across engine tasks

- Premise corrected: bulk campaigns (`engine/bulk.rs`, `mutation/campaign.rs`)
  poll provider work inline in the consumer task, so the context already
  reaches it at the engine boundary. Provider-internal spawns (IMAP
  `spawn_classed` in `crates/imap/src/account/mod.rs`) restore only
  `WorkClass`; they lose it (see (f)).
- The unit of propagation is the specific provider work a consumer operation
  delegates. A capture helper in bifrost-types (capture
  `TraceContext::current()` synchronously at the handoff, rescope the spawned
  future) is applied at the operation owner of each one-to-one handoff:
  unsubscribe teardown (`engine/mod.rs`), BOTH detach spawns (the reservation
  owner and its inner `teardown.run`), failed-attach cleanup and reattach
  retirements where a consumer call owns them, and the push ask.
- Joining engine workers inside a captured scope does not transfer context into
  them. Deferred forget or salvage inherits only if it is itself an authorized
  provider leg of the same operation.
- Provenance is carried from the initiating call to the cleanup owner, never
  captured from ambient state in a drop path (the oneshot drop side is an
  ownership accident).
- Push ask: the registration carries the consumer's wire context; a late
  compensating delete runs under the attachment with explicit provenance
  carried on the answer, not chosen by whichever side drops the oneshot.
- Coalesced push hints: no header propagation; the reconcile stays under the
  attachment. Bounded local links from webhook to reconcile are a follow-up to
  file in notes/todo.md, not part of this chain.
- Public `Scheduler` `WorkItem` submit/pull: refused (the consumer owns the
  thunk and any future it starts); say so at `scheduler/lanes.rs` and in
  reference/sync.md.

### (b) Recording hook

- A `TraceRecorder` trait in bifrost-net, installed per `Net` (not a process
  global, not ambient). Two levels: exchange and attempt, each with an
  exactly-once terminal outcome and a cancellation guard; guards own nesting
  order (a pending attempt ends before its exchange).
- Explicit and declined inputs bypass the recorder and keep today's behaviour.
  `start_exchange` returning `None` keeps inherited forwarding or generated
  fallback. An accepting recorder owns trace id and sampling for the whole
  exchange; Net makes no second id or sampling decision.
- An attempt starts after local pre-dispatch checks and ends at headers or
  dispatch failure; body transfer is separate (see (c)).
- Attempt creation is separated from header injection: an off-origin redirect
  hop is recorded locally with both headers suppressed. Local telemetry
  distinguishes a locally recorded id from one sent to the provider.
- Contract violation (an attempt context not in the exchange's trace or not
  identifying the attempt): suppress injection for that attempt, emit a
  bounded diagnostic, continue the request. Never mint a replacement id.
- Recorder callbacks get bounded fields only: method label, hop index, status,
  `kind_name`. No URL, header value or foreign error text.
- The JMAP WebSocket upgrade (`crates/jmap/src/client_ws.rs`) uses the same
  lifecycle: an answered 401 is a status, a 101 with the wrong subprotocol is
  an answered attempt and a failed upgrade, the outer timeout reports timeout
  (not caller cancellation), and the exchange ends at upgrade establishment.

### (c) Streamed body end: LANDED with this chain's first link

Observer at both successful body handoffs (`send_streaming`,
`download_stream_gated`), outermost; its own `bifrost.net.body` span following
from the request span with the exchange `trace_id`; first EOF or error wins,
unfinished drop is `dropped`; `bifrost_net_streamed_bodies_total{outcome}`.
reference/net.md Request telemetry carries it.

### (d) Sync delivery counters

- Published: counted once per logical unit after successful numbered fan-out at
  EVERY door: `enqueue`, `send_rebaseline_unit`, rebaseline enumeration pages,
  `send_marker` (all `crates/sync/src/delivery/`), using actual reach for
  cohort sends. Bounded kind label; token-bearing publications distinguished
  from data units; a synthetic lead plus its principal is one unit. A
  completion marker counts as a publication, never as a page.
- Acknowledged: a writer-side checkpoint decision counter (fresh commit,
  already persisted, withheld by reason, rejected token, store failure),
  described as checkpoint decisions only; repair acceptance and topology
  verdicts are separate writer operations with their own counts if built.
- Backfill pages durably acknowledged: the real count. The basis is captured
  during the writer's fenced pre-write decision and finalized only on a fresh
  commit (never looked up in the live ledger after the write, which retirement
  or reset can change meanwhile). Look for a bounded representation from
  delivered-page ordinals and the durable watermark within a walk, gap evidence
  deciding when the prefix is vouched for; prove it against same-checkpoint
  pages, replay, retirement during a write and a receiver joining mid-walk.
  Adding missing evidence is in scope; changing what an ack certifies,
  capacity release, or unbounded history is not.

### (e) IMAP and SMTP connection telemetry

- A connection id is allocated when a new connection attempt starts and kept
  through dial, setup, pooled use and disposal. The connection span is
  parented on the account or pool span when available, else a root: never the
  child of the first caller (later commands, IDLE and shutdown would land in
  that caller's trace and sampling).
- IMAP: command-channel events carry the issuer span and connection id, and
  distinguish enqueue or driver claim from wire dispatch (the driver can refuse
  a queued command before a byte is sent).
- SMTP: built in bifrost-smtp under its `tracing` feature: a submission span at
  the entry point recording the connection id after checkout; establishment,
  reuse and retirement events in both runtime paths; a partial recipient
  result visible as such. A brokkr sweep must enable smtp `tracing` with
  `tokio`, and with `account-error` off if the raw transport is touched; today
  no sweep enables it, so the existing gated code is unchecked.

### (f) Consumer doors

- Passthrough (`engine/passthrough.rs` `call_on_slot`, `direct_stream`,
  `host_attachment`): a `bifrost.sync.call` span, child of the consumer's
  current span, with `account_id`, the numeric attachment (held as typed slot
  data, not read back from the span) and a bounded operation name,
  `follows_from` the account span. Entered around construction AND
  instrumenting every poll of the returned future or stream; the weak-slot
  recovery ownership is unchanged.
- Provider-side handoffs: IMAP `spawn_classed` carries the call span into
  operation-specific producer tasks, while connection drivers and long-lived
  workers keep independent lifetimes.
- `subscribe_push`: a call span for the caller's wait, the spawned ask its own
  short-lived operation span under the attachment linked to the call, and
  cleanup its own lifetime and causal attribution, so caller timeout, late
  provider answer and engine retirement of an unadopted registration read as
  three outcomes.
- A tracing span does not install a `TraceContext`; the W3C contract stays
  explicit and documented.

## Link plan

Every link updates the reference docs its behaviour promises (net.md,
sync.md, imap.md, smtp.md, types.md, jmap.md) and removes the residue it
closes from the notes/todo.md entry.

1. (c) streamed body end. Small. LANDED by the first implementer.
2. (f) passthrough call span and IMAP `spawn_classed` span carry. Medium.
3. (a) capture helper plus unsubscribe and detach handoffs, Scheduler refusal
   comment. Medium. Waits until crates/sync/src/engine/reattach/ and
   crates/sync/src/push/ are free (another agent owns them now) for the push
   ask, late-answer provenance, reattach retirements and the subscribe_push
   ask span of (f). Medium.
4. (b) recorder trait in bifrost-net, HTTP exchange, JMAP upgrade. Large.
5. (d) publication counter at every door, writer checkpoint decision counter.
   Medium. Then the backfill page durable count. Large, deep reasoning.
6. (e) IMAP connection id and spans; SMTP connection telemetry and the sweep.
   Large.
7. Green link: loop the full `brokkr check` until green, delete this document,
   close the todo entry, commit.

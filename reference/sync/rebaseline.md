# How a consumer is rebaselined

Consumer rebaseline demands, topology markers, rebaseline sweeps, and live
delivery gaps.

## Consumer rebaseline demands

`SyncEngine::rebaseline_demands` reads the obligations for an attached or
detached account. The writer records a scope demand before it installs a
fresh Ready cursor or publishes establishment inventory from an absent row
or an untrusted resume row. IMAP resumes from the original MODSEQ, which
covers changes to the acknowledged prefix. Graph's nextLink gives no such
guarantee. An outstanding scope demand keeps its identity through
establishment retries and reattach. A scope restart records a fresh identity
in the ledger write that handles the retirement. An account clear replaces
the previous demands with a fresh account demand in the same store operation
that clears checkpoints. Consumers can keep items across a short interruption
and need a way to reconcile items that vanished or arrived while sync had no
trusted continuation.

The account demand settles on three separate proofs, all for the current
discovery evidence (`cursor/ledger/rebaseline.rs`). Discovery: the provider's
positive per-namespace evidence (`TopologyEvidence::discovery_complete`);
nothing is certified absent by stream exhaustion or by comparing scope lists.
Projection: the consumer's `TopologyVerdict` on that evidence's Topology
marker, because after a clear only the consumer knows which scopes it holds.
Children: a scope demand for every discovered scope, each repaired under a
continuation the current incarnation validated, or resolved as absent. A
repaired child is kept in the ledger beside the demands; a reset of its scope
reopens it with its binding. An absent child (`TopologyEvidence::presence`:
listed under no namespace, and its recorded namespace complete or omitted from
an authoritative family) leaves both lists and owes both purge lanes, so the
same key's return establishes fresh and owes a new child.

### Topology markers

`Change::Rebaseline(Rebaseline::Topology { demand, discovery, issuance,
topology })` is the stream's statement of which discovery its data belongs
to. The issuance state lives in the delivery gate under its own lock
(`delivery/topology.rs`), so a marker, a receiver's numbering and its
departure are ordered with every data send. The marker carries two
identities. `discovery` is minted only when an attach or cutover installs a
discovery. `issuance` is minted again on every reissue of that discovery.
A consumer discards a staged rebaseline attempt only on a marker whose
`discovery` differs from the one the stage began under; a reissue leaves the
stage open (the engine does not abandon the attempt either). The attempt's own
lifecycle rules (an incomplete End, a restart) are unchanged. Discovery ids
are compared along one receiver's stream, in stream order: a projection fed
by several receivers cannot order markers across streams by id.

A marker sent to every receiver also goes to the observer ring, always as
the provenance snapshot: same `discovery`, `issuance` and evidence, `demand`
`None`, so no ring event yields a `TopologyToken` (`Marker::observed`;
`SubscriberState::broadcast` debug-asserts it). An acknowledged destructive
marker is the consumer's proof that it committed the removals the demand
authorized, and an observer is a lossy tap that certifies nothing; a ring copy
carrying the demand would let an observer settle a marker that, sent while no
numbered receiver was attached, no consumer had ever held.
The ring copy records no holder, so the destructive marker stays owed and the
next numbered receiver gets it under a fresh issuance. A subscriber's own
bootstrap marker never goes to the ring. Pinned by
`an_observer_gets_no_topology_token`.

- **Attach** installs the discovery on the gate before the slot is published,
  binding the gate to the ledger first so the writer can reach it, and
  activates its children durably. Every numbered receiver's first item,
  enqueued inside the lock that numbers it, is the current marker:
  destructive (with the account demand) if a demand is outstanding,
  unacknowledged, and no live receiver holds it; otherwise a provenance
  snapshot with no demand. A gate no attach installed issues no marker.
  The writer durably remembers namespace-bound scope keys before exposing
  an attach, cutover or cut marker that lists them. A fresh attachment bars
  any historical key its discovery does not bind, including a key sighted
  only as unclassified. A later listing marker lifts the bar before the
  scope can publish. This keeps a removed folder from returning unlisted
  even if the consumer committed its removal and exited before acknowledging
  the destructive marker. An aborted topology change may conservatively add
  keys to the history.
- **Cutover** swaps the account handle, bumps the drive generation, raises the
  scope fence of every scope the retiring incarnation may still produce for
  that the new discovery does not list, and enqueues the marker to every live
  receiver, in one critical section under the registry write lock
  (`CursorRegistry::replace_topology_committing`, registry then delivery). A
  send for an omitted scope that loses the delivery lock to the marker sees
  the raised fence and is refused, so nothing the retiring incarnation
  produces for a scope the marker may remove follows it; a new drive needs the
  bumped generation and publishes after it. Old data for a scope the new
  discovery still lists may follow the marker: a scope key is server identity
  and the binding is per scope, so the observation is true of the scope under
  its new binding. The install is `ChangeDelivery::cutover_topology`, the
  cut below minus its refusals (the swap has happened): every once-bound
  scope the new evidence makes `Absent` has its lifecycle epoch bumped and
  fence raised (cursorless ones too, revoking deferred work), its both-lane
  retirement registered, and is barred and stamped like a cut's; open
  rebaseline attempts are voided, so an attempt's late incomplete End never
  follows the marker. This holds with or without an account demand: a later
  demand reissues this same discovery's marker destructively. If retirement
  admission is sealed (the writer is exiting and accepts no new topology
  acknowledgement) the scope is barred unstamped and keeps the disable
  reset. A barred scope the discovery sees only unclassified is neither
  established nor admitted at the swap. Pinned by the tests in
  `engine/reattach/cutover_bar_tests.rs`.
- **Cut** (`ChangeDelivery::cut_topology`). A provider deletion is not by
  itself proof the consumer dropped the deleted scope: a lifecycle `Deleted`
  retires cursors and purges lanes but delivers no removal, so only a
  destructive marker on evidence that makes the scope `Absent`, acknowledged
  with any verdict, certifies the consumer committed the removal. When a
  deletion is owed while an account demand is outstanding, the supervisor's
  topology recheck rereads discovery and, if the read proves a once-bound
  scope absent, installs the new evidence in place on the SAME incarnation: no
  registry generation bump, no account swap. One critical section (registry
  write lock, delivery lock, held deletions) retires every absent scope,
  voids every open rebaseline attempt (their pages and both Ends are refused
  from the marker on, since the consumer discards its stage at the new
  discovery), stamps the current live-data position, and sends the marker.
  Each absent scope is then BARRED: nothing may establish it
  (`AccountSlot::establishment_blocked`) until a later install lists it, since
  a consumer ignores every edge into a scope a marker made absent. A creation
  of a barred scope owes a return, and a listing install lifts the bar. A
  return whose read does not list the scope in a namespace (`Unknown`, or
  only unclassified) stays owed. Discovery retries start at 60 seconds and
  double up to five minutes so a recreated folder can still return without
  repeated discovery reads on every capacity recheck. The verdict landing
  on a marker stamping an absence PROVES it
  (`Issuance::absences`): see "Live delivery gaps". A rebaseline page is
  refused once its attempt's terminal is no longer open
  (`admit_rebaseline_page`). Pinned by
  `a_cut_proves_its_absences_and_bars_them_until_listed` and
  `a_cut_voids_open_rebaseline_attempts`. A standalone `DeliveryGap` demand
  for a deleted scope with no account demand has no marker to commit its
  removal and stays owed.
- **Reattach defers walking establishments** (`WalkPolicy::DeferToCutover`):
  a staged inventory walk would publish numbered pages ahead of the marker,
  and an abort could not take them back. The decision and its rebaseline
  demand are made in staging; the walk runs on a deferred-inventory worker
  the reattach starts after its commit, each item rereading its lane under
  its owner. A walked scope is cursorless when reattach returns, and a walk's
  failure is the worker's retry, not a failed replacement. The attach worker
  rereads its lane whenever its admitted handle is not the incarnation its
  item was read under.
- **Reissue.** A destructive issuance is kept while a live receiver that took
  it holds it and the latest verdict recorded for it is not `Reconciled`.
  When the last holder departs, the same discovery is reissued under a fresh
  issuance id at the current stream position to the receivers still live (or
  to the next subscriber); when the writer's account demand changes (a
  runtime schema clear), every live receiver gets it. While a verdict on the
  current issuance waits for its ledger write, no reissue is decided: a
  departure only drops its holder and a new subscriber gets the provenance
  snapshot. Once the write answers, the gate records the verdict and, if no
  live receiver holds an issuance still owed, reissues it to every live
  receiver at once.
  Marker copies take a forced advisory permit and never wait for queue space:
  a reader that has stopped reading accumulates one per issuance.
- **Transitions.** A reattach opens a topology transition in a writer turn
  right after discovery: an acknowledgement already queued to the writer lands
  before staging reads any lane, and every later one answers stale until the
  cutover installs the new discovery or the attempt ends. The transition id is
  minted and its abort armed before the request is sent, so a cancelled
  attempt cannot leave one open; an aborted transition reissues an
  unacknowledged destructive marker under a fresh id.
- **`SyncEngine::ack_topology(account, token, verdict)`**, with
  `MultiplexerEvent::topology_token`. The consumer first commits, at the
  marker's stream position, every removal the evidence authorizes
  (`TopologyEvidence::presence` is `Absent` for a scope bound to a complete
  namespace, or to an omitted namespace of an authoritative family), and
  ignores any later edge into a scope the marker made absent until a later
  marker lists it. It answers `Reconciled` if nothing it holds is `Unknown`,
  else `Unresolved`; a later verdict for the same issuance may follow in
  either direction. The verdict that counts is the last one the writer
  recorded, in arrival order: an `Unresolved` after a `Reconciled` forgets
  the reconciliation proof and makes the issuance reissuable again, so a
  consumer retries only its latest decision, never an older one.
  The writer refuses a token of any other issuance, demand or a transition in
  progress as `TopologyAckOutcome::Stale`. Otherwise one ledger write
  activates the discovery's children, resolves every Absent child (both purge
  lanes owed), and clears the account demand when all three proofs hold. One
  logical projection per account: any receiver's acknowledgement answers for
  all.

### Rebaseline sweeps

The repair drive (`engine/rebaseline.rs`, one worker per attachment) settles
scope demands. An attempt REBASES: the provider's complete enumeration ends
with a rebased cursor R whose baseline equals the enumeration (sighting
closure, `Account::rebaseline_stream`), and the End installs R. A sweep
certified by a later poll of the old cursor would keep a sighting deleted
before that poll forever: the old baseline never held it, so the old
continuation never reports it (IMAP and DAV snapshot diffs, CalDAV tombstone
suppression, JMAP's created-and-destroyed omission).

The provider can list membership at one state and replay stale content from
R. It can also use a paged read that covers items that stay in the domain
throughout the walk, with the staged sightings (minus removals) as R's
baseline. The first poll from R starts reconciliation against the domain.
Reconciliation reports missed members even below a listing watermark,
retracts sightings that have left the domain, and refreshes stale content.
Incomplete polls preserve outstanding reconciliation for retry. This lets an
Outlook user repair a public folder that spans multiple EWS responses.
A walk that cannot prove coverage with either form must report degraded
coverage or omit the checkpoint, leaving the repair demand owed.

Ordinary backfill on a scope with authoritative repair persists a scope
demand before exposing inventory entries. An item created after the live
baseline and deleted before the first live observation can be absent from
both ends of a live diff. The sweep removes that sighting if it has vanished,
as an Outlook user expects. If a sweep begins before the inventory is sent,
the observation fence refuses the page. An already-issued End cannot settle
the demand for a later sighting. Backfill persists the sighting demand before
reserving numbered delivery capacity, so a stalled store leaves that capacity
available to other folders. A page refused after the write may leave a
conservative sweep owed for the provider observation. The demand certifies
no delivery, and the reservation and publication still check the walk fence.
The repair lets an active backfill continue while it makes progress, and runs
after it finishes, parks, or stalls.
Continuity losses and live delivery gaps still get their own repair without
that delay. Graph calendar backfill enumerates the installed calendar window
so the same repair covers all its sightings.

A provider can use a stable scope key for a slot whose native selection
can change. Reattach asks the replacement's local
`Account::cursor_selection_changed` classifier before retaining such a
cursor. A proven change makes a new scope demand durable before the
swap, with an undo record in the same ledger write. Each record names the
reattach attempt, scope and staged demand id and preserves what the demand
replaced. An abort restores those priors newest first while the staged id
still owns the scope. The writer reconciles uncertain staging replies first,
so a write that landed despite its error still belongs to its attempt. A
refused reconciliation leaves the abort unanswered. The writer retains it
and retries after reconciliation, and the caller can repost it.

The registry cut drops the old cursor and fences the old scope before
publishing the topology marker. The commit removes its undo records in a
ledger write even when it has no provisional row to pardon. If confirmation
fails, the writer retains the demand verdict, reapplies it against the
reconciled ledger on subsequent requests, and makes a final attempt during
detach drain. A completed reconnect's repair therefore survives a transient
store failure even when no subsequent change row is written. An acknowledgement
or live establishment can also confirm a demand in the same atomic write
that makes its change row resumable, using the attempt's replacement scope
fence. An old-selection row or a born-condemned reattach insert cannot supply
that evidence. Saved receipt adoption runs after orphan recovery and follows
stored row ancestry, so a receipt from a prior attachment cannot confirm a live
cutover.

A staged demand is not swept until its attempt's cutover commits. The
attempt is marked cut in the same registry critical section as the account
swap. Before that mark, the only cursor a sweep could walk is the retiring
view's: the attempt's error path releases its establishment owners before its
abort is served, and a scope-local establishment failure releases one while
the attempt goes on. An End settled there would consume the staged id, and the
abort could no longer restore the prior. The writer's outstanding-demand test
refuses such a demand for issuance, settlement and lapse alike, and the repair
worker skips it so no enumeration is spent. After the mark, any End is the
replacement's, because a key sampled before the swap no longer matches at the
splice. Settlement drops the settled id's undo record in its own write.
Every staging write also drops the undo records of attempts already cut in
this attachment before it builds its own undo. Otherwise, a cut attempt whose
confirming write was refused would hand its pre-cutover prior to a later
attempt, and that attempt's abort would erase the installed view's demand. An
Outlook user expects a failed reconnect to keep the existing repair owed, and
a completed one to keep the repair its new view asked for. A cut whose
confirmation never reaches disk before detach is still unwound by the next
attachment's recovery.

An abort applies undo to the live ledger first. A refused write is carried
by the next ledger write or the drain at detach. On the first ledger load
the writer applies the same undo to all leftover records from earlier
attachments, newest first. An Outlook user expects a failed reconnect to
leave the existing baseline obligations intact and a later attach to recover
staging abandoned by detach or process exit. Detached reads through
`SyncEngine::rebaseline_demands` show the raw durable snapshot, including
staged demands pending that recovery. The new generation owns the
scope restart. Attach also checks stored cursors so it can restart from
a crash that left the previous selection's checkpoint on disk.
Hydration issued under the retired selection receives a cancellation
because these reads can carry memberships attributed to the previous
primary. New hydration still routes by the object id through the
replacement, including when the old primary is now a share.

- **Exclusion.** The attempt holds the scope's establishment owner and drive
  lease (taken before scheduler admission) and its activity guard from before
  Begin through the End or abandonment: no poll, push, fusion or
  establishment publishes in the scope meanwhile. A pause, stop or
  `checkpoint_now` abandons it.
- **Observation gate** (`ObservationGate` in `cursor/coverage.rs`). Begin
  closes the scope's gate and moves its epoch; the End or abandonment reopens
  it under a fresh epoch; a reset reopens it. A backfill page or marker and a
  repair hint carry the epoch of the fence their walk read, and are refused
  while the gate is closed or once the epoch moved: nothing observed before
  the splice is applied after it.
- **Cohort and staging.** Begin goes to every live numbered receiver (the
  cohort); tagged pages and the End go to the cohort only. The consumer
  stages tagged entries and removals and applies them only at a complete End.
- **Splice** (`CursorRegistry::splice_rebaseline`, in a writer turn). Under
  the lease, in one registry cut: the key, the leased entry, the domain of
  both the installed cursor and R are rechecked; the End carries R as its
  checkpoint at the entry's next chain position, with a token that is that
  change publication plus the settlement; R is installed only if a cohort
  member took it; the scope's certificates are dropped. Acknowledging the
  End writes row R and settles the demand in the same acknowledgement.

- **Continuation certificates** (`cursor/continuation.rs`). A live drive
  (poll or push) whose provider ends with `SyncEvent::CaughtUp`, whose
  terminal reached a numbered receiver with no delivery gap in that drive,
  records the certificate against the exact entry it installed, under its
  drive generation and the fence it published under. The record's key is the
  registry generation, scope fence, scope incarnation, lane generation and
  chain epoch; a cutover, reset, reinstall, chain restart or splice makes it
  stale. Certificates prove the account demand's children only. The proof
  uses the provider's reconciliation from the child's anchored baseline
  through its certified frontier and gap-free delivery of that drive. For
  Graph EWS public folders this covers differences observed by the scan
  against its cursor baseline. For example, a read flag hydrated between
  scans can revert under the same ChangeKey before the next scan, leaving
  no difference to report. The engine has no proof of the consumer's
  independently fetched state or what it applied.
  `Account::cursor_continuity_lost` (default `false`; Graph answers it for a
  public-folder cursor whose `continuous` bit cleared) classifies a cursor
  that cannot carry a proof. The verdict is made by the account that admitted
  the cursor (the drive that published it, with its own handle, and the
  establishment, fusion or attach that installed it) and is part of the
  registry entry (`RegisteredCursor::continuity_lost`), so it travels with
  the entry through a cutover's overlay of the live cursor, a rechain and
  every whole-entry check. A drive install of a lost entry drops the scope's
  certificates in the same registry cut, and `record_validation` refuses on
  a lost entry whatever the provider claimed. Later live advances retain
  the loss until a fresh baseline replaces it. A rebaseline attempt whose
  rebased cursor its account classifies lost is not complete (an incomplete
  End, the demand kept), so a splice only installs an entry without the
  loss.
- **Delivery: the attempt.** Per scope demand whose scope has an installed
  entry with a lane generation and a chain, while a numbered receiver is
  live. The planner samples the continuation key (and with it the fence)
  before loading the account handle and requires it unchanged after: the
  cutover swaps the handle and bumps the generation in one critical section,
  so a handle and a key of different incarnations are never paired. The
  committed topology is the registry under that generation. The handle's
  `rebaseline_domain` classifies the installed cursor; a refusal publishes
  `EngineNotice::RebaselineUnsupported` once per demand and retries rarely,
  the demand kept. `Rebaseline::Begin` goes to every live numbered receiver
  and the observer ring with a forced advisory permit; the numbered receivers
  it reached are the attempt's cohort. The provider's `rebaseline_stream`
  pages follow as checkpoint-free batches led by `Rebaseline::Entries {
  demand, attempt }`, through ordinary reservations, enqueued to the cohort
  only. Begin and every page are published in the registry cut that rechecks
  the key and the domain (`CursorRegistry::with_continuation`, registry then
  delivery then coverage), so a view change voids the attempt rather than
  letting it speak for a view it did not walk. Complete means every page and
  the completion report `Complete`, the completion's domain the full scope,
  `Exhausted`, the selection identity the installed cursor's, no inventory
  warning, and a rebased `Checkpoint::Change` taken without crossing a
  barrier.
- **The End** is the writer's splice (above), to the cohort members still
  live, carrying the rebased checkpoint and a change-publication `AckToken`
  whose receipt also names the demand and attempt (codec version 8).
  Observers and receivers that missed Begin get no complete End.
  An attempt that cannot complete sends a tokenless incomplete End to its
  cohort and backs off (2 s doubling to 5 min) under a fresh attempt id.
  That holds however it ends, a panic or a cancellation included: an
  `AttemptGuard` armed before the Begin sends it on drop, then releases the
  gate, then the activity guard. Exactly one End follows a Begin that went
  out: which one is decided under the delivery and coverage locks
  (`PendingCoverage::with_rebaseline_unit`), so the writer's complete End is
  refused once the incomplete one went out and the incomplete one once the
  complete End reached a receiver; a complete End that reached nobody leaves
  the incomplete one owed. A reset reopens the gate but does not cancel the
  owed End. A completing End keeps the gate closed until the writer has
  installed R, whatever became of the attempt. A detach closes delivery
  before it stops the worker, so a detached attempt sends no End. While
  a delivered End's cohort is live, no new attempt starts for that demand.
  One settleable End per scope demand: a newer one retires the older token.
- **Settlement through `SyncEngine::ack`.** The End's acknowledgement settles
  only against the issuance this incarnation recorded for that exact token,
  while the demand id is still outstanding and the key and domain still hold;
  otherwise `AckOutcome::RebaselineStale` (a replayed receipt after a restart
  always is, and the scope is swept again; its row R is still made durable).
  Durability: the acknowledgement first writes row R through the ordinary
  change acknowledgement; the stored row must be on the End's chain at or
  deeper than its position, else `RebaselinePending`, retried
  level-triggered (a failed ledger write too). Settling is one ledger write: the
  scope demand, the child's anchor (pinned in memory), and the account demand
  if every proof now holds. A cutover's Topology marker abandons every open
  attempt.
- **The account demand is re-evaluated** at a topology acknowledgement, an End
  settlement, and on every certificate and worker tick while it is
  outstanding (`ReevaluateRebaseline`, level-triggered). It clears only with
  no topology transition open, a `Reconciled` verdict remembered (after its
  write landed) for this demand and the installed evidence, complete
  discovery, and every discovered child repaired on a continuation whose
  current certificate carries the anchor its sweep was pinned to. A repaired
  child with no pin in this incarnation (repaired before a restart), whose
  installed anchor moved, or whose installed entry lost continuity is
  reopened once, reason `UnprovenContinuation`, and swept again. A folder
  that cannot be repaired (a Graph public folder over its item cap) keeps
  that scope demand owed and retried: visible, not held with nothing
  scheduled. The clear's proof is read at one registry cut
  (`Writer::parent_settles`), before the ledger write that records it: the
  certificates current at that cut proved provider reconciliation coverage
  through their own frontiers. A loss a drive installs while the write is in
  flight lands after the clear, exactly as one installed just after the
  write would.
  Once the account demand clears, a later loss starts its own scope repair.
  An Outlook user expects deleted mail to disappear even if the account
  sweep has already finished.

Consumer contract. Between a Begin and its End nothing else publishes data
into the domain (the lease and the gate exclude it). The attempt's tagged
entries and removals are staged under the attempt, not applied. At a
complete End, apply the stage, delete the domain's edges the stage does not
hold, commit with the End's checkpoint, then acknowledge the End's token. An
incomplete End, a Topology marker from a cutover, the end of the stream (a
detach), or a restart discards the stage. A hydration result never creates an object or edge, and one for a
domain object from a request issued before an applied complete End is
discarded and re-requested.

### Live delivery gaps

Live change data no committing consumer can hold any more, while the scope's
installed cursor and a later acknowledgement step past it, is a LIVE DELIVERY
GAP (`cursor/delivery_gap.rs`). Two doors: a numbered receiver departs holding
live data it never committed and every receiver still live subscribed after
that data was sent; or a live batch carrying changes is sent while no numbered
receiver is live. A user who deleted a message elsewhere expects it gone, so
the gap becomes a scope rebaseline demand, reason `DeliveryGap`, and the sweep
above shows the consumer what it missed (its complete End deletes every edge
the enumeration lacks).

- **Exposure.** Every admitted live-drive send (poll or push,
  `DeliveryAdmission::publish_live_if_fence`) is recorded under the delivery
  lock with the receiver count at the send and its certifier: the number of
  the first change publication of the scope at or after it. Fusion is not:
  its pages stay under the establishment window. A checkpoint-only `Done`
  adds nothing but certifies the data before it. Bounded per scope: past the
  cap the two oldest entries fold into one (older readers, later certifier),
  which can only cost a spurious sweep.
- **Certification** is judged when the consumer submits an acknowledgement
  (`WriterHandle::ack`), as the establishment window is: a change publication
  of this ledger numbered `n` certifies the scope's exposure through `n`,
  because an acknowledgement certifies the shared consumer store holds the
  prefix through it. That is a dependency on the contract, not a check: an
  acknowledgement of a later position while the receiver holding earlier data
  has not committed it erases the evidence before the departure can see it.
  A complete rebaseline End, when minted, certifies every live send before it
  (the attempt's lease kept live sends out of it).
- **Gaps** are raised at a departure (front exposure beyond every live
  receiver) and at a readerless send of changes. A departure during detach
  teardown raises none, for the same reason the departure sweep is inert then
  (see "Completion integrity across consumer replacement" in
  [backfill.md](backfill.md)). Exposure and gaps survive scope and account fences: a fence revokes a
  producer's authority, it does not relieve the obligation to the consumer.
  A readiness retry for a missing or moving continuation backs off from two
  seconds to five minutes. A new demand id or installed continuation clears
  that delay when observed, so a restored folder can catch up promptly.
- **Durability.** A change row written by an acknowledgement while its scope
  has a pending gap carries the demand in the same store operation, so no row
  past a gap is durable without its repair. The repair worker also wakes on
  every gap and has the writer record pending gaps (`reevaluate_rebaseline`
  records them first, even with no account demand); detach records the rest
  on the writer's budget. An outstanding scope demand whose sweep has not
  issued a complete End absorbs the gap; one whose End is issued is replaced
  under a fresh id (that End's enumeration may predate the lost data). While
  a replacement being staged owns the scope's demand, nothing can be made
  durable (its abort would take it back), so a change row of that scope is
  withheld, `CompletionRefusal::DeliveryGapPending`, until the cutover or
  abort. The account demand does not clear while any gap is pending
  (`Writer::parent_settles`, read after its registry cut), except a gap an
  absence proof retires.
- **Absence proofs.** Exposure entries carry a monotonic sequence and a gap
  the newest sequence it covers. When a verdict lands on a marker whose
  cut stamped a scope absent, the exposure and any gap of that scope covering
  only data before the stamp are retired
  (`PendingCoverage::absence_proved`): the consumer committed the removal,
  so nothing there is owed. Data at or past the stamp still holds. The
  account demand's clear ignores gaps its own verdict's landing retires.
  Pinned by `an_absence_proof_retires_only_what_preceded_its_stamp` and
  `an_empty_discovery_does_not_settle_over_an_unrecorded_gap`.

- **Attachment epoch.** Before a poll or push drive sends its first batch
  carrying live changes for a scope, the writer persists that scope's exposure
  marker. Later batches and drives reuse it for the attachment, including
  across cursor resets and reattach cutovers. A refused write holds back the
  batch and its cursor advance. On clean detach the writer drops markers for
  scopes with neither uncertified live data nor an unrecorded gap after
  delivery closes and queued acknowledgements drain. The next attachment
  atomically replaces remaining markers with fresh `DeliveryGap` demands
  before resuming scopes or processing saved acknowledgements. A crash can
  trigger an extra scope sweep even if consumers committed all its batches.
  This favors replay over leaving an externally deleted message visible
  because a snapshot-diff provider has no deletion left to report.

A demand for a scope with no installed cursor waits until the scope returns or a topology absence
proof retires it, which needs an account demand to supply the destructive
marker; a standalone gap for a deleted scope, or a quarantined folder's gap,
keeps waiting.

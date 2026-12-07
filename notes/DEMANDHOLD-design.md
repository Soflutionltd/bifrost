# DEMANDHOLD: an in-place topology cut after a provider deletion

Closes the `notes/todo.md` entry "A provider-deleted folder holds the account
rebaseline demand until the next cutover", and the deleted-folder case of "A
DeliveryGap demand for a scope with no installed cursor waits for ever" only
where an account demand supplies the destructive marker. The standalone
deleted-folder gap (no account demand) stays owed by ruling 4, and a
quarantined folder's gap stays a wait.

## Settled rulings (spar 01a251b5-1f29-7451-a3de-3b1cf6b825c2)

1. A provider deletion is NOT, on its own, proof the writer may resolve the
   deleted scope's child or gap demand. A lifecycle `Deleted` retires cursors
   and purges lanes but delivers no removal to the numbered projection, so a
   consumer that acknowledged `Reconciled` on evidence listing B may still
   hold B. Dropping B's demands in the writer (deletion reset or ingress
   retirement) and clearing the parent would clear it over that consumer.
   Rejected along with it: an in-memory "deleted under this evidence" set and
   a persisted resolved-absent set (the evidence it would qualify is never
   persisted; a restart rediscovers).
2. The consumer-committed removal that already exists is a destructive
   Topology marker on evidence that makes B `Absent`, acknowledged through
   `ack_topology` / `apply_topology_ack`. Any verdict, `Unresolved` included,
   certifies the consumer committed the removals the marker authorized. The
   fix is therefore a fresh discovery and a new marker on the SAME
   incarnation, triggered by the deletion: a topology cut, not just an
   `install_topology` call.
3. The parent clear is the writer's one decision (`Writer::parent_settles`).
   `apply_topology_ack` resolves children only. LANDED in the first link:
   before it, the ledger also cleared the parent there, vacuously on evidence
   listing no scope, past the pending-gap check.
4. A standalone `DeliveryGap` demand for a deleted scope with no account
   demand stays owed: no marker exists to commit the removal. Documented limit.

## What the cut must do (link 2)

- Trigger: `supervisor::handle_deletion`, under the reopen lock, after the
  purge, when an account demand is outstanding and the installed evidence
  lists the scope or the ledger holds a scope demand for it. The intent is
  retained independently of the supervisor request's delivery (a marked
  ingress deletion's request can be dropped in the existing cancellation
  window). It stays owed until the deletion's ambiguity resolves: a fresh
  authoritative absence, or a confirmed presence handed to an establishment
  obligation. A successful read that leaves B `Unknown` does not discharge
  it. The commit rechecks the account demand, incarnation, open topology
  transition and the deletion revisions. A failed or timed-out
  `discover_topology_from` (bounded by `close_wait`) retries after
  `CAPACITY_RECHECK`; a deletion revision that advances during the read
  leaves it dirty even if that deletion's own request never arrives.
- A read that still lists B (stale, or a provider whose topology comes from
  the installed registry, e.g. JMAP `discover.rs`) does not resolve B: keep
  the obligation with backoff, or resolve through a fresh provider read and
  establishment when B is really present.
- Fence at the cut: every scope the new evidence makes authoritatively
  `Absent` that still has a live cursor or an establishment in flight loses
  publication and establishment authority in the same registry/delivery
  critical section that emits the marker (the cutover's shape in
  `reattach/transaction.rs`). `Unknown` omissions are not fenced.
- Sweeps straddling the cut: an attempt open at the cut (Begin before the
  marker, End not yet delivered) is invalidated, since the consumer discards
  its stage at the marker; its End must not splice or be held
  acknowledgeable. An End delivered before the marker is not touched: the
  consumer may already have committed it.
- Return rule: after a marker makes B absent, a later `Created` puts B's
  renewed presence on the numbered stream (a marker listing it) before any of
  B's data, since the consumer ignores edges into a key a marker made absent
  until a later marker lists it, even after the parent cleared.
- Newly listed cursorless scopes get retryable establishment after the
  marker (pending-deletion, epoch, ownership and capacity checks; a pending
  deletion owes a revalidation instead); never a blanket establish that
  would undo a quarantine.
- Only if the cut also publishes an updated `ViewState.topology`: give it
  its own revision, since `TopologyRevision::successor` also advances the
  incarnation stamp attributed push reads. A cut that refreshes only the
  numbered projection's evidence needs no revision change.
- Gaps: the accepted acknowledgement of the cut's marker resolves, for EVERY
  scope whose removal it proves (B, and any D the same read proves absent),
  the durable `DeliveryGap` demand (already, through the absence rule) AND
  the pre-cut exposure and pending gap in `cursor::delivery_gap`, staged
  against the same absence proof and retired once the write lands. Newer
  gaps survive; `Unknown` scopes stay owed.
- Regression test owed by the link (the first link pinned only the ledger
  split): an accepted `Reconciled` acknowledgement on complete empty
  evidence with an unrecorded delivery gap answers `account_settled: false`
  and leaves the stored parent owed.

## Link 2 first attempt: stopped before editing (spar 01a251de-edc1-75c0-b3ad-d44dd2a01485)

Shape chosen and not contested: a TARGETED cut (S3), no registry
generation bump (that would stale every continuation certificate and every
End delivered before the marker, which the cut must not touch), no account
swap, no ViewState.topology change. Rejected: a full reattach, and a
cutover-shaped `replace_topology_committing` over a copy of the live
registry (both bump the generation). Under the registry write lock: retire
(`delete_locked`) each authoritatively Absent scope that still holds a
cursor, after bumping its lifecycle epoch; raise its fence; void every OPEN
non-completing rebaseline terminal (both Ends then refused; a completing
terminal is an End that reached a receiver before the marker, left alone);
install the new evidence. Verified: voiding the terminal stops the splice
(`deliver_rebaseline_end` sends inside `splice_rebaseline`, which installs R
only if the send succeeds).

Why it stopped: the cut needs `crates/sync/src/delivery/` (owned by OBSTOPO
at the time). Findings the spar established, each checked against code:

1. Terminal voiding, the marker enqueue and the cut's absence set (with the
   delivery-gap stamps) must be ONE delivery critical section: a new
   `ChangeDelivery` door beside `install_topology`. Binding stamps by reading
   `topology_evidence()` back after the install leaves a window where an ack
   is accepted without them, and the tokenless incomplete End goes through
   delivery outside any registry cut.
2. `ChangeDelivery::admit_rebaseline_page` checks fence and lineage but not
   that the attempt's terminal is still open: a straddling attempt on a
   SURVIVING scope can send tagged pages after the marker. Page admission
   must check the attempt's open terminal under the delivery lock.
3. Discharge is not the marker send. Keep the per-scope intent until an
   absence ack has LANDED for it, or a positive return was handed to a fresh
   establishment. A later install (another cut, a cutover) stales the first
   marker's ack and would otherwise strand B's child for good.
4. Publication bar for the return rule: from the marker that makes B Absent
   until a marker POSITIVELY binds B again (an intervening `Unknown` read
   does not lift it, the consumer still ignores B's edges). Enforce it at
   establishment admission on every path that publishes establishment
   inventory, not only `ScopeCreated`: `revalidate_discovery`, parked repairs
   (`establish_obligation`), deferred inventory (`engine/attach.rs` deferred
   walks). A check at cursor insertion is too late. Unclassified scopes in
   `discover_topology_from`'s positive list carry no binding and do not lift
   it.
5. A scope D the cut proves Absent without a lifecycle deletion must have
   BOTH durable lanes revoked (deletion purge, not `reset_scope_for_disable`,
   which keeps backfill state and its completion marker) before a return is
   admitted, or a returning D skips its fresh walk after the consumer removed
   its projection.
6. In-memory gap cleanup at the accepted ack is driven by the marker's own
   stamped absence set, not by `apply_topology_ack`'s `outcome.absent`
   (which lists only ledger children and repaired entries: a D with exposure
   or a pending unrecorded gap and no ledger entry is missed and keeps
   holding the parent).
7. Trigger: record the deletion revision as dirty AT INGRESS (the mark) and
   judge eligibility (account demand, evidence binding, scope demand) when
   the listener runs, so the intent survives a dropped request. The final
   revision / pending check must be ordered against ingress `mark` for every
   scope whose admission changes (newly listed and incidental absences too),
   since the reopen lock does not serialize the lifecycle reader.
8. Provider prerequisite: JMAP `discover_topology` (`crates/jmap/src/sync/
   discover.rs::topology`) reads the frozen session registry, so a repeat on
   the same incarnation cannot show an absence and its Present is no
   evidence. The cut there needs a provider read that refreshes (or JMAP keeps
   the documented wait until cutover). Check whether JMAP folder deletions
   are scope deletions at all before building anything for it.

Gaps design kept: exposure entries get a monotonic sequence, a pending gap
remembers the newest sequence it covers, the cut stamps each Absent scope
with the next sequence; at the landed ack, exposure and gaps covering only
pre-stamp data are dropped and `parent_settles` ignores them in the staged
evaluation. Newer gaps survive.

## Link plan

1. DONE (this implementer): ruling 3, ledger and writer, with a ledger test.
2. Topology cut on a live incarnation (large; needs `engine/reattach/`,
   `delivery/mod.rs` and `delivery/topology.rs` (findings 1-2 above), the
   supervisor and `multiplexer/deletions.rs`, the establishment doors in
   `engine/attach.rs` and `engine/recovery/`, the writer, `cursor/coverage.rs`
   and `cursor/delivery_gap.rs`, `cursor/mod.rs` for the registry cut door):
   an Opus implementer under spar once `delivery/` is free, continuing spar
   01a251de-edc1-75c0-b3ad-d44dd2a01485 if still warm. First attempt stopped
   uncommitted with no code edits.
3. Green agent: full gate, `reference/sync.md` ("Topology markers", "Live
   delivery gaps" limit text), close the todo entries, delete this document,
   commit.

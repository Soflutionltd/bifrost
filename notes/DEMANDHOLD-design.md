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

## Link plan

1. DONE (this implementer): ruling 3, ledger and writer, with a ledger test.
2. Topology cut on a live incarnation (large; needs `engine/reattach/`, the
   delivery topology state, supervisor, writer, coverage gaps): an Opus
   implementer under spar once `engine/reattach/` is free.
3. Green agent: full gate, `reference/sync.md` ("Topology markers", "Live
   delivery gaps" limit text), close the todo entries, delete this document,
   commit.

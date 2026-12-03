# IMAP UIDNOTSTICKY folders: design chain

Status: links 0 and 1 built, plus the admission guard (below); the access
model is settled (retained selection) but unbuilt. Link 2a is the first
unbuilt link.
Owner of the item: BUG-048 in
`notes/bugs.md`.

## Problem

A mailbox the server marks UIDNOTSTICKY (RFC 4315 Section 3) gets a different
UIDVALIDITY on each selection. Bifrost object ids encode `(folder,
uidvalidity, uid)`, and `select_folder` always sends a fresh SELECT/EXAMINE, so:

- Every changes poll fails `UidValidityChanged` -> `CursorInvalid`, published
  to consumers as `SyncEvent::Terminated`, and `RestartScope` re-runs
  inventory. The restart succeeds, so no retry budget is spent: the folder
  re-inventories once per poll interval.
- That cycle does not retire the old generation. `reset_scope_for_restart`
  clears cursor rows only, and IMAP inventory emits no removals for ids it did
  not enumerate. Example: generation G holds A, generation H is empty; nothing
  tells the consumer A is gone.
- Hydration (`get.rs`, `message.rs`, `parts.rs`) and mutation (`mutate.rs`)
  compare the id's UIDVALIDITY against their own fresh selection, so on a
  server that rotates per selection no message in the folder can be read or
  changed. Pooled connection affinity does not help: the pool picks a
  connection but the SELECT is still issued.
- Refusing the folder (as `ImapPoller` does) is ruled out for the account
  path: hiding a folder's mail removes a capability.

Link 0 (landed with this document): the SELECT consumer now recognizes the
RFC-prescribed `* NO [UIDNOTSTICKY]` form. Before it only the OK form set
`uid_not_sticky`, so on a conforming server the flag was never seen - the
poller did not refuse, and inventory used bounded UID bands and advertised UID
partitions for the folder. With the flag recognized, inventory takes its
existing unbounded walk and partition planning stays `Full`.

Admission guard (landed 2026-12-03): `admits_earlier_handle` in
`crates/imap/src/account/mod.rs` refuses any caller-held id on a selection that
reports UIDNOTSTICKY, even at equal UIDVALIDITY, in batch and single-message
hydration, the raw read, mutation preflight and `draft_send` (which had no
generation check at all). Source evidence for the equal-value case: UW IMAP's
Tenex driver is `DR_NOSTICKY` and takes UIDVALIDITY from `time(0)` at each
`mail_open`, so two selections in one second reuse the value over a renumbered
mailbox. This closes wrong-message reads and writes while the new selection
reports UIDNOTSTICKY (a server that drops the marker and reuses the value is
still admitted); it does not make the folder usable. Still trusting equality alone: changes (`changes.rs`, a
collision can yield a bogus delta) and search resume (`search.rs`, UID floor).

## Rejected shapes

- **Session pinning** (route every op on a not-sticky folder to one pooled
  session, trusting RFC 3501 2.3.1.1's "UIDs MUST NOT change during the
  session"). RFC 4315 Section 3 and RFC 9051 Section 7.1 bind the UIDVALIDITY
  change to each selection, so reselecting on the pinned session still
  invalidates handles; Tenex does exactly that. Sparred and rejected
  2026-12-03.

- **Recurring inventory alone** (a new `CursorEstablishment` variant plus
  engine scheduling of repeated authoritative inventory). Removes the
  per-poll `Terminated`, but ships a cross-crate contract that still leaves
  the folder unreadable, and it may be the wrong scheduling contract: a
  retained-selection model (below) would want repeated enumeration within one
  generation, and a fresh authoritative inventory per poll destroys exactly
  the context being retained.
- **IMAP-local generation roll** (changes treats the UIDVALIDITY change as
  expected and emits Removed for every known old id plus Added for every new
  UID). Same unreadable-folder hole; its removals are only as complete as the
  cursor's baseline (legacy incomplete QRESYNC baselines exist); and retiring
  a generation before the new enumeration succeeds needs a partial-failure
  contract.
- **Identity bridge by Message-ID** (resolve a stale id with `UID SEARCH
  HEADER Message-ID`). Unsound: if A (Message-ID M) disappears and B carrying
  M arrives, the single new match is B, and a queued delete of A deletes B.
  Messages may lack a Message-ID or share one; SEARCH HEADER is substring
  matching; resolving on one selection and acting after another reintroduces
  the defect; after an uncertain COPY or move a single remaining match cannot
  say whether replay is safe. Uniqueness in the new generation does not prove
  continuity from the old one.

## Link plan

1. **Stickiness observation in the folder registry. Built (small).**
   The registry records unobserved / sticky-as-of-last-selection / not-sticky
   explicitly, separately from its optional partition ceiling. Successful
   selections publish both under one lock. Attempts are numbered on the held
   registry entry before awaiting SELECT/EXAMINE; an older completion cannot
   overwrite a newer successful observation. The same entry is retained across
   the await, so deletion/recreation cannot transfer observations to a new entry.
   Partition planning and live redemption checks retain their existing policy.
   Hermetic tests pin all three states, missing ceilings, both transitions and
   reversed completion order in both directions. No implementation work remains.
   Both new tests were ablated (not-sticky folded into unobserved, and the
   ordering guard removed) and each ablation fails them.
2a. **Engine generation retirement (general, not not-sticky-specific).** A
   sticky folder going from UIDVALIDITY G holding A to H empty has the same
   hole: `reset_scope_for_restart` deletes cursors, inventory emits no
   removal for A. Needs an explicit identity-replacement signal that works
   when H is empty and fences late G pages, hydration results and acks.
   `RestartScope` alone is too broad a trigger (a cursor can need repair while
   identities survive). The generation is opaque to the engine, so this does
   not depend on 2b and lands first.
2b. **Retained-selection owner (settled shape, unbuilt).** Behind the
   `Account`: a budgeted set of held selections (SELECT read-write where
   granted), each owning a non-reused client generation carried in the ids and
   cursors it publishes; eviction, disconnect or deselection is expiry.
   Command leases are released between commands so an inventory producer
   cannot deadlock against a consumer hydrating through the same selection.
   Push (IDLE/NOTIFY) stays on its own session as a wake-up source and never
   feeds identity. Pool paths that retire or UNSELECT a member (push
   reservation, shared-budget reclaim, DELETE/RENAME) must expire the
   generation.
2c. **Route every lane through it**: inventory, changes (selected-state
   deltas inside the held selection), backfill, hydration, raw read,
   mutation (first dispatch, retry and read-back on one generation), search
   resume, native thread resolution. Activation is atomic per folder:
   publishing ids from a retained selection while any lane still opens a fresh
   one strands them. APPENDUID/COPYUID on such a folder name no usable
   destination id; draft create keeps succeeding without identity.
   Questions it must still answer:
   - Pool pressure: more not-sticky folders than sessions starves others if
     each holds a selection; eviction expires handles, so the model must say
     how a user reads an expired item and how queued mutations settle.
   - EXAMINE-then-SELECT for a mutation is itself a reselection; hold the
     selection read-write where mutation is expected, or handle the switch.
   - Routing: the selection outlives the inventory future, so ownership lives
     behind the `Account` interface, not inside one stream.
   - Generation retirement: who emits removals for the old generation, and
     generation fencing across fusion, backfill (which selects on its own),
     hydration results and acks so a late old-generation page cannot
     resurrect retired objects.
   - Mutation campaigns: stale-generation failures become `BlockedByEngine`
     and a scope restart does not translate campaign ids; read-back and retry
     need the same treatment as first dispatch.
   This link may itself need engine/types changes. Remaining size: large.
3. **Engine/types scheduling contract**, only if 2c proves selected-state
   sync needs one beyond 2a. Repeated enumeration inside a live selection is
   allowed; a fresh authoritative inventory per poll is not the shape.

## Link 1 implementation decisions

- Order means attempt admission order on each registry entry, not wall-clock
  completion or UIDVALIDITY magnitude. Different pooled sessions have no shared
  server clock, and an epoch is an identity rather than a sortable version.
  A failed or cancelled newer attempt publishes nothing; the last successful
  observation remains usable. Numbering and publishing are short lock operations
  with no lock held over I/O.
- A successful selection without UIDNOTSTICKY records sticky even if UIDNEXT
  or UIDVALIDITY is absent; its partition hint remains absent. Stickiness is
  the server's selection observation, whereas a usable ceiling requires both
  numbers. Sticky promises no epoch continuity, and every partition redemption
  still validates its live epoch.
- The account retains the entry it numbered through completion rather than
  looking up the folder name again. A concurrently recreated folder starts
  unobserved; applying the old folder's result would violate that boundary.

## Product decision (yardstick)

What a user sees on opening a message whose handle expired: an enterprise
Outlook user who opens a message that moved out from under them sees the
cached copy if one is held, and otherwise a "no longer available" item while
the folder refreshes, never a different message and never a password prompt.
So an expired handle yields the stale-generation result (`CursorInvalid`,
`RestartScope`, which already triggers the immediate folder refresh
`reference/sync.md` describes for direct reads), and a queued mutation on it
fails rather than being rebound by guess. The admission guard delivers only
the error part: no cached-body fallback exists, and the refresh is the
engine supervisor's best-effort reaction to `RestartScope` on direct calls,
not a guarantee. 2b/2c must keep the error and own the rest. Record at the
code when 2b lands.

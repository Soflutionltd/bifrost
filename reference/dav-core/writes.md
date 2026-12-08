# DAV write outcomes

This page covers what a DAV write's answer proves: the PUT, DELETE and MOVE
outcome rules, including 207 bodies, the relocation sequence both dialects
use to move a resource between collections, which targets a reconciliation
names, and how entity tags become preconditions. Replay declarations and
attempt evidence are on [dispatch.md](dispatch.md#replay-and-attempt-evidence).

## Validators and preconditions

One `EntityTag` parser does DAV tag normalization and weak-tag recognition.
`PutCondition::IfMatch` carries a privately constructed `StrongTag`, so a
weak validator cannot become an `If-Match` header: `If-Match` requires strong
comparison (RFC 7232). `PutCondition::from_tag` consumes the classified
account validator. Conditional writes check protocol and object type before
admitting a `ServerVersion` as a precondition, and a token without a weak
marker still needs syntax validation.

The write rules per validator source:

| Validator | Sent | On a stale or missing target |
|---|---|---|
| Caller's strong `expected_version` | `If-Match: tag` | 412 is `ConcurrencyConflict` |
| Caller's weak tag or other token kind | refused `Unsupported` before I/O | |
| No caller version, fresh read strong | `If-Match: tag` from the read | 412 is `ConcurrencyConflict` |
| No caller version, fresh read weak or absent | `If-Match: *` (`PutCondition::IfExists`) | deleted since the read is `NotFound` |

With a caller version the fresh read supplies content only. A weak-only
server still accepts edits, because an enterprise user must be able to save,
with the accepted loss of lost-update protection; `If-Match: *` still stops
an edit from recreating a resource deleted since it was read (a 412 with no
possibly committed earlier attempt reads as `NotFound`). A consumer needing
the guarantee on such a server needs an application-level revision check.
Weak tags keep their `W/` marker for snapshot comparison, and persisted
snapshots keep the original tag bytes.

`DavCollectionClient<D>` returns response ETags from PUT and unconditional
DELETE; CardDAV keeps the validator and CalDAV's delete wrapper discards it.

Updates and conditional deletes never skip an absent target
(`AccountOperation::skips_absent_target` is false for `EventUpdate`,
`EventDelete`, `ContactUpdate` and `ContactDelete`): an Outlook user needs to
know an edit was not applied.

## Completion

PUT, DELETE and MOVE count as done only on 200, 201, 204, or a 207 that
confirms completion. A 202 only acknowledges receipt. It and any other
2xx require `Reconcile(CheckTarget)` for the write target. Relocation
confirms the fallback copy before source cleanup and confirms a direct MOVE
before any follow-up edit. The item stays in its original collection while
the fallback copy is pending.

## PUT

A PUT answered 207 is read as a body:

- **Confirmed**: a complete document with one member and a response-level
  200, 201 or 204.
- **Refused**: a final member refusal supplies the error status, if the
  attempt history rules out an earlier commit.
- **Reconcile**: several members, an unreadable outcome, or a refusal after a
  possible commit.

Read the target back before retrying, so an uncertain create or scheduling
update cannot trigger another write blindly.

## DELETE

Only unconditional DELETE is replayable, and for it a gone target is a
success. A drop before the server saw the request replays and deletes; a
drop after it deleted replays to a 404 that reads as done; neither costs a
probe. Declaring it unreplayable instead would send every drop to the consumer
as `Reconcile(CheckTarget)`. `DavDispatch::delete_resource` and the
relocation cleanup absorb a conclusive 404 or 410
(`delete_target_already_gone`) as their end state.

`collection::DeleteOutcome` keeps the "never existed" signal for the account
doors by reading the request's attempt evidence:

- **Prior absence**: a 404 or 410 with no earlier attempt that may have
  committed (net's ledger rule, so a 401 before it proves nothing landed)
  returns item `NotFound`, the shared absent-target policy.
- **Deleted**: after such an attempt, the target is gone and this delete may
  be why, so the door reports success. That serves the enterprise user who
  deleted the item and expects it gone, and accepts one residual: an item
  already absent before a lost-response attempt also reports deleted (for an
  event, with no cancellation sent).

A consumer-level retry is a new request with no history, so its 404 is
`NotFound`. A conditional delete validates a strong caller tag before I/O,
sends `If-Match` without fetching, maps 412 to `ConcurrencyConflict` and
reports a missing resource as an error. Called with no version, the
conditional door is an ordinary unconditional DELETE under the rules above.

A DELETE answered 207, conditional deletes and relocation cleanup included,
is read as a body. Success requires a complete document with at least one
member and a completion status for each. A readable member refusal supplies
the error status when the attempt history confirms it. An unreadable outcome,
a member 404 or 410, or a refusal after a possibly committed attempt requires
`Reconcile(CheckTarget)`, so a user can tell a confirmed deletion from an item
the server may have left in place. For an inconclusive 2xx, including a
202, the error scope names the effective DELETE URL.

A redirect can leave removal possible at an earlier URL. A final completion
or absence settles only that hop, so distinct earlier targets require
reconciliation. The user can check each candidate before treating the item
as gone. Equivalent DAV URLs identify one target.

## MOVE

`move_resource` sends `Overwrite: F`, so a collision refuses rather than
destroying another resource, and its `Destination` is gated and rebased as
[dispatch.md](dispatch.md#redirects) describes, so a consumer-supplied
collection id cannot steer a write past the gate.

| Answer | Outcome |
|---|---|
| 200, 201, 204 | moved |
| 202 or another 2xx | inconclusive: reconcile ([completion](#completion)) |
| 405, 501, with every earlier attempt known to have refused | MOVE unsupported: relocation may fall back |
| 412 | `ConcurrencyConflict` (destination occupied, or the source no longer matches `If-Match`; the answer does not say which) |
| 502 | destination refused, a real error |
| 207 | read by members, below |

A 207 (RFC 4918 section 9.9.4) is read by each member's response-level
`<status>` only, never a propstat's. A member must be a direct child of the
root with an href and exactly one response-level status; any member that is
not voids every verdict in the body. The href is required but not matched
against source or destination.

- **Moved**: the whole document parses, ends at its root, names at least one
  member, and every member's status is 200, 201 or 204.
- **Refused**: a well-shaped member with a readable 300 to 599 status is that
  member's refusal, classified by its own status, even before a malformed
  tail. If an earlier redirect hop may have committed, the refusal speaks for
  the last hop only.
- **Unknown**: anything else (truncated or malformed XML, no member, an
  unreadable, duplicated, 1xx or non-completion status such as 202, a nested
  response). It is `Protocol(PartialResponse)` with an acknowledged attempt
  and the idempotency override false, deriving `Reconcile(CheckTarget)` like a
  MOVE dropped mid-flight.

## Reconciliation targets

A `Reconcile(CheckTarget)` names the resources to check, because a user needs
the actual candidate URLs to look for a duplicate or an edit to another
resource before retrying. The rules for create PUT, conditional update PUT
and MOVE:

- The error scope (`ErrorScope::Event` or `ErrorScope::Contact`) names the
  final candidate when that hop may have committed: the effective PUT target,
  or the recorded `Destination` of a MOVE hop.
- When several distinct targets are possible, the partial-commit record
  lists them as typed destination targets (create destinations, update
  subjects, MOVE destinations).
- A completed final hop still requires reconciliation when an earlier hop
  may have written to a different resource.
- A final refusal excludes its target unless an earlier hop also used it.
- Equivalent URL spellings count as one resource.

A standalone create keeps the dispatcher's scope and uses the locally minted
URL when the error has none. Read back every candidate: an empty source can
also mean another client deleted the item.

## Relocation

`DavCollectionAccount::relocate` moves a resource to another collection with
the resource's own file name at the destination, and returns typed progress
(`Before`, `MovedThenPut`, `CopiedThenDelete`). Content follows a MOVE, and a
cleanup deletes the source, only over the exact body the caller read
(`RelocationSource`). A versioned relocation (caller `expected_version`) is
refused before I/O with `UnsupportedReason::ConditionalRelocation`, because
the fallback cannot keep the guard across several writes.

### MOVE first

MOVE is the atomic form and is tried first. With edits, it carries `If-Match`
on the fetch's strong validator, an early refusal on servers that evaluate it
(RFC 4918 applies it to the source). After the MOVE the destination is read
back, and the edits are written only when that body is byte-identical to the
fetched one, with `If-Match` on the read-back's own validator at the URL that
served it (`If-Match: *` if that validator is weak or absent). Byte identity
rather than tag equality, because two URLs may number revisions independently.

A differing body is `ConcurrencyConflict` with the committed `Moved` step: the
item moved, the edits were not saved, and a refresh shows the other client's
change. A destination deleted elsewhere is `NotFound` from the read-back. A
failed read-back keeps its own classification, so a dropped GET reports the
`Updated` primary as uncertain although no PUT was sent, which is the safe
direction. A server that serves a moved resource with different bytes fails
every move with edits this way, which is the loud direction.

A move-only patch is one unconditional MOVE beyond the fetch and writes no
content: carrying a concurrent edit along still does what the user asked, and
no partial-failure verdict can attach to a leg that was never needed.

### Copy then delete

A conclusive MOVE refusal (405 or 501, above) falls back to PUT-to-new with
`If-None-Match`, then DELETE-from-old. Only a conclusive refusal may start
it, because an earlier destination may already hold the item. The order is
the recoverable one: a failed copy leaves the item where it was, a failed
delete leaves it readable in two places. A move-only patch copies the body as
fetched, not a re-serialization.

An uncertain copy puts the effective PUT destination in the error scope and
records the other candidates from the redirect chain, a successful final PUT
after a possibly written earlier hop included; cleanup waits so the user can
check for a second copy. After a confirmed copy the source is read again:

- **Gone**: the cleanup's end state.
- **Changed** since the fetch: kept and reported as `ConcurrencyConflict`
  with the committed `Copied` step, since deleting it would destroy the other
  client's change while the copy made the move look done.
- **Same body**: deleted with `If-Match` on that read's strong validator,
  unconditionally when it is weak or absent (the window stays open on such
  servers).

A copy deleted at the destination before the guarded source delete can still
leave neither copy, the property of any non-atomic copy-then-delete.

### Partial-commit records

The public update attaches one record, once, from the typed progress. It
protects committed `Blocking` steps without reclassifying the later error or
restating an idempotency override:

| Failure | Record |
|---|---|
| Cleanup DELETE after a copy | committed `Copied` (source and destination), `Repeatable` `Deleted` primary |
| Content PUT after a MOVE | committed `Moved` (original source, confirmed destination), `Repeatable` `Updated` primary scoped to the destination |

When the cleanup DELETE requires reconciliation, the `Deleted` primary
keeps the unresolved redirect targets from the dispatcher. The confirmed
destination stays recorded as `Copied` while the user checks the source.
A multi-target primary keeps the dispatcher's `Blocking` replay policy.

When the post-MOVE edit requires reconciliation, the effective edit subject
stays in the error scope and the `Updated` primary keeps every candidate
subject. The leaf error keeps its classification prefix, timing, hints and
evidence (`Application::from_leaf`). Retryable leaves project to
`PartialCommit` with `CheckTarget` and `ObserveOnly`; terminal,
authentication and permission leaves keep their class with the record.

The updated item's URL is returned to the caller: the effective URL of the
content PUT or the fallback's copy PUT, else the `Destination` the answered
MOVE hop carried, as rewritten across redirects. A user who moves an item can
keep working with it without waiting for sync.

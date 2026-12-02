# Public-folder mail writes over EWS: design and link plan

Transient design for a chain. It replaces the two `notes/todo.md` entries
"Graph public-folder mail writes over EWS" and "Undiscovered public-folder move
destinations". Yardstick: in an Exchange shop, Outlook lets users flag,
categorize, move and delete public-folder items where their permissions allow,
so read-only public folders are a visible gap. That recommendation needs no
owner ruling. Sparred with codex (session 01a2389c-034e-7cf2-991c-41892a3e9073).

## Why a chain

One change cannot land this correctly. The spar established, against the code:

- No EWS write operation exists. The client issues single-id reads whose
  error scan and the read-side error mapping (malformed XML is acknowledged
  `ParseFailed`, terminal) are wrong for a write verdict.
- A move changes the item's identity. `MutationSuccess::Applied` has nowhere to
  carry a replacement id, and the sync move read-back hydrates the original id,
  so an uncertain public move cannot be verified by the read-back that exists
  today.
- Discovery completeness cannot prove that a bare destination `FolderId` is not
  public: the walk prunes on `EffectiveRights.Read`, folders appear after
  attach, and `FindFolder` paging is not carried. This rules out the todo
  entry's "rediscover after a REST refusal". The REST refusal is also no safe
  trigger, because a move answered `ErrorItemNotFound` is filed `Skipped`
  before any retry could run.
- Until link 1, the EWS `FlagsOnly` observation carried only `\seen`, with an
  absent `IsRead` read as unread. That was harmless only while public items
  could never reach a write outcome.

## Shape

There are two executors under a shared admission decision. `mutate.rs` and the
typed doors partition targets into REST ids and public ids instead of refusing
the public ones. A `public_write` module owns the EWS side: `UpdateItem`,
`MoveItem` and `DeleteItem` builders and per-operation verdict parsers, routing
from the source folder's routing entry, and the mapping of each verdict onto
the existing outcome lanes. The protocol-neutral parts sit above both
executors: source and destination identity, caller preconditions, logical flag
intent, what evidence proves absence, and per-submission accounting. A single
planner emitting either a `$batch` subrequest or a SOAP body was rejected,
because the two executors share nothing below the decision.

## Links

1. **Truthful EWS flag observation.** LANDED. The parsers record flag evidence
   as `Observed` (absent, valid, malformed). `GetItem` asks for `item:Flag` and
   `item:Categories`, plus `message:IsRead` on the known-Message shape.
   `FlagsOnly` is strict through `ews_complete_flags`, and its refusals are
   stamped `Protocol::Ews`. Typed `Message` shares the token projection
   leniently, and inventory hashes raw evidence with unusable values as
   unknown. `GetItem` must answer one completed item under `Items`, with one
   identity equal to the requested id. The judge is unchanged. A native-id
   mismatch currently classifies as `ParseFailed` rather than
   `ContractViolation`; both fail the read, with no different recovery.
   Link 2 removed the dependency on the Default shape for flag read-back.
   PostItem shares EmailMessage's IsRead property in Microsoft's EWS SDK.
   The dedicated FlagsOnly GetItem requests it explicitly for posts and
   cache misses, and retains the strict missing-property refusal.

2. **EWS write verdict layer, bulk flag writes and bulk destroy.**
   - One request per id.
   - A strict verdict per operation: exactly one response message of the
     expected operation, with consistent `ResponseClass` and `ResponseCode`,
     and any returned identity validated.
   - A dispatched request whose verdict is missing or unreadable goes to
     `Uncertain` with write-specific transmission evidence. An explicit denial
     is `Failed`. Only an `ErrorItemNotFound` proven to concern the source
     takes the absence lane.
   - `ReplayPolicy::Never` on every write. Sync's read-back decides
     reassertion.
   - `MessageDisposition` is `SaveOnly`. Read writes suppress read receipts.
   - Flags: `IsRead`, `Flag` and `Categories` under the same expressibility
     rules as REST. An incremental category op stays refused in bulk, and a
     mixed op reports `FlagsPartiallyApplied`.
   - Unversioned writes omit the `ChangeKey`. Verify the `AlwaysOverwrite`
     path, and handle `ErrorChangeKeyRequiredForWriteOperations` explicitly.
   - The versioned door keeps refusing public ids until it is pinned that
     `NeverOverwrite` with the caller's `ChangeKey` enforces the guard for
     these fields, per-user read state included. When it opens, it accepts
     EWS-protocol Email validators only.
   - `HardDelete` is for `bulk_destroy` only.
   - Destroy read-back must not accept the synthetic missing-route
     `NotFound(Message)` as proof of absence.
   - A write denial must not reuse the read-side scope-revocation path and
     evict a folder the user can still read.
   - The flag judge widens here, to exactly the ops the writer admits.
   - Prerequisite inside this link: poll convergence. The complete-scan
     baseline compares observed flag state as well as the `ChangeKey`, because
     Exchange keeps per-user read state in public folders and may not advance
     the key. An old cursor with no flag baseline establishes one without
     emitting spurious `Updated`.

   Link 2 implementation: unversioned bulk flag updates and HardDelete route
   through the source folder's EWS route before REST preflight. Each submits
   one non-replayable write per id. Strict verdicts keep qualified ids as
   outcome keys. Destroy read-back treats an explicit Unsent NotFound as
   unresolved. Complete polls compare the existing inventory flag hash
   alongside ChangeKey. The mixed-class FindItem keeps its common property
   shape and hashes the read state when the server supplies it. Legacy cursors seed the extra baseline silently and
   the existing cap clears it with the other baselines.

   Decisions: a ChangeKey-required response is an acknowledged Unsupported
   failure, including the predecessor ErrorChangeKeyRequired. Repeating
   the same request cannot satisfy it, and a fetched key cannot substitute
   for a caller precondition. Empty category replacement uses
   DeleteItemField, because the desired state has no category property.
   Unrecognized or server-level SOAP faults give no per-item verdict and
   reconcile. A clear envelope-level refusal may fail but never skips.
   A reply over the response buffer ceiling also has no usable verdict.

   Verification boundary: Microsoft's ItemId documentation requires a key
   for AutoResolve, and the schema makes ItemId.ChangeKey optional. The
   AlwaysOverwrite request without a key and its explicit key-required
   refusal are pinned by the hermetic transport transcript. Live Exchange
   acceptance for the public-folder field updates and complete-scan read
   observations remains unverified. The versioned door stays closed pending
   evidence that NeverOverwrite enforces the supplied key for these fields,
   including per-user read state. The open EWS GetItem failure-correlation
   finding is tracked separately in the todo ledger.

   - [Microsoft ItemId contract](https://learn.microsoft.com/en-us/exchange/client-developer/web-service-reference/itemid)
   - [Microsoft PostItem schema](https://github.com/OfficeDev/ews-managed-api/blob/master/Core/ServiceObjects/Schemas/PostItemSchema.cs)

3. **Public folder id namespacing.** Public `FolderId`s become
   self-identifying, as public item ids already are. Classification then no
   longer depends on discovery completeness, and this dissolves the
   undiscovered-destination entry.
   - Specify the encodings of item ids, memberships and cursor scopes
     together. The item-id codec splits on the first RS today, so a tagged
     folder id inside it changes how existing ids parse.
   - Decide the cutover for persisted bare ids, queued moves and scope keys.
     Breaking them is acceptable pre-1.0. Silently reading an old public
     destination as a Graph primary folder is not.
   - A tagged destination without routing needs a route lookup or an explicit
     routing failure.

   Link 3 implementation: public containers (including parent links), folder
   memberships and poll scope keys use `public-folder\u{1e}<native EWS id>`.
   Wire requests, discovery maps and the poll payload retain the native id.
   The existing item format keeps the native folder before its first RS,
   which preserves stored message and attachment IDs. Typed contact and
   calendar IDs keep their existing tags. Explicit public pins admit the old
   native spelling as well as the new tagged one. The v6 payload layout
   remains readable. Old bare poll scopes cannot resume and consumers must
   retire those keys and seed the tagged scopes from discovery.

   A tagged destination with no route fails locally as an unsent conflict.
   Even a completed browse cannot establish absence. A routed tagged
   destination still refuses the write until link 4. These checks run before
   REST preflight or thread expansion, regardless of discovery.

   **Ruling: ambiguous queued destinations get a positive REST proof.**
   Sparred with codex (session 01a238c9-dcd5-7f31-a4f6-93215c6b8ad3).
   A bare queued destination carries no namespace, and discovery cannot
   prove it is not public. The proof therefore runs the other way. Every
   destination that is not public-tagged and not a known bare public
   folder is resolved with `GET mailFolders/{native}?$select=id` on its
   owning mailbox before any move is sent (`admit_move_destination`).
   Graph has no public-folder surface, so a legacy public id fails this
   lookup, and the move then fails unsent, destination-scoped, and never
   `Skipped`. The move sends the concrete returned id. Placement: once
   per bulk `$batch` chunk, metered with that chunk, because a stream pulls
   targets lazily and one proof per stream could go stale. On the typed
   path the lookup runs once before thread expansion, so an empty
   expansion cannot return Ok for a stale destination. A cross-mailbox
   message target is still refused from its identity first. Two
   alternatives were rejected. Tagging primary destinations changes the
   dominant contract (well-known names, every container id and scope key)
   to fix a legacy edge. A consumer cutover leaves the invariant outside
   bifrost, with no way to verify it. Residual assumptions: Graph's
   documented lack of public-folder access, with no live check of byte
   collisions between id formats. A destination that disappears between
   the proof and the move is a pre-existing gap for every folder and is
   filed separately. `delete_thread` and `container_move` were left alone.
   Trash is resolved by the server. A folder reparent to a legacy public
   parent fails as a folder error and misreports no message. Link 4
   builds on this: it must route public-tagged destinations to EWS before
   this REST proof and must never fall back to it.

4. **Moves.**
   - Resolve both routes, and require a mail container as destination.
   - Request `ReturnNewItemIds`, and qualify a returned id with the
     destination folder.
   - Three outcomes carry different evidence: acknowledged with a replacement
     id, acknowledged without one (still proof that the move landed), and no
     reliable verdict (unresolved without destination-side correlation).
   - Keep the original id as the batch correlation key and carry the
     replacement separately. This changes the success payload and its
     consumers.
   - Decide moves into and out of public folders on EWS evidence, not by
     analogy with the REST same-mailbox rule.
   - Whether source routing headers suffice across content mailboxes is
     unverified.

5. **Typed doors.** `set_is_read`, `set_category` (read-modify-write under a
   fresh `ChangeKey`, which is the Outlook "categorize" action), the starred
   flag, `add_to_container` and `move_messages`, with typed partial-commit
   accounting. `set_importance` and generic extended-property writes are not
   part of the request, and stay refused pending their own ruling.

## Standing constraints

Exchange Online is retiring EWS, and Microsoft has announced no Graph
replacement for generic public-folder item access. On-premises Exchange keeps
EWS. The capability is therefore conditional on an EWS-enabled deployment, and
`reference/graph.md` says so beside the public-folder text.

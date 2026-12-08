# Mutations, versions and write results

This page covers what a write takes and what it returns: flag identity and
validation, the three-lane outcome envelopes, caller-supplied versions and
the validators they wrap, acknowledged creates and updates, absent subjects,
partial write effects and the request refusal kinds. The `AccountError`
contract these results use is in `reference/error-model.md`.

## Flags

`Flag` owns flag identity and keeps the original spelling for provider
writes. `FlagSet` uses that identity for membership, equality, insertion and
set operations; iteration yields immutable `Flag` values, keeping spelling
and identity through collection and cloning. `FlagOp`,
`HydratedObjectKind::FlagsOnly`, `Message::flags` and `Account::flag_target`
all use `FlagSet`. The single-keyword Account door and the filter set and
clear keyword actions take `Flag`.

The identity rules are:

- **Ordinary keywords**: compare ASCII-case-insensitively, so `\Seen` and
  `\SEEN` are one member.
- **`Flag::literal`**: keeps opaque provider identity exactly. Synthetic
  Gmail label tokens use it and keep exact spelling, including opaque ids
  and advisory names; the provider judge still resolves renamed labels by id.
- **Graph category flags**: including their `category:` prefix, compare
  ASCII-case-insensitively while keeping the category name sent to the
  provider.

String prefixes never select an identity rule. These rules keep the
providers' write vocabulary: an enterprise Outlook user must not edit a
distinct label because its opaque id differs only in case. Fingerprinting,
validation and generic read-back use the same identity, so Gmail label
fingerprints distinguish case-only label changes. A fingerprint a consumer
persisted under case-insensitive hashing can therefore produce a one-time
update, with no cursor migration needed.

`FlagOp::validate` is the account-boundary guard for flag mutations. Empty
add or remove deltas and an entirely empty patch are invalid; `Set(empty)`
means "clear all flags". A patch may not name the same flag in both sets
under `Flag` identity. Invalid operations are caller errors, rejected before
provider I/O.

### Flag target judgment

`Account::flag_target(target, observed, op)` judges one complete
`FlagsOnly` observation against a flag operation and returns a
`FlagTargetState`: `Satisfied`, `Unsatisfied` or `Indeterminate`. It is pure
and judges in the provider's own write vocabulary; a token the write does not
model or the observation cannot see is `Indeterminate`. The default is
`flag_target_state`: an invalid operation is `Indeterminate`, and identity
comes from `Flag`, so `Set({"\Seen", "\SEEN"})` equals an observed
`{"\seen"}`. Providers whose write translates flags override it.

The judge relies on a `get_stream` contract: a `FlagsOnly` success has the
object's whole flag state. When a provider cannot establish that from the
response, the item is a per-item `Failed(Protocol(MissingField |
ParseFailed))`, never an empty set. A wire that legitimately omits an empty
flag collection (Gmail's `labelIds`) reports the empty set it means.

`HydratedObjectKind::FlagsOnly { flags, version }` also has a
`ServerVersion` read from the same response as `flags`, so a consumer
refreshing flags before a caller-versioned flag write
(`bulk_set_flags_if_version`) needs no `Metadata` read. `version` is a
precondition for exactly the flags returned, or `Unavailable`:

| Provider | `version` |
|---|---|
| JMAP | the `Email/get` `StateAt` |
| IMAP | a `ModSeq`, only when MODSEQ was fetched with the FLAGS (CONDSTORE mailbox) |
| Graph REST | for completely validated flags, the first usable validator (`@odata.etag`, else change key) that passes the caller-version gate, else `Unavailable`; body-projection degrade arms are `Unavailable` |
| Gmail, Graph EWS public folders | `Unavailable`, since no caller-versioned flag door enforces their versions |

A version is never reported beside flags it cannot be proven to guard,
because an enterprise user's flag write admitted against a state they never
saw is a silent lost update.

## Outcome envelopes

Batch and streaming mutations use the same closed three-lane model:
succeeded, failed and uncertain. The lanes' recovery meaning is in
`reference/error-model.md` ("Batch and stream outcomes").

Outcome envelopes take their key as a type parameter: `ItemOutcome<T, K>`
(default `K = ObjectId`), `BatchSuccess<T, K>`, `BatchFailure<K>`,
`BatchUncertain<K>` and `BatchOutcome<T, K>` (collected defaults use
`K = BatchItemId`). The keys by surface are:

- **Streaming hydration and mutation**: the requested `ObjectId`, keeping
  qualification rather than using the hydrated object's id or a string
  conversion. Campaigns validate membership in the current submission before
  processing any outcome.
- **Collected reaction reads**: `ObjectId`.
- **Push subscriptions**: `SubmissionIndex(usize)`, so repeated scopes have
  distinct positional keys.
- **Caller-minted `Vec` batches**: `BatchItemId(String)`, and only these.

`BatchOutcomeBuilder::finalize` enforces that every submitted key appears
exactly once, counting repeated ids as repeated submissions. A
whole-operation `Err` means nothing was transmitted; `Ok(BatchOutcome)`
means every item is accounted for. `BatchOutcome::iter()` follows builder
push order, and consumers correlate by the outcome's `item` key.
`ItemOutcome::Uncertain` means the write may have taken effect and must be
read back rather than replayed blindly.

`AccountOperation::is_idempotent` is the default retry input for the error
model. Absolute-state writes are idempotent, except where the table rules
an operation conservatively (`ContainerRename`, which IMAP addresses by the
old name, and `FilterUpdate`, which Gmail implements as delete and create
and ManageSieve keys on script name); sends, creates, moves, destroys,
uploads and other side-effecting writes are not. A producer can
override it per request in either direction: `idempotency_override(false)`,
as bifrost-net does when a request whose replay policy forbids replay may
have committed, or `true` for a provider that renames by id.
The operation table alone, never the override, decides whether
`PartialResponse` also has `DedupeByClientId`: the operation must be
non-idempotent and `AccountOperation::reconcile_dedupes_by_client_id`, which
is false for the destroy and relocation families
(`reference/error-model.md`).

## Caller versions on bulk mail

`MailMutationTarget { id, expected_version }` has an independent optional
`ServerVersion` for each target. `bulk_set_flags_if_version`,
`bulk_move_if_version`, `bulk_move_from_if_version` and
`bulk_destroy_if_version` take `self: Arc<Self>` and a stream of these
targets, plus the stop handle and operation arguments of their unversioned
counterparts. Cohort correlation and idempotency keys belong to
`bifrost-sync`. The versioned methods submit targets independently with
bounded memory and backpressure; callers that need no preconditions keep
bulk batching through the unversioned methods. Each pulled target gets its
own outcome, local refusals do not poison siblings, and a terminal error
stops further admission.

`MutationConcurrency::ExpectedVersion(VersionedDoors)` names `MAIL_SET_FLAGS`,
`MAIL_MOVE` and `MAIL_DESTROY` separately from contact and event update and
delete and event RSVP. `VersionedDoors` is a private-bit set built from named
constants with `union`, queried with `contains` and `is_empty`;
`VersionedDoors::NONE` is the only no-door value. Providers may apply their
own guards independently of the advertised doors, and an advertised door may
still refuse a compound form that cannot keep one native atomic guard.
Unsupported version kinds are refused; a stale supported version is a
`ConcurrencyConflict`. No supplied version is refreshed and retried silently.

`MutationConcurrency::gate_version(operation, expected_version, protocol)`
admits absent versions and refuses supplied versions for unadvertised doors.
IMAP and Graph bulk flag writes apply it per target before token admission
or I/O, keeping unguarded siblings. A successful gate does not validate
token kind or implement a wire precondition, so the trait's versioned
defaults still refuse every supplied version: metadata cannot supply a
missing guard. The engine dispatches caller versions to the provider rather
than rejecting a whole mixed batch from this snapshot.

The providers accept these caller versions; an absent version uses the
ordinary mutation behavior:

| Provider | Accepted caller version |
|---|---|
| IMAP | MODSEQ for single-STORE flags |
| Graph | ETag for message PATCH |
| JMAP | account Email state for flags, move and destroy; an unrelated account change can also reject it, and `bulk_move_from_if_version` ignores `source` as the unversioned move does |
| Google mail, standalone DAV | none: supplied versions are refused |

`event_rsvp_if_version(event, status, expected_version)` defaults to local
refusal for a supplied token and delegates to ordinary RSVP for `None`.
Google Calendar enforces the caller ETag on its attendee PATCH. CalDAV RSVP
sends a scheduling reply before a local resource PUT, so it cannot promise
one atomic caller precondition for the whole operation and refuses tokens.

## Read-minted mutation versions

`ContactCard.version` and `CalendarEvent.version` are optional
`ServerVersion` values, also used by inventory fingerprints and caller
mutation preconditions. Consumers copy the observed value unchanged into a
patch's `expected_version`, a conditional delete or RSVP argument, or
`MailMutationTarget.expected_version`. These placements follow the request
shapes; a common wrapper would add an API layer without strengthening the
precondition.

`ServerVersion::etag(protocol, object_type, tag)` mints a private-field
`EntityVersion`; `ServerVersion::jmap_state(account_id, object_type, state)`
mints a private-field `JmapStateVersion`. Provider read adapters supply the
identity, never the consumer's interpretation of a raw string. Entity
versions validate protocol and object type; JMAP validates native account ID
and object type. A mismatched token is locally `Unsupported`, never a
retryable state conflict: an enterprise user should refresh a stale edit,
not retry forever with a mailbox state on an email or a personal token on a
shared message. Capability metadata still decides which native conditional
doors exist.

JMAP PIM single reads and query hydration attach the `/get` response's type
state, not `queryState`. Email and Mailbox inventories keep distinct type
identities, and foreign email versions keep the selected native account ID.
State equality alone never supplies provenance. Caller state stays frozen
across writes, including chunks: successful writes do not silently advance a
caller token.

`entity_tag()` exposes the original validator bytes for observation and
provider-owned unversioned guards; it is not conditional-write admission.
HTTP writers use `expected_etag`; People uses `expected_opaque_etag` because
its CONTACT-source token is opaque JSON. EWS observations are stamped `Ews`
and cannot enter Graph REST writes. MODSEQ and Gmail history snapshots keep
their mail-only forms; Gmail history is observation-only, never a
conditional-write token.

## Shared entity validators

`bifrost_types::EntityTag` owns strong and weak classification and keeps the
original token bytes. `ServerVersion::ETag` wraps it with the producing
protocol and object type. HTTP caller-token validation lives on the entity
tag type: a token without a weak marker still needs syntax validation before
it is accepted as an HTTP precondition. `StrongTag` has a private field.

Weak marker recognition and HTTP admission both accept `W/` and `w/`.
Classification ignores surrounding whitespace, but HTTP admission rejects
it; `as_str` always returns the original bytes for opaque provider tokens.

## Acknowledged creates and updates

`created.rs` exports `Created<T>`, the success of the five create doors
(`draft_create`, `container_create`, `filter_create`, `contact_create`,
`event_create`). Holding one means the server acknowledged the create; the
identity is a separate fact (`id() -> Option<&T>`), and uncertainty stays in
`Err`. Private fields and two constructors keep the invariant that an
unidentified create has a `WarningKind::CreatedWithoutIdentity` warning
saying why. Provider boundaries validate the native id (absent or empty
means unidentified) before wrapping or joining it.

`with_warning` adds advisory warnings to an identified create, for an
ancillary leg that degraded or for advice the server attached:

- **`WarningKind::FilterActivationIncomplete`**: a filter was saved but its
  activation was refused or never confirmed. The activation leg's error is
  attached, with no claim about the resulting active state. IMAP ManageSieve
  and JMAP filter create produce it.
- **`WarningKind::ServerAdvisory`**: the server completed the request with
  advice of its own, such as Sieve compiler warnings, its text in
  `protocol_detail`. IMAP ManageSieve produces it.

`updated.rs` exports `Updated`, the success of `filter_update`: the server
stored the edit, and its warnings (the same two kinds, in the order they
happened) say what did not go to plan after that. They are advisory, never
an instruction to repeat the edit. IMAP ManageSieve produces them; JMAP and
Graph return it empty.

`updated.rs` also exports `ContactUpdated`, the success of `contact_update`.
The edit was stored, and `id() -> Option<&ContactId>` is the contact's id
afterwards, which a provider may have changed (a Graph or CardDAV move, a
Google People profile link). The consumer adopts it before addressing the
contact again. Like `Created`, it addresses the contact through the account
but is not promised byte-equal to a later sync key (a DAV href may be
spelled differently). An unidentified update has a
`WarningKind::UpdatedWithoutIdentity` warning: the server stored the edit
without naming the contact, which is still a success, never an instruction
to repeat it.

`event_update` returns `EventUpdated` with the same contract. Its
`id() -> Option<&EventId>` addresses the event after the update, including a
new URL after a CalDAV move or a new composite id after a Google Calendar
move, so an Outlook user can keep working with the event immediately. A
completed update without a usable id has `UpdatedWithoutIdentity` and leaves
identity discovery to sync. The engine passes the id and warnings through
unchanged.

## Absent mutation subjects

`AccountOperation::skips_absent_target` owns an exhaustive per-operation
ruling:

| Operations | Confirmed absent subject |
|---|---|
| flag, starred, replied, forwarded, MDN, keyword, label, category, extended-property, importance and read-state edits; bulk and thread moves and deletes; container membership edits; draft discard | skipped |
| reads, sends, uploads, creates, scheduling changes, settings, non-mail edits | `NotFound` |

An enterprise Outlook user expects mail deleted elsewhere gone from view,
without an error or a false claim that this call changed it. Absence cannot
supply requested content, deliver mail or confirm the edits in the second
row. Missing destinations and input blobs are never evidence that the
subject is absent, and the policy does not authorize blind replay after an
ambiguous write.

Graph bulk and PIM message writes and JMAP's shared mail-set classifier use
this owner; other provider adapters must apply it explicitly where they
establish subject absence. A skip is `MutationSuccess::Skipped`, never an
applied write or a committed partial-effect step.

An acknowledged identity-changing move can report
`MutationSuccess::Moved { replacement }`. Its batch key is still the
submitted source id, and the optional replacement addresses the destination
item. An omitted replacement leaves its identity unknown even though the
provider acknowledged the move.

## Partial write effects

`error/partial.rs` exports the partial-commit record and its parts from the
error module and crate root: `PartialCommit`, `PartialCommitBuilder`,
`PrimaryLeg`, `Step`, `StepOutcome`, `Compensation`, `CompensationOutcome`,
`StepId`, `StepEffect`, `StepReplay`, `Application`, `StepTargets`,
`TargetCorrelation`, `TargetRef`, `TargetRole`, `OperationPlan`,
`Prerequisites`, `PlannedDirective` and `ReplaySafety`, plus the export
shapes `PartialCommitTelemetry`, `PartialCommitExport`, `StepExport` and
`CompensationExport`. The record's contract, validation and consent tiers
are in [error-model.md "Partial commitment"](../error-model.md#partial-commitment).

`StepTargets::correlation` (`TargetCorrelation::MessageId`, the bare
Message-ID used for the write) is lookup evidence for a target whose server
identity is unknown; its rules are in the same error-model section.

## Request refusals

`RequestErrorKind::{PayloadTooLarge, PreconditionFailed}` distinguish
provider input limits and unsatisfied target state from malformed caller
requests. Their matching `RequestCause` variants keep support diagnostics.
Both derive terminal `ProviderRefused`, stable request message keys and
`FixClientRequest` remediation. Their ledger tags are in
[sync-vocabulary.md](sync-vocabulary.md#durable-evidence-and-tag-ownership).

`UnsupportedReason` is optional metadata on `Unsupported` errors, set by the
builder and read through `AccountError::unsupported_reason`; decoration
keeps it and `try_build` rejects it on other kinds. It lets an enterprise
client explain which feature or request shape is unavailable without
parsing support prose.

## Cause-owned error construction

`AccountErrorBuilder::new` accepts `PrimaryCause`, which excludes bare
attempts and unclassified wire evidence. Its exhaustive `kind()` projection
owns the public kind; protocol primary causes keep their subkind and wire
payload. `TransportErrorKind` is shared by transport causes and
classifications. Rate and quota causes have `Throttle`; scope-directed state
causes require `CursorScope`. Decoration and partial-commit evidence keep
their fallible validation. The construction and rebinding contracts are in
`reference/error-model.md` ("AccountErrorBuilder funnel").

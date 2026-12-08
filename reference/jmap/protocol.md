# Protocol layer: methods, requests and responses

This page covers the crate-internal JMAP protocol layer: the typed wire
domains, method dispatch, request construction, response correlation and the
per-id answer algebra, the object module pattern, feature gates and the test
seams. Transport and session handling are on [transport.md](transport.md);
how protocol errors become `AccountError`s is on [errors.md](errors.md).

## Typed wire domains

Each wire value with rules of its own has a type that owns them.

### Ids and state tokens

`core/id.rs` defines `Id<T>`, a phantom-typed string id. `AccountId` and
`BlobId` are native ids. The state domains are `ObjectState<O>`,
`QueryState<O>`, `SessionState` and `PushState`. Get, set, changes, query,
queryChanges, copy and Email import keep these domains in their fields and
accessors, and generated state-bearing request builders accept the matching
typed token. An object state cannot be passed across object types or used as a
query state. String conversion is explicit at persisted cursor boundaries and
when reading caller-owned `ServerVersion` values. Push `changed` maps are the
one heterogeneous boundary: each object state keeps its runtime `DataType`
key, while the resumable `pushState` token has its own static type.

Session account keys, primary-account values, push changed-map keys, EmailPush
and CalendarAlert account ids, EventSource Changes keys and the sync foreign
mail handle maps all use the protocol `AccountId`. Borrowed string lookups are
supported at caller and persisted foreign-id codec boundaries; identity stays
byte-exact and the wire JSON is unchanged.

A native id containing the reserved owner separator (U+001F) is refused during
native `Id` deserialization, account and membership map keys included, so no
projection can mint a consumer id from it. The whole decoded response is
rejected rather than the row dropped: dropping one row could silently complete
an incomplete inventory or lose a write outcome, and an enterprise Outlook user
expects a visible failed read rather than missing mail. No cursor advances
from the rejected response. Opaque object, query, session and push state
tokens keep their own decoding domain and take no native-id restriction. The
consumer-facing id namespace is on
[account.md](account.md#owner-qualified-ids).

### Creation ids and references

Creation identities are request-owned and kept apart from server ids
(`core/creation.rs`). `CreationId` is a create-map key, either allocated
(`CreationId::next`, the first `cN` not already in the map, so a
caller-selected `c1` is never aliased) or caller-named. Every `SetCreate` has
its own `CreationId`, so `create_id()` reports the key it was stored under.
`CreationRef` is its `#`-prefixed wire reference.

Client-sent fields that may name an existing object or one created earlier in
the same request are typed `IdOrRef<I>`, which serializes untagged as the
plain id or the reference string, map keys included:

- Mailbox create and patch `parentId`
- EmailSubmission `emailId`, `onSuccessUpdateEmail` keys and
  `onSuccessDestroyEmail` entries
- SieveScript `onSuccessActivateScript`

Server-returned ids keep their object-specific `Id<T>` types and never use the
union.

### Keywords, object sets and query positions

`email/keyword.rs::Keyword` owns the RFC 8621 section 4.1 keyword grammar (1
to 255 ASCII atom characters) and the lowercase canonical identity. Email
read, create, patch, import, filter and comparator fields use it. Caller
keywords are validated before target lookup or request construction, and
invalid input maps to `Request(Malformed)`. Keyword patch paths use the same
lowercase spelling as whole-set replacement, as an Outlook user expects case
variants of one flag to edit the same flag.

`core/object_set.rs::ObjectSet<I>` stores memberships as a set and serializes
the JMAP object encoding with only true values. Email mailbox and keyword
fields keep it through read and write. Calendar and contact membership
accessors materialize sets of `CalendarId` and `AddressBookId` from their
extensible JSON objects; their create and patch writers use the shared
`IdSet` / `IdSetPatch` helpers. `false` entries from a server read as absent
and are never re-emitted as memberships.

`core/query.rs::QueryPosition` owns the signed request position and the
checked conversion from unsigned search cursors. Response positions and
positional search cursors are `u64` end to end; a negative response position
fails decoding.

### Mailbox rights and the Principal dialect

The mailbox rights vocabulary has one table, `mailbox/rights.rs` (compiled as
`crate::mailbox_rights` so Principal can use it without the mail module). Each
entry names the `ACL` variant used for `shareWith` keys, the `MailboxRights`
(`myRights`) field and its reader, and the wire name. It includes `mayShare`
(`ACL::Administer`); older mail-only servers omit it, and absence grants no
sharing authority.

Principal objects, query filters, create and patch payloads and property
selections use the RFC 9670 wire name `timeZone`. The Principal object keeps
the server-admin dialect fields (secret, dkim, quota, members, acl, domain and
list) mixed into the RFC 9670 shape: no documented admin capability URI or
method contract exists to split them out against, and RFC objects must
tolerate extension properties, so unknown fields are not rejected.

`PrincipalPatch` membership setters are latest-setter-wins. `alias` / `member`
write an escaped `aliases/<token>` or `members/<token>` path and clear any
pending whole-list replacement of that property; `aliases(..)` /
`members(..)` replace the whole list and drop every pending path under it, so
an administrator's last edit supersedes the earlier one. What the per-member
path means on the wire is an open dialect question: `aliases` and `members`
are not RFC 9670 fields, the dialect models them as arrays, and the
per-member setters write object-set style `<property>/<token>: true|false`
paths. The boolean operation is kept until that contract is known; switching
`false` to `null` alone would leave the array-versus-path mismatch.

### Session capability configuration

Session-level Mail, Submission, Sieve, Calendars, Contacts, Principals and
Blob objects are support markers; their typed configuration is on session
accounts. Convenience session readers select the capability's primary
account, and account readers support explicit foreign-account selection.
Capability markers declare their placement, and generic configuration readers
clone the decoded configuration without reserializing it. The
Absent / Malformed / Present distinction (see
[transport.md](transport.md#absent-malformed-and-present-capability-blocks))
applies to the selected account's object.

Blob configuration readers select the primary Blob account's
`accountCapabilities` object (RFC 9404 `maxDataSources`, `maxSizeBlobSet`,
`supportedDigestAlgorithms`, `supportedTypeNames`, each kept across serde).
`Blob/lookup` takes its `typeNames` as `DataType`.

Mail account capabilities accept a null `maxMailboxDepth` and
`maxMailboxesPerEmail` as unbounded. The struct keeps `#[serde(default)]`, so
an omitted member defaults rather than marking the required mail capability
Malformed and refusing the account at open.

Self-alias discovery reads the current user from the primary Principals
account, or the owner extension from the primary mail account, and uses that
extension's `accountIdForPrincipal` to route `Principal/get`.

## Method dispatch

Every JMAP method is a self-describing struct implementing `JmapMethod`:

```rust
pub(crate) trait JmapMethod: Serialize + Send {
    const NAME: &'static str;       // "Email/get"
    type Cap: Capability;           // capability::Mail
    type Response: DeserializeOwned; // GetResponse<Email<Get>>
}
```

Method metadata is owned by the object. One `data_types!` table in `lib.rs`
lists every data type once with its wire name and owning capability. It
generates `DataType`, its `parse`, `Display` and `DataType::capability_uri`,
and a per-type metadata entry: the capability alias plus `ObjectMethods`, the
standard `<Type>/get`, `/set`, `/changes`, `/query`, `/queryChanges`,
`/copy`, `/parse`, `/import` and `/validate` names. Known types resolve their
capability even when their feature is off; types with no owning capability
(`MDN`, `FileNode`) and unknown extension types resolve to none. A method's
`additional_capabilities` adds each known `Blob/lookup` type's defining
capability to the request's `using`, deduplicated; an unknown extension type
still needs an explicit `Request::add_capability`.

Each `Object` impl invokes `object_metadata!(Kind)`, which sets
`Object::DATA_TYPE`, `Object::Cap` and `Object::METHODS` from that table. The
`define_*_method!` macros take only the method struct and the object. `/parse`
is the one exception: parse sub-capabilities (for example `ContactsParse`)
are method-specific, so `define_parse_method!` takes its capability
explicitly. Object protocol identity does not decide cursor scope: Email and
EmailDelivery both invalidate the Email scope, and that routing stays in the
account layer.

To add a method, define a struct and use `define_get_method!`,
`define_set_method!` and their siblings. To add an object type, add one row to
`data_types!`. The method-generation macros are crate-private, re-exported
inside the crate root only so sibling modules keep their `crate::define_*`
call sites.

## Building a request

A request is built against one capability-scoped account and sent with typed
handles:

```rust
let mut request = client.build();
let handle = request.call(EmailGet::new(&account_id))?;
let mut response = request.send().await?;
let result = response.get(&handle)?;
```

`Client::primary_account::<C>()` returns `Account<C>`, and `Account::build()`
returns `Request<C>`. Their `call` doors and tuple batches require methods
with `Cap = C`. There is no generic primary-account fallback or production
account-id override, so selecting Mail cannot silently address the Calendars
primary. `Client::build()` makes an accountless Core request for Echo and
PushSubscription; an account-bearing Core method, `Blob/copy` included, needs
an explicit account's `core()` view.

An account serving several families supports `view::<D>()`, checked against
that exact account in the session; a matching `primaryAccounts` entry also
proves selection when an older server omits the optional account block.
`Request::call_as` is the explicit cross-family batch door and checks the
same account against the request's frozen session before appending. A failed
view or cross-family call is a local `AccountCapability` refusal, mapped to
`Unsupported(operation)`; it never switches to D's primary account.

`Request` takes one `SessionState` snapshot when it is constructed. Its
`apiUrl`, `maxCallsInRequest` guard and size limits come from that snapshot,
and its account id from the selected capability handle, which stays attached
through send. The call guard refuses the first call that would exceed the
limit, before serializing or appending it, for tuple batches, result-reference
flows and WebSocket requests alike. HTTP send raises `RequestSizeLimit` for an
encoded request over a positive advertised `maxSizeRequest`.
`send_methods_within` takes a size bound as a required argument and returns
`Ok(None)` without sending when the request exceeds it or the advertised
bound, so a batching call site cannot forget the question. Exceeding
`maxCallsInRequest` while assembling a library-owned batch is
`Internal(InvariantViolated)`: the user cannot repair the library's call
budget accounting.

`Request::call` stamps the method name, read or write kind and serialized
state guards on its handle, and typed extraction transfers them to the
response on HTTP and WebSocket alike. Per-id error translation reads them
directly, so callers never restate method names or conditionality. Implicit
`Email/set` responses have their own method identity and no explicit state
guard. The sync request helpers take capability-scoped `Account<C>` /
`Client`.

## Correlating a response

`CallHandle<M>` validates the call id and method name. A success answer with
the wrong echoed method name is rejected and maps to
`Protocol(ContractViolation)`. `Response::get()` returns `Error::Method` for a
method-level error.

### Response account check

`Response::get` then checks the account. `Request::push` records the
`accountId` each call serialized (`CallHandle::wire_account`), and a success
answer whose top-level `accountId` differs, is empty or is not a string is
`ResponseAccountMismatch`. An omitted echo is refused wherever the method's
RFC requires one (`JmapMethod::ECHO_REQUIRED`, true by default);
`Principal/getAvailability` is the one exception (draft-26 section 2.2
specifies `list` alone), and an echo it does supply is still compared.
Without the check, a server answering a colleague's `ContactCard/get` with the
user's own same-id card would have it qualified and versioned as the
colleague's. The check protects what the crate hands back; the server has
already run the batch.

### One call, several answers

RFC 8620 section 3.2 lets one call produce several responses under its call
id, but only the implicit ones its own arguments ask for. `Request::push`
stamps that per invocation from the serialized arguments
(`CallHandle::implicit`, an `ImplicitSlot`):

- `EmailSubmission/set` with `onSuccessUpdateEmail` or
  `onSuccessDestroyEmail` gets an implicit `Email/set` in the call's own
  account (RFC 8621 section 7.5).
- `<Type>/copy` with `onSuccessDestroyOriginal` gets an implicit `<Type>/set`
  in `fromAccountId`, guarded by `destroyFromIfInState` (RFC 8620 section
  5.4).

Any other call has no implicit slot. The first read of a call id groups every
answer under it and judges the group (`core/response.rs::judge`):

- The first answer is the call's own; a lone wrong-named one stays
  `UnexpectedMethodResponse`.
- A trailing answer is attributed only after an explicit success under the
  expected name, and only as the one answer of a declared slot, either named
  for it or an anonymous `error` plausible for it. A `stateMismatch` on an
  unguarded implicit call can only be a second answer to the explicit one.
- A call answered more than once, or with an answer that could be a second
  answer to it, is `Error::CallContradicted` for every read of either slot,
  and stays so.
- An implicit slot answered twice by name contradicts only the implicit read,
  so a proven submission keeps its proof while the Sent filing is uncertain.

The order the server sent answers in never decides the outcome: an Outlook
user whose guarded write the server both refused and accepted expects it to
reconcile. `Response::get_method` reads the implicit slot, held to the slot's
account for the echo check and for refusal history; a handle that asked for no
implicit `M` has none (`CallNotFound`). Each slot is read once, then
`CallNotFound`. Contradicted groups never touch refusal history.

An `error` answer's body is decoded per call. A body without exactly one
string `type` fails only its own call's read as `ResultDecode`, never the
envelope, so a created submission beside it stays proven; a wrong-typed
`description` or `limit` reads as absent. For correlation such an answer is an
error never plausible for an implicit slot.

### Per-id answers

Per-id accounting uses `core/answer.rs::IdAnswer<T>` across set, copy,
import, upload, parse and read responses: `Ok`, `Refused`, `NotFound`,
`Unanswered` or `Contradicted`. The rules:

- An id answered in more than one lane (success and refusal, success and
  `notFound`, refusal and `notFound`) is `Contradicted` and surfaces as
  `Error::IdContradicted`. The account layer classifies it like an unanswered
  id of the same direction: a provider that contradicts itself proves neither
  outcome, so creates and guarded writes reconcile and reads retry.
- A read id carried by more than one `list` row is `Contradicted`
  (`Lanes::repeated_success`): two rows can differ, and list order must not
  decide which object a caller shows or writes. A repeated `notFound` entry is
  one declared miss, since its copies cannot disagree.
- Only an explicit `notFound` establishes a miss. An omitted create, copy,
  import, upload, parse or blob-copy entry is `IdUnanswered`, never the
  terminal missing id: an omitted create may have landed.
- A refused set's `notFound` keeps its typed `SetError` for the account's
  absent-target policy.
- A `Blob/copy` response naming different source or destination accounts is
  a contract violation, not a blob-format parse failure.

`GetResponse::answer`, `read_answers`, `single_get::require_one`, hydration
reconcile, the thread member read and the search thread projection apply
this. No one-id reader takes a row without correlating it: there is no
uncorrelated `pop` on `GetResponse`. Raw map iterators (`created_ids` and
kin) bypass the algebra and serve whole-response processing. Bulk read
correlation accepts only submitted identities, and a repeated submission gets
the one correlated observation for each occurrence. PIM page
adapters deduplicate requested ids and project results in query order, so
unrelated or id-less rows cannot create unsolicited contacts or events.

A success needs a usable identity too: `require_created_id` validates a
returned object, not whether its request was answered. How the account layer
reports an acknowledged create with no usable id is on
[errors.md](errors.md#acknowledged-creates-without-an-id).

`SetResponse::create_errors()` and `update_errors()` iterate every
`notCreated` and `notUpdated` entry with its id, so a batch caller can report
each failed object. Per-id callers use `created()` / `updated()`; there are no
first-error helpers. A `Blob/upload` `notCreated` entry decodes as a typed
`SetError` and surfaces as `Error::Set`, so its `type` (`overQuota`,
`tooLarge`, a vendor type kept as `Other`) reaches error translation.

### `/get` and `/set` response leniency

`GetResponse::not_found` has `#[serde(default)]`. RFC 8620 section 5.1 makes
`notFound` mandatory, but servers omit it when empty often enough that
rejecting the body would fail every sibling call over one absent empty array.
Decoding it as empty is leniency, not proof that every requested id was
answered; a caller with a closed per-item contract reconciles against its own
submitted ids.

`SetResponse::new_state()` / `into_new_state()` return `Option`. RFC 8620
section 5.3 makes `newState` mandatory, so absence means a non-conforming
server, and an empty string would be indistinguishable from a state a server
reported as empty. How the Email state cache consumes these is on
[account.md](account.md#email-state-cache).

## PatchObject paths

`core::patch` is the one owner of PatchObject path handling:

- `PatchPath::new` builds a path from literal segments with RFC 6901
  escaping (`~` to `~0`, `/` to `~1`, via
  `core::set::escape_json_pointer_token`), so an id containing `/` or `~`
  cannot retarget the edit. `From<&str>` / `From<String>` accept an
  already-encoded path. Every interpolated token goes through the escape:
  `keywords/{keyword}` (IMAP keywords legally contain `/`),
  `mailboxIds/{id}`, `shareWith/{principal}`, `addressBookIds/{id}`,
  `calendarIds/{id}` and the RSVP participant path.
- `patch::insert` applies RFC 8620's no-overlap rule as latest-setter-wins:
  an edit removes any earlier edit on the same path, a parent or a child,
  while sibling paths survive. The generated `set_property` goes through it.
- `IdSet` builds complete create-time `Id[Boolean]` sets holding only `true`
  members; `IdSetPatch` edits them by per-member path (`true` to add, `null`
  to remove) or replaces the whole set.
- The raw JSON-map escape hatches (`properties_mut` on `json_object_struct!`
  types) bypass overlap handling, and a caller writing paths through them
  owns RFC 8620 overlap validation.

RFC 8620 removes a map key with `null`, not `false`. The Email `patch` field
is a `HashMap<String, serde_json::Value>` with `Value::Null` for removals.
CalendarEvent and ContactCard create membership setters build complete sets of
`true` values (passing `false` removes the id from the local create set),
while patch setters emit escaped paths with `null` for removal, preserving
unrelated memberships.

## Object modules and data models

Every JMAP object type lives under `crates/jmap/src/<type>/`:

- `mod.rs`: the struct with a `<State = Get>` phantom, the Property enum and
  the method structs via `define_*_method!`
- `get.rs`: getters on `T<Get>` and the `GetObject` impl
- `set.rs`: builders on `T<Set>`, `SetObject` and `SetObjectCreatable`
- `query.rs`: Filter and Comparator enums and the `QueryObject` impl
- `helpers.rs`: `impl Client` convenience methods

Objects use one of two data models:

- **Typed structs** (Mailbox, Calendar, AddressBook and the like) use serde
  derive and `Field<T>` for nullable properties. Their closed property
  vocabularies are declared through `core::method::define_property_enum!`,
  one table per enum giving each variant its wire spelling, which serde and
  `Display` both read.
- **JSON map backing** (CalendarEvent, ContactCard) wraps a
  `serde_json::Map` via `json_object_struct!`, and property enums use
  `define_open_property_enum!`, which keeps unknown names as `Other(String)`.
  Extension properties survive a round trip. Email keeps its own
  `email_properties!` table because header selections have a parsed `Header`
  beside fixed properties and unknown extensions.

`Field<T>` is the three-state nullable: `Omitted` / `Null` / `Value(T)`. Use it
instead of `Option<Option<T>>` and instead of sentinels: an empty collection,
an empty string and an epoch date are real values, never a stand-in for
"clear". At a setter boundary `From<Option<T>>` maps `None` to an explicit
`Null`, and an untouched property stays `Omitted`. Mailbox role setters and
`Filter::role` take `Option<Role>`, where `None` is the explicit null role.

Date setters on `EmailCreate`, `EmailImport`, Email and EmailSubmission date
filters, VacationResponse dates and PushSubscription expiry take
`jiff::Timestamp`; there is no epoch-substituting integer conversion. The
sync boundary validates search and vacation `SystemTime` values before
sending and refuses an unrepresentable instant as `Request(Malformed)`: an
Outlook user expects the requested date to be saved or refused, never changed
to 1970.

Other key types:

- `Account<C>`: the internal capability-scoped view of `Client`.
- `Capability`: typed URIs with an associated `Config` type.
- `TransportError`: see [transport.md](transport.md#transport-errors).

## Code style

These conventions apply across the protocol modules:

- `#[serde(skip_serializing_if = "...")]` on optional fields, and
  `Field::is_omitted` with `#[serde(default)]` on `Field<T>` fields.
- `SetObjectCreatable::new()` initializes optional fields to `None` /
  `Omitted`, not empty collections.
- No `#[serde(tag)]` or `#[serde(untagged)]` type may hold a `RawValue`: an
  internally tagged enum buffers into serde's private `Content` tree, and the
  failure is a runtime decode error, not a compile error.
- Dead-code allowances are module-scoped. Each per-RFC protocol module
  (object modules, `core`, `blob`, `event_source`, the mailbox rights
  vocabulary) has its own `#![allow(dead_code)]` with a one-line reason,
  because it holds method shapes the Account layer uses only in part. The
  client, transport, WebSocket and `sync` code keep the lint with individual
  allowances. `sync/error.rs` enables it explicitly so an unreachable
  translation path is reported. The crate root allows dead code only when
  `sync` is off, since the crate then has no public items.

## Feature gates

The per-RFC features are `mail`, `calendars`, `contacts`, `blob` and `quota`.
Each gates:

- the internal module declarations in `lib.rs`
- `DataType` variants (with the `Other(String)` catch-all); the capability
  lookup for a known type is not gated
- `Capabilities` variants, session accessors and deserializer arms
- `PushObject` / `PushNotification` variants
- test modules

`sync` enables neither `contacts` nor `calendars`. What the Account layer
does with a PIM feature off is on
[account.md](account.md#optional-families-at-open). The
`jmap-calendars-off`, `jmap-contacts-off` and `sync-pim-off-and-smtp-tokio`
sweeps build and test the reduced shapes.

## Testing over a scripted wire

Tests drive the production `ReqwestTransport` over
`bifrost_net::test_support::scripted_net`. A server double (crate-private
`test_wire`) answers each request with a wire outcome: a status, headers and a
body, or a connection failure, never a transport error. Retry, replay policy,
401 recovery, the concurrency gates and the byte meter are therefore
production code, and no double restates net's status contract. Test clients
default to `RetryPolicy::disabled()`, so a scripted failure surfaces once. A
server answering from the request uses `ScriptedDispatch::responding`; a door
a double does not serve panics, as an exhausted script does.

The engine-facing `JmapAccount` is reached the way a consumer builds it:
`JmapAccountFactory::with_net` over a scripted net opens a whole account
whose discovery, open probes and later doors all cross the scripted wire. Only
the WebSocket push lane keeps its own seam (`sync/push.rs::PushTransport`),
because its frames do not cross the HTTP dispatch. A scripted net records and
refuses every upgrade dial, so the push stream can be polled to its outcome
without a socket. The factory's test transport parses `Retry-After` as a hint
before resolving its bounded delay.

The capability snapshot is checked against the doors in both directions.
`sync/capability_contract_tests.rs` proves every `false` flag refuses without
wire contact. `sync/capability_true_direction_tests.rs` opens accounts through
the factory, destructures `PimMethodSupport` exhaustively so a new flag must
be classified, and drives every `true` flag to a milestone call answered
`forbidden`, asserting the fields that carry the flag's meaning. Omission
fixtures pin family independence: a zero `maxDelayedSend`, a shared account
without Submission, and send-as with no primary Submission.

Wire tests live beside the object or core module they exercise, usually in a
`wire_tests.rs` child module, and inherit the owning module's feature gate.
`core/test_support.rs` has only the minimal object and method doubles the core
tests share. Root `data_type_tests.rs` and `push_tests.rs` cover crate-root
types; `wire_contract_tests.rs` keeps the cross-object empty-patch and
create-default invariants together.

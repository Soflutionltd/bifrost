# bifrost-jmap reference

Factory-returned accounts have `bifrost_types::ClosingAccount` as their
outermost boundary. The shared `Account::close` contract governs admission:
calling close synchronously shuts admission, and work first polled afterward
refuses with `AccountClosed` / terminal `Cancelled`, including inherited
unsupported methods and new streams. Pure accessors and cursor classification
remain available. Admitted work retains provider shutdown behavior and
transmission evidence. Provider transport and resource guards remain in place
for work admitted before close; an enterprise user removing an account expects
new work to stop without hiding the outcome of an already admitted write.

Push subscription refused by the closed-account gate uses the shared
`AccountClosed` / terminal `Cancelled` classification, with account scope.

Generic net throttles explicitly use account scope for every JMAP provider.
The factory test transport parses Retry-After as a hint before resolving its bounded delay;
absolute dates remain in response headers for error recovery. SSE redirect
excerpts probe beyond the shared cap to identify truncation; read failures
retain a separate marker, including when the prefix exactly fills the cap.

Every request declares its `ReplayPolicy`; the table lives at the call sites.
Typed batches are Idempotent iff all methods declare REPLAY_SAFE. All writes,
including unguarded update-only sets, are Never because side effects and
sequential patches do not compose safely on replay. An unanswered guarded
Email/set id reconciles, including internally probed ifInState; unguarded ids
retain retry advice. Non-replayable requests stop on the first ambiguous status
or in-flight drop. 401/429 refusal retries remain. [503, 200 stateMismatch]
stops at 503 and reconciles; a genuine first-response conflict stays a conflict.

Current architecture of the JMAP implementation crate. The only external surface is `bifrost_jmap::sync` (account factory + config types). The protocol client, typed wire objects, transport, method macros, error type, and helper facade are crate-internal.

## Public surface

With the `sync` feature enabled, consumers may use:

- `sync::JmapAccountFactory` - registered as `Arc<dyn AccountFactory>`.
- `sync::JmapAccountFactoryBuilder` - open-time factory builder.
- `sync::JmapCredentials` - Basic or bearer credentials. `bearer(token)`
  / `bearer_source(Arc<dyn TokenSource>)`; a bearer source threads through
  `account_token_source()` into bifrost-net and is read live per request.
  Basic auth supplies its own `Authorization` header and attaches without a
  bearer token source. `Clone`, hand-written `Debug`, no `PartialEq`/`Eq`.
- `sync::ReconnectPolicy` - WebSocket reconnect backoff config.

Everything else in `crates/jmap/src/` is `pub(crate)` or narrower. Consumers reach JMAP by constructing the factory, opening an `Arc<dyn Account>`, and calling `bifrost-types::Account` methods.

Session-level Mail, Submission, Sieve, Calendars, Contacts, Principals and
Blob objects are support markers. Their typed configuration lives on session
accounts; Blob configuration readers select the primary Blob account's
`accountCapabilities` object (RFC 9404 `maxDataSources`, `maxSizeBlobSet`,
`supportedDigestAlgorithms`, `supportedTypeNames`, each preserved across
serde). `Blob/lookup` takes its `typeNames` as `DataType`, and a method's
`additional_capabilities` adds each known type's defining capability
(`DataType::capability_uri`, which answers even for types whose module is
feature-gated off) to the request's `using`, deduplicated; an unknown
extension type still needs an explicit `Request::add_capability`.
Convenience session readers select the
capability's primary account; account readers support explicit foreign-account
selection. Capability markers declare their placement, and generic
configuration readers clone the decoded configuration without reserializing
it. The
Absent / Malformed / Present distinction applies to the selected account's
object. Self-alias discovery reads the current user from the primary Principals
account, or the owner extension from the primary mail account, and uses that
owner extension's accountIdForPrincipal to route Principal/get.

Principal objects, query filters, create/patch payloads and property selections use the RFC
9670 wire name `timeZone`. Repeated on-success Email patch builders for one
submission retain earlier patch entries, for both create-id and existing-id
references. Mail account capabilities accept nullable `maxMailboxDepth` and
`maxMailboxesPerEmail` as unbounded. The struct keeps `#[serde(default)]`, so
an omitted member defaults rather than marking the account's required mail
capability Malformed and refusing the account at open.

Creation identities are request-owned and kept apart from server ids
(`core/creation.rs`). `CreationId` is a create-map key, either allocated
(`CreationId::next`, the first `cN` not already in the map, so a
caller-selected `c1` is never aliased) or caller-named; every `SetCreate`
carries its own `CreationId`, so `create_id()` reports the key it was stored
under. `CreationRef` is its `#`-prefixed wire reference. Client-sent fields
that may name either an existing object or one created earlier in the same
request are typed `IdOrRef<I>`, which serializes untagged as the plain id or
the reference string (map keys included): Mailbox create/patch `parentId`,
EmailSubmission `emailId`, `onSuccessUpdateEmail` keys and
`onSuccessDestroyEmail` entries, and SieveScript `onSuccessActivateScript`.
Server-returned ids keep their object-specific `Id<T>` types and never use
the union.

The mailbox rights vocabulary has one table, `mailbox/rights.rs` (compiled as
`crate::mailbox_rights` so Principal can use it without the mail module):
each entry names the `ACL` variant used for `shareWith` keys, the
`MailboxRights` (`myRights`) field and its reader, and the wire name, so the
two can no longer drift. It includes `mayShare` (`ACL::Administer`); older
mail-only servers omit it, and absence grants no sharing authority.

The Principal object keeps the server-admin dialect fields (secret, dkim,
quota, members, acl, domain and list) mixed into the RFC 9670 shape. No
documented admin capability URI or method contract exists to split them out
against, so they are neither guessed into a separate capability nor deleted;
unknown fields are also not rejected, since RFC objects must tolerate
extension properties.

CalendarEvent and ContactCard create membership setters build complete
`Id[Boolean]` objects containing only `true` values. Passing `false` removes
that id from the local create set. Patch membership setters instead emit escaped
JSON Pointer paths with `null` for removal, preserving unrelated memberships.

State tokens in `core/id.rs` distinguish `ObjectState<O>`, `QueryState<O>`,
`SessionState`, and `PushState`. Get, set, changes, query, queryChanges,
copy and Email import preserve these domains in their fields and accessors;
generated state-bearing request builders accept the corresponding typed token.
Object states cannot be passed across object types or used as query states.
String conversion remains explicit at persisted cursor boundaries and when
reading caller-owned `ServerVersion` values. Push `changed` maps are the
intentional heterogeneous boundary: each object state retains its runtime
`DataType` key, while the resumable `pushState` token has its own static type.

## Internal primitive domains

`email/keyword.rs::Keyword` owns the RFC 8621 Section 4.1 keyword grammar
(1 to 255 ASCII atom characters) and lowercase canonical identity. Email read,
create, patch, import, filter and comparator fields use it. Caller keywords are
validated before target lookup or request construction; invalid caller input
maps to Request(Malformed). Keyword patch paths use the same lowercase spelling
as whole-set replacement, as an Outlook user expects case variants of one flag
to edit the same flag.

`core/object_set.rs::ObjectSet<I>` stores memberships as a set and serializes
the JMAP object encoding with only true values. Email mailbox and keyword fields
retain it through read and write; calendar and contact membership accessors
materialize sets of CalendarId and AddressBookId from their extensible JSON
objects. Their create and patch writers retain the shared IdSet/IdSetPatch
helpers. False entries from servers remain tolerated as absent, preserving the
mail reader's existing behavior; they are never re-emitted as memberships.

Session account keys and primary-account values, push changed-map keys,
EmailPush and CalendarAlert account ids, EventSource Changes keys, and the sync
foreign-mail handle maps use the protocol AccountId. Borrowed string lookups
are supported at caller and persisted foreign-id codec boundaries; identity
remains byte-exact and wire JSON stays unchanged.

`core/query.rs::QueryPosition` owns the signed request position and checked
conversion from unsigned search cursors. Response positions and positional
search cursors use u64 end to end; negative response positions fail decoding.
Anchored contact/calendar validators also retain the unsigned domain. A
search cursor that names no account (a primary cursor minted before every
JMAP id named its account) is refused and restarts paging, see
"Owner-qualified ids".

## Internal method dispatch

Every JMAP method is a self-describing struct implementing `JmapMethod`:

```rust
pub(crate) trait JmapMethod: Serialize + Send {
    const NAME: &'static str;       // "Email/get"
    type Cap: Capability;           // capability::Mail
    type Response: DeserializeOwned; // GetResponse<Email<Get>>
}
```

Method metadata is owned by the object, not restated at each method. One
`data_types!` table in `lib.rs` lists every data type once with its wire name
and owning capability; it generates `DataType`, its `parse`, `Display` and
`DataType::capability_uri`, and a per-type metadata entry (capability alias plus
`ObjectMethods`, the standard `<Type>/get`, `/set`, `/changes`, `/query`,
`/queryChanges`, `/copy`, `/parse`, `/import` and `/validate` names). Known types
resolve their capability even when their feature is off, so `Blob/lookup`'s
`using` list still works; types with no owning capability (`MDN`, `FileNode`)
and unknown extension types resolve to none. Each `Object` impl invokes
`object_metadata!(Kind)`, which sets `Object::DATA_TYPE`, `Object::Cap` and
`Object::METHODS` from that table. The `define_*_method!` macros take only the
method struct and the object, and read `NAME` and `Cap` from the object's
metadata. Object protocol identity does not decide cursor scope: Email and
EmailDelivery both invalidate the Email scope, and that routing stays in the
account layer.

`/parse` is the one deliberate exception for capability: parse sub-capabilities
(for example `ContactsParse`) are method-specific and do not redefine the
object's own capability, so `define_parse_method!` takes its capability
explicitly while deriving its name and property type from the object.

Adding a new method: define a struct, use `define_get_method!` / `define_set_method!` etc. Adding a new object type adds one row to `data_types!`.

`Request` takes one `SessionState` snapshot when it is constructed. Its
`maxCallsInRequest` guard and HTTP `apiUrl` come from
that snapshot; its account id comes from the selected capability handle, which remains attached through send. It refuses the first call
that would exceed the limit, before serializing or appending that method. The
guard covers tuple batches, explicit result-reference flows, and WebSocket
requests through the same `call` door. HTTP request-size enforcement and
WebSocket frame-size enforcement use the request session snapshot; both refuse
encoded requests exceeding a positive advertised `maxSizeRequest`. HTTP send
raises `RequestSizeLimit` for an oversized encoded request;
`send_methods_within` returns `Ok(None)` when the request exceeds either the
caller-supplied bound or the snapshot's positive advertised bound.

`core/session.rs::CoreLimits` interprets all core limits once per immutable
session, including a cached validation result. `SessionState::derive` eagerly
initializes that cache before an installed session configures its transport or
becomes visible. The cache lives on `Session` so bare protocol handles, account
validation, upload readers and concurrency fan-outs all share it. Requests retain
their session snapshot through send, including its cached limits.

Positive call-count and request-size bounds retain three states:
`Unadvertised`, `Invalid`, and `Advertised(NonZeroUsize)`. Only the advertised
state enforces a bound. Core object limits also validate as positive values;
`ObjectLimits` carries `NonZeroUsize` through the account layer. Bare protocol
handles use a conservative one-object batch for an unusable object limit.
Upload size retains an advertised zero as an empty-only limit, and concurrency
zero selects an explicit serial lane. Omitted upload size imposes no bound on
bare protocol uploads; account opening still refuses the missing required field.

The wire `CoreCapabilities` keeps `Option<usize>` to preserve missing fields.
The cache also preserves the absent / malformed / present capability split.
Missing core is `SyncState(CapabilityChanged)` / `RestartAccount`; malformed
core or omitted required members, and zero positive bounds, are
`Protocol(ContractViolation)`. Missing concurrency or collation algorithms is
also a contract violation; zero concurrency and an empty collation array are
valid. Cached errors remain data until `sync/error.rs` maps them, so deriving a
snapshot cannot turn an absent core capability into the wrong recovery class.
Account opening checks that result before seeding or foreign probes. Direct
protocol requests can still use incomplete sessions and enforce only usable
advertisements, without misreporting a bad session as a local request error.

The method-generation macros are crate-private. They are re-exported
inside the crate root only so sibling modules can keep the existing
`crate::define_*` call sites without exporting macro names to consumers.

## Internal request/response flow

```rust
let mut request = client.build();
let handle = request.call(EmailGet::new(&account_id))?;  // typed CallHandle<EmailGet>
let mut response = request.send().await?;
let result = response.get(&handle)?;  // compile-time safe extraction
```

`CallHandle<M>` validates call_id and method name. A successful response with
the wrong echoed method name is rejected and maps to
`Protocol(ContractViolation)` at the account boundary. `Response::get()`
returns `Error::Method` for JMAP method-level errors.

**One call, several answers.** RFC 8620 s3.2 lets one call produce several
responses under its call id, but only the implicit ones its own arguments ask
for. `Request::push` stamps that per invocation from the serialized arguments
(`CallHandle::implicit`, an `ImplicitSlot`): `EmailSubmission/set` with
`onSuccessUpdateEmail` or `onSuccessDestroyEmail` gets an implicit `Email/set`
in the call's own account (RFC 8621 s7.5), `<Type>/copy` with
`onSuccessDestroyOriginal` gets an implicit `<Type>/set` in `fromAccountId`,
guarded by `destroyFromIfInState` (RFC 8620 s5.4). Any other call has no
implicit slot. The first read of a call id moves every answer under it into
one group and judges it (`core/response.rs::judge`): the first answer is the
call's own (a lone wrong-named one stays `UnexpectedMethodResponse`); a trailing
answer is attributed only after an explicit success under the expected name,
and only as the one answer of a declared slot, either named for it or an
anonymous `error` plausible for it (a `stateMismatch` on an unguarded implicit
call can only be a second answer to the explicit one). A call answered more
than once, or with an answer that could be a second answer to it, is
`Error::CallContradicted` for every read of either slot, sticky; an implicit
slot answered twice by name contradicts only the implicit read, so a proven
submission keeps its proof while the Sent filing is uncertain. Whichever answer
the server sent first never decides the outcome: an Outlook user whose guarded
write the server both refused and accepted expects it to reconcile.
`Response::get_method` reads the implicit slot, held to the slot's account for
the echo check and for refusal history; a handle that asked for no implicit `M`
has none (`CallNotFound`). Each slot is read once, then `CallNotFound`.
Contradicted groups never touch refusal history.

Per-id accounting uses `core/answer.rs::IdAnswer<T>` across set, copy,
import, upload, parse and read responses: `Ok`, `Refused`, `NotFound`,
`Unanswered` or `Contradicted`. An id answered in more than one lane (success
and refusal, success and `notFound`, refusal and `notFound`) is `Contradicted`
and surfaces as `Error::IdContradicted`, which the account layer classifies
exactly like an unanswered id of the same direction (`Protocol(PartialResponse)`,
acknowledged, guarded writes narrowed to non-idempotent): a provider that
contradicts itself proves neither outcome, so creates and guarded writes
reconcile and reads retry, and neither the success nor the retained refusal is
reported. A read id carried by more than one `list` row is `Contradicted` too
(`Lanes::repeated_success`): two rows can differ, and list order must not decide
which object a caller shows or writes. `GetResponse::answer`, `read_answers`,
`single_get::require_one`, hydration reconcile, the thread member read and the
search thread projection apply it. A repeated `notFound` entry is still one
declared miss, since its copies cannot disagree. No one-id reader takes a row
without correlating it: there is no uncorrelated `pop` on `GetResponse`.
Raw map iterators (`created_ids` and kin) bypass this algebra.
A refused set's notFound retains its typed SetError for the account's absent-target policy. Only explicit notFound entries establish a miss;
an omitted Blob/copy or parse entry is unanswered, never a terminal missing id.
A Blob/copy response naming different source or destination accounts is a
ContractViolation, not a blob-format ParseFailed error.
An enterprise Outlook user expects uncertain writes to reconcile rather than be
reported as proven failures. Successful objects still need usable identities:
`require_created_id` validates a returned object, not whether its request was
answered, and remains separate.

`Request::call` stamps the method name, read/write kind and serialized state
guards on its handle. Typed response extraction transfers those facts to the
response, including HTTP and WebSocket paths. Per-id error translation reads
them directly; callers no longer restate method names or conditionality in
a per-caller mapper. Implicit Email/set responses have their own method identity
and no explicit state guard. Bulk read correlation accepts only submitted identities, keeps the first returned
object for an id and repeats its observation for repeated submissions. PIM page
adapters deduplicate requested ids and project their results in query order;
unrelated or id-less rows cannot create unsolicited contacts or events. Filter
listings likewise project only their correlated query hits.
Read consumers use the same answer algebra while
retaining operation policies: a vanished thread member needs no expunge, and
an unresolved query hit must not silently truncate a listing. Raw list and
failure iterators remain available for whole-response processing.

`SetResponse::create_errors()` and `update_errors()` iterate every `notCreated`
and `notUpdated` entry with its creation id or object id, so a batch caller can
report each failed object instead of whichever entry hash order surfaced first.
Per-id callers use `created()` / `updated()`. There are no first-error helpers.
An activation-only Sieve request first reads the script and uses that state
as its `ifInState` guard. The set submits no update map, so any `notUpdated`
entries are a contract violation. The diagnostic retains all unexpected ids.

A `Blob/upload` `notCreated` entry decodes as a typed `SetError` and surfaces
as `Error::Set`, so its `type` (`overQuota`, `tooLarge`, a vendor type kept as
`Other`) reaches error translation instead of a debug-formatted
`NotParsable` string.

`PrincipalPatch` membership setters are latest-setter-wins. `alias` / `member`
write an escaped `aliases/<token>` or `members/<token>` PatchObject path and
clear any pending whole-list replacement of that property; `aliases(..)` /
`members(..)` replace the whole list and drop every pending path under it. An
administrator's last edit therefore supersedes the earlier one rather than the
patch carrying an overlapping, invalid pair.

What the per-member path operation means on the wire is an unresolved
admin-dialect question. `aliases` and `members` are server-admin dialect
properties, not RFC 9670 fields (RFC 9670 defines neither), and the dialect
models them as arrays on read, create and whole-list patch, while the
per-member setters write object-set style `<property>/<token>: true|false`
paths. RFC 8620's object-set removal rules do not establish this dialect's
contract for those paths, so the existing boolean operation is kept until it
is known; switching `false` to `null` alone would leave the array-versus-path
mismatch in place.

## Transport

There is one JMAP transport, `ReqwestTransport` over `bifrost-net`, and
`Client`, `Request`, `Account<C>` and the sync registry are concrete over it.
A consumer chooses the HTTP stack by injecting a `bifrost_net::Net`
(`JmapAccountFactory::with_net`); nothing else is pluggable. The crate once
carried an `HttpTransport` trait (with `SseTransport` and `BlobTransport`
beside it) whose only non-reqwest implementors were test doubles. Those
doubles sat above bifrost-net, so each restated net's status contract, and one
classification branch existed only for their evidence-free errors. Tests now
script the wire beneath the production transport instead (see Testing below),
and every `TransportError` carries its provenance by construction:
`TransportCause::Net` (the net error) or `TransportCause::Local` (a
`LocalFailure`), never neither.

- `ReqwestTransport` doors: `api_request` / `api_request_measured`, `upload`,
  `download` / `download_measured`, `download_stream`, `get_session` and
  `open_sse`.
- `ClientBuilder::connect` probes the RFC 8620 origin-rooted
  `/.well-known/jmap` URL first. If the configured base has a path, only an
  origin 404 triggers a second probe below that path. Other origin errors are
  preserved, and a successful HTTP response is parsed as the origin session;
  a malformed body does not trigger a path fallback. The URL that succeeds is
  retained for session refresh. Query and fragment components do not take part
  in discovery.
- `open_sse` - EventSource, with `last_event_id` support.
  `Client::event_source()` and everything in `event_source/` (WHATWG-conformant
  SSE parser plus stream driver, hermetically pinned) are `pub(crate)`: they are
  internal surface, not published API, and are kept built and tested even though
  the `sync/` Account impl does not call them. The reason they are built at all
  is that eventSourceUrl is a mandatory RFC 8620 session property, unlike the
  RFC 8887 WebSocket extension `sync/` push relies on. Wiring EventSource in as the sync-layer
  push fallback for servers without WebSocket push is tracked in
  `reference/jmap/DEFERRED.md`. The long-lived SSE response explicitly suppresses
  the ordinary JMAP request deadline while retaining response-header and body
  inactivity bounds.
  Each `{types}` occurrence expands the same requested list. `None` expands to
  `*`; an explicit empty list is rejected because RFC 8620 requires either `*`
  or a comma-separated list of type names. Each type name is encoded at its
  substitution position, so dot-only path components cannot navigate and
  reserved characters cannot add template delimiters.

  The stream driver's failure policy is per-case, not uniform. An undecodable
  `EventType::State` payload ends the stream, because the payload was
  authoritative and only a reconnect from `lastEventId` replays it; an
  undecodable `calendarAlert` and an unrecognised event name do not, because
  nothing downstream regenerates an alert and terminating would let one
  non-authoritative payload livelock the whole push lane. A parser error (the
  1 MiB `MAX_EVENT_SIZE` cap) ends the stream unconditionally, and not because
  the framing broke: the parser always resynchronises - every error site
  discards to the next blank line and returns to `Init`, and `discard(..)`
  deliberately preserves `last_event_id`. It ends because of what the discard
  destroys. The block may already have accumulated `data`, and delivering the
  next block's checkpoint would let a consumer resume past a state change it
  never saw. Every failure is yielded either way. The cap error is a
  `TransportError::limit_exceeded` (`LocalFailure::LimitExceeded`), which the
  error boundary classifies `Internal(LimitExceeded)`: the cap is this crate's,
  not the protocol's, so the server broke no rule, and a reconnect replaying
  the same block from `lastEventId` trips it again, so it is not a network
  fault to retry either.

  Flattening is `PushObject::decompose` (`crate::PushBlock`: notifications
  plus one merged `PushStateChange`, the payload type the WebSocket decoder
  also reads), shared with the WebSocket sync lane. Flattening a push block emits the token-free notifications (`CalendarAlert`,
  `EmailPush`) first, in wire order, and the merged `StateChange` last, because
  only the state change carries the block id a consumer checkpoints. Interrupted
  processing can therefore only replay, never skip. The accepted consequence is
  that a block containing ONLY alerts advances no checkpoint, so after a
  reconnect the server resumes from the last checkpointed position and those
  alerts are delivered again. Repeated calendar alerts across a reconnect are
  expected, not a defect; closing the gap would mean giving an alert a
  checkpoint position of its own, which reshapes the notification type and its
  wire contract.

  Exempting a "content-free" overflow so a megabyte keepalive comment could not
  kill a working stream was tried and rejected; it is unsound in the unsafe
  direction and should not be rebuilt. The verdict is not computable where the
  cap trips, because the block is not over: an oversized comment (or `event:` /
  `id:` / unknown field name) ahead of a valid `data:` line looks content-free
  at the trip point, and then `discard(..)` consumes that `data:` line too - a
  state change destroyed while the code reports nothing lost. Deferring the
  verdict to the terminating blank line needs data scanning, `id` preservation
  (`discard(..)` also swallows a later `id:`, so the next event would carry a
  stale resume token), a discard budget plus EOF policy for a blank line that
  may never arrive, and a stream EOF branch that currently exits without asking
  whether an overflow is pending. That is far more machinery than surviving an
  over-1 MiB comment line is worth, and nothing suggests such comments are a
  normal interoperability requirement.
- `ReqwestTransport` uses the pooled HTTP client in `bifrost-net`.
  It owns the credential used by HTTP, SSE and WebSocket; HTTP and SSE share
  authorization preparation, and WebSocket reads the transport credential and
  retains its one-shot bearer refresh retry.
- `download_stream` is the incremental download door. `Client::download_stream(blob, max_bytes)` yields
  byte chunks and records request-local inbound traffic as they are polled.
  Production uses net's `send_streaming` with JMAP headers and authorization,
  without the total request deadline. Both buffered production download doors
  collect this same path with a separate 512 MiB blob ceiling, independent of
  net's 64 MiB JSON buffer ceiling. Streaming callers supply their own ceiling;
  the first chunk exceeding it fails with a local limit error and terminates
  the stream. Earlier chunks are incomplete data and must be discarded on error.
  The engine-facing
  blob and raw-message facades consume this incremental door with the separate
  512 MiB ceiling. Each transport chunk becomes one batch; one prior chunk is
  held while polling its successor so the final successful batch can carry
  `PageBoundary::Final`. The facade takes request-local byte-count deltas per
  chunk, and a raw read's
  `Email/get` bytes are charged to its first chunk batch (or its empty final
  batch). A body error ends the stream without `Done`, so consumers discard
  any prefix already received.

- The configured total request deadline applies to the API request and the
  initial session fetch. Blob uploads and downloads explicitly call
  `without_timeout()`: upload sizes and bandwidth caps can make a complete
  transfer take longer than the small JSON request deadline, while bifrost-net
  still enforces its response-header and body-inactivity bounds. EventSource
  uses the same no-total-deadline policy for its long-lived stream.
- `Client::with_transport(transport, session, session_url)` - test-only construction over a pre-built transport and session, skipping discovery. The session URL is required and rejected when empty (`Error::InvalidUrl`, the caller's fault): a client built without one could never re-fetch its session, so `refresh_session` was a silent no-op against the wrong (empty) URL.
- WebSocket rides the same transport's credential and net.

The session and everything derived from it (`apiUrl`, cached core limits, and
the upload / download / EventSource templates parsed into `URLPart`s) live
together in one `Arc<SessionState>` behind a single lock. RFC 8620 §2 lets any
Session property change, so `refresh_session` republishes the whole derived set
atomically; readers take one `session_state()` snapshot and build a whole URL
from it, so a concurrent refresh cannot splice two sessions into one request.
Every template comes from the server's session object, so one that does not
parse (an unbalanced or unknown template variable) is
`Error::MalformedSessionUrl` naming the session property (`uploadUrl`,
`downloadUrl`, `eventSourceUrl`), not the caller's `InvalidUrl`. The upload
template parses against its own variable set (`blob::UploadParameter`), which
admits only `accountId`: an upload has no blob id, name or type yet, so a
`uploadUrl` naming `blobId`, `name` or `type` is refused as
`MalformedSessionUrl` rather than expanded with those variables silently
blanked. `URLPart::parse`
itself returns a bare description because it cannot know who wrote the
template; `SessionState::derive` attaches the property.
A template that parses must also be an absolute `http` / `https` URL with a
host, checked on a probe expansion (each variable replaced by one unreserved
character) so a legitimate level-1 template, including one whose host label is
a variable, is never refused; `apiUrl` gets the same absoluteness check
unexpanded, naming `apiUrl`. The download template and `apiUrl` are checked
eagerly, because the account uses them throughout. `uploadUrl` and
`eventSourceUrl` are parsed with the session but a failure is only stored:
`upload_url()` and `event_source_url()` return a `Result` and raise
`MalformedSessionUrl` naming their property at use. Ruling: an enterprise
Outlook user whose server mis-advertises its upload template expects mail,
contacts and calendars to keep working, so the session opens and each upload
is refused as the provider's contract violation (`Protocol(ContractViolation)`
at the account boundary). `attachment_upload` is advertised only when the derived session's upload
template is usable. An Outlook user expects the attachment action to be offered
only when the current account can upload. Direct upload calls still report the
provider's contract violation; the rest of the account remains usable. Likewise a server whose EventSource template this crate
cannot parse can still be opened for sync, which never touches EventSource.
At the sync boundary, a method response whose `sessionState` differs marks the
client stale and advances a watch generation. The always-driven scope lifecycle
stream selects on that generation and terminates promptly with
`SyncState(CapabilityChanged)`, causing the engine to reopen
the whole account. An in-place refresh is insufficient there because the
existing `JmapAccount` has already frozen limits, capability flags, primary and
foreign account routing, and push topology from the old session. The watch wakes
the lifecycle poll pause immediately, so stale derived URLs are not used for
another poll interval after divergence.
Concurrent `refresh_session` calls serialize their fetch and install, so the
first fetch cannot finish last and overwrite a later fetched session.
`refresh_session` exists but no sync path calls it - the flag latches false for
the life of a client, and a fresh client (with a freshly fetched session) is
what clears it.

Values substituted into upload and download URI templates use `bifrost_net::url`
path-component or query-value encoding according to their substitution position.
Complete `.` and `..` path values are double-escaped to survive WHATWG
normalization; query dots remain literal. Other values are percent-encoded per RFC
6570 §3.2.2 simple string expansion - everything outside ALPHA / DIGIT / `-` /
`.` / `_` / `~`. A deny list is not
sufficient here: `+` in a query-position `{type}` would otherwise decode
server-side as a space, turning `application/ld+json` into `application/ld json`.

`Client::primary_account::<C>()` returns `Account<C>` and
`Account::build()` returns `Request<C>`. Their ordinary `call` doors and
request tuple batches require methods with `Cap = C`. There is no generic
primary-account fallback or production account-id override: selecting Mail
cannot silently address the Calendars primary, or vice versa.
`Client::build()` constructs an accountless Core request for Echo and
PushSubscription. An account-bearing Core method needs an explicit account's
`core()` view, including Blob/copy, which does not require the Blob extension.

An account serving several families supports `view::<D>()`, checked against
that exact account in the session. A matching `primaryAccounts` entry also
proves selection when an older server omits the optional account block.
`Request::call_as` is the explicit cross-family batch door: it checks the same
account against the request's frozen session before appending the method.
A failed view or cross-family call is a local `AccountCapability` refusal,
mapped to `Unsupported(operation)`; it never switches to D's primary account.
Shared submission therefore retains the shared mailbox's account id. Composed
send and draft workflows also require a Mail view of the selected Submission
account before changing Email objects. An enterprise Outlook user expects a
draft and its eventual submission to remain in one mailbox namespace.


A contact `update` that carries `address_book_id` moves the card by replacing its whole `addressBookIds` map with `{target: true}` in the same `ContactCard/set` as the field edits, with no prior read. A JMAP card can sit in several books while `ContactCard` reports one (the smallest id), and an enterprise user who moves a contact expects it in the target book only; clearing just the reported book would leave the others, and the card could keep reporting an old book after a "successful" move. The server applies the replacement atomically, so no stale read can leave a membership behind; a caller version still rides as `ifInState`, and with none the replacement removes memberships added concurrently, which is what a move means. A destination equal to the reported book on a multi-book card therefore drops the other books: callers leave `address_book_id` unset for an edit that is not a move. A vanished card surfaces through the set's `notUpdated` as `NotFound(Contact)`.

The contact projection follows RFC 9553's current object shape: postal fields
are `AddressComponent` entries under `Address.components`, and job titles are
separate `Title` objects linked to an `Organization` by `organizationId`.
The accepted component kinds are exactly the projected ones: the street-line
kinds and `locality` / `region` / `postcode` / `country`. Any other kind returns
`Unsupported`, including kinds RFC 9553 does define (`district`, `subdistrict`,
`separator`) but the shared contact address has no field for, so a recognized
component is never accepted and then dropped.

The two halves of the card projection fail differently, and a consumer sees
both. Postal addresses REJECT: an unplaceable component kind fails the whole
card as `Unsupported`, because a recognized kind with no shared field would
otherwise be accepted and then dropped out of a value whose parts only mean
anything together. Everything else - emails, phones, notes, media, the name -
SKIPS: an entry whose required string is missing or whose value is not an
object is discarded and the rest of the card is returned. So a `ContactCard`
may carry fewer emails or phones than the server holds, with no signal that
one was dropped; these are unordered multi-valued collections where one junk
entry says nothing about the others, and failing the contact over a single
malformed phone would cost its name and its addresses too. Surfacing skipped
values would need a per-value failure lane on the shared `ContactCard`.

RFC 9553 `pref` is a 1-100 RANKING in which the lower number is the more
preferred entry, not a boolean spelled `1`. The email / phone / address
projections therefore mark as primary the entry with the LOWEST rank
present, ties resolved by position, and none at all when no entry carries
one - an absent `pref` is least preferred, never promoted. Reading
`pref == 1` reported no primary for a card whose best address was ranked
`10`, and several primaries for a card that ranked two entries `1`. A value
outside 1-100 is not a ranking and reads as absent, so `pref: 0` cannot
beat every legal rank. Writes accept at most one primary in each collection.
Explicit email and phone labels use JSContact's `label` when the value is
neither a standard context nor a supported phone feature. Custom postal
labels have no Address carrier. A formatted address uses `full`, including
when no structured components were submitted. Create and update refuse the
whole payload before I/O with `field_violations` for unsupported postal labels,
competing primaries, or a raw-photo set or clear. An Outlook user copying a
contact can resolve the exact fields that the destination cannot preserve.
`contact_create_preflight` answers that refusal without the write: the same
Account-level `route_container` the create takes (so an unheld share or a
missing contacts family refuses alike), then `prepare_create`, with no request.
Card reads project media as `photo_url` and never fetch bytes, so `photo` is
`ContactPhotoState::NotRead`.

The sync request helpers take capability-scoped `Account<C>` / `Client`.

## Testing over a scripted wire

Tests drive the production `ReqwestTransport` over
`bifrost_net::test_support::scripted_net`; a server double (crate-private
`test_wire`) answers each request the wire received with a wire outcome - a
status, headers and a body, or a connection failure - and never with a
transport error. Retry, replay policy, 401 recovery, the concurrency gates and
the byte meter between the script and the assertion are therefore production
code, and no double restates net's status contract: a 429 or 5xx reaches the
JMAP layer as `RateLimited` / `RetryBudgetExhausted` because net produced it.
Test clients default to `RetryPolicy::disabled()`, so a scripted failure
surfaces once. A server answering from the request (echoing call ids,
branching on the method) uses `ScriptedDispatch::responding`; a door a double
does not serve panics, as an exhausted script does. The engine-facing
`JmapAccount` is reached the way a consumer builds it:
`JmapAccountFactory::with_net` over a scripted net opens a whole account
whose session discovery, open probes and later `Account` doors all cross the
scripted wire. Only the WebSocket push lane keeps a seam of its own
(`sync/push.rs::PushTransport`), because its frames do not cross the HTTP
dispatch a scripted net replaces. The lane's dial does: a scripted net records
and refuses every upgrade dial, so the account's push stream can be polled to
its outcome without a socket.

The capability snapshot is checked against the doors in both directions.
`sync/capability_contract_tests.rs` proves every `false` flag refuses without
wire contact on a hand-built account. `sync/capability_true_direction_tests.rs`
opens accounts through the factory (so flags and registry families come from
one discovery), destructures `PimMethodSupport` exhaustively so a new flag must
be classified there, and drives every `true` flag through a strict per-door
plan to a milestone call answered `forbidden`, asserting the fields that carry
a flag's meaning (`sentAt`, `holduntil`, the send batch's back-reference). The
push lane's milestone is the dial. Omission fixtures pin family independence:
a zero `maxDelayedSend`, a shared account without Submission, and send-as with
no primary Submission.

## Protocol test layout

Wire tests live beside the object or core module they exercise, usually in a
`wire_tests.rs` child module. Query, set, session, response, transport and request
envelope tests therefore follow their production owners rather than a crate-wide
review ledger. `core/test_support.rs` contains only the minimal object and method
doubles shared by the core tests; the request transcript suite owns its own
scripted server.

Feature-local tests inherit the owning module's feature gate. Calendar and
contact membership, extension and query contracts run independently rather than
requiring unrelated feature families. Root `data_type_tests.rs` and
`push_tests.rs` cover types defined at the crate root. The small
`wire_contract_tests.rs` keeps the cross-object empty-patch and create-default
invariants together. Method-macro contracts live beside `core/method.rs`;
the specialized-method tests pin wire names and explicit capability exceptions,
not duplicate production metadata tables.

## Module pattern

Every JMAP object type under `crates/jmap/src/<type>/`:

- `mod.rs` - struct with `<State = Get>` phantom, Property enum, method struct definitions via `define_*_method!` macros.
- `get.rs` - getters on `T<Get>`, GetObject impl.
- `set.rs` - builder methods on `T<Set>`, SetObject + SetObjectCreatable impls.
- `query.rs` - Filter/Comparator enums, QueryObject impl.
- `helpers.rs` - `impl Client` convenience methods.

## Two data models

**Typed structs** (Mailbox, Calendar, AddressBook, etc.): serde derive, `Field<T>` for nullable properties. Their closed property vocabularies are declared through `core::method::define_property_enum!`, one table per enum giving each variant its wire spelling once; serde and `Display` both read that table, so the two cannot drift.

Date setters on `EmailCreate` (`sent_at`, `received_at`) and `EmailImport`
(`received_at`), Email and EmailSubmission date filters, VacationResponse dates
and PushSubscription expiry take `jiff::Timestamp`. There is no epoch-substituting
integer conversion. `send_message` sets `sentAt` from
`SendRequest::origination_date` (refused before any request when out of range,
see `SendRequest::resolve_origination_date`) and leaves it to the server when
`None`. `draft_send` with an origination instant sends a staging Email in the
draft's place, since RFC 8621 makes a stored Email's Date immutable: the draft
is downloaded, its `Date` set to the instant and its `Message-ID` minted fresh,
and the result imported (no `$draft`, in Drafts, carrying the linkage keyword
`$bifrost-sent-for-<sha256 of the draft id>`) and submitted in ONE request, the
import guarded by the Email state that proved the draft live, the submission
by the EmailSubmission state read before that. The draft is destroyed once the
send is accepted; a failed retirement rides `SendReceipt::draft_discard`. A
DKIM-signed draft, or a call with no instant, submits the stored Email as it
stands. There is no claim on the draft: every door reads the linked staging
Emails instead. `draft_send` reads them first, and a pending or final
submission naming one completes that earlier send (retiring the draft, never
submitting again), so a lost answer finishes on the outbox's next replay;
`draft_update` refuses a draft whose staging Email was sent and
`draft_discard` removes it as a leftover; both remove unsubmitted staging Emails
first under the state they read the draft at. A staging Email is submitted only
by the request that imported it. Accepted limits: a server that forgets
accepted submissions, a non-bifrost client sending the draft, and a staging
Email whose Sent filing failed being destroyed by a concurrent discard or edit
between that door's submission check and its guarded destroy (the window every
send cleanup has), which erases the evidence and lets a surviving draft be sent
again. A repaired import (RFC 8621 s4.8) is what goes out, as for any stored
draft. `crates/jmap/src/sync/pim/staged_send.rs` carries the full rules. An
Outlook user expects a queued message to carry the moment they pressed Send
and to go out once. The sync boundary validates search and vacation `SystemTime`
values before sending, refusing unrepresentable instants as Request(Malformed).
An Outlook user expects the requested date to be saved or refused, never changed
silently to 1970.

**JSON map backing** (CalendarEvent, ContactCard): `serde_json::Map` via `json_object_struct!` macro. Property enums use `core::method::define_open_property_enum!` to derive
`as_str`, `Display`, serde and `From<&str>` from one wire-name table, retaining
unknown names as `Other(String)`. Extension properties are preserved on round-trip.
Email keeps its own `email_properties!` table because header selections carry
a parsed `Header` alongside fixed properties and unknown extensions. Macro
contract tests cover closed and open wire handling without duplicating each
object's vocabulary; the two JSON-backed objects retain extension round-trip tests.

## Key types

- `Field<T>` - three-state nullable: `Omitted` / `Null` / `Value(T)`. Use instead of `Option<Option<T>>`, and instead of sentinels: an empty collection, an empty string and an epoch date are real values, never a stand-in for "clear". At a setter boundary `From<Option<T>>` maps `None` to an explicit `Null`; an untouched property stays `Omitted`. Mailbox role setters and `Filter::role` take `Option<Role>`, where `None` is the explicit null role.
- `core::patch` - the one owner of PatchObject path handling. `PatchPath::new` builds a path from literal segments with RFC 6901 escaping, so an id containing `/` or `~` cannot retarget the edit; `From<&str>` / `From<String>` accept an already-encoded path as is. `patch::insert` applies RFC 8620's no-overlap rule as latest-setter-wins: an edit removes any earlier edit on the same path, a parent of it or a child of it, while sibling paths survive. `IdSet` builds complete create-time `Id[Boolean]` sets (memberships, keywords) holding only `true` members; `IdSetPatch` edits them by per-member path (`true` to add, `null` to remove) or replaces the whole set. The generated `set_property` goes through `patch::insert`; the raw JSON-map escape hatches (`properties_mut` on `json_object_struct!` types) bypass overlap handling, and a caller writing paths through them owns RFC 8620 overlap validation.
- `Id<T>` - phantom-typed string ID: `AccountId`, `BlobId`, `State`. Available for incremental adoption.
- `Account<C>` - internal capability-scoped account view of `Client`. Use `account.build()` for scoped requests inside the crate.
- `Capability` trait - typed URIs with associated `Config` type.
- `TransportError` - crate-owned, `#[non_exhaustive]`, carries response body (`Bytes`) for ProblemDetails parsing. Its `TransportCause` is either `Net` (the bifrost-net error, classified through the shared net mapping) or `Local` (a `LocalFailure`, set only by the dedicated constructors, classified `Internal(_)`). There is no third, evidence-free state, so the shared transport vocabulary never needs an unknown-provenance kind and classification never parses a message. A passed-through 3xx from either default transport door carries net `Status` evidence and is classified as a terminal HTTP failure (see HTTP redirect handling below). Two marks exist. `LocalFailure::InvariantViolated` (`TransportError::invariant` / `invariant_with_source`) is a state impossible by construction, raised before anything was sent, and classifies `Internal(InvariantViolated)`. `LocalFailure::LimitExceeded` (`TransportError::limit_exceeded`) is a bound this crate imposes on a response the protocol leaves unbounded - the EventSource block cap or the blob download byte ceiling - and classifies `Internal(LimitExceeded)`. The central mapping never retries an `Internal` kind. Without the mark, impossible-by-construction states (an unsupported method, an invalid default header, missing credentials) were retried as network faults forever, and a tripped EventSource cap classified as a retryable network fault too.

## Capabilities

`Capabilities` enum in `session.rs` uses `deserialize_capabilities_map` to dispatch on URI key string. When adding a new capability:

1. Add struct in `session.rs`.
2. Add variant to `Capabilities` enum (with `#[cfg]` if feature-gated).
3. Add match arm in deserializer (via `try_cap!`, which supplies the malformed lane).
4. Add `Capability` impl in `capability.rs` with `type Config`.
5. Add the `session_cap_accessor!` invocation, which generates both readers.

`Session::capability_config::<C>()` is a convenience bridge (serde round-trip).
It returns `None` for a malformed block before reparsing its raw value, so a
permissive config struct cannot turn the malformed lane into a present one.
Hand-written accessors are zero-cost and primary.

### Absent, Malformed, Present - for every capability, not just core

`try_cap!` falls back to `Capabilities::Malformed(value)`, never to
`Capabilities::Other`, so a URI this crate models whose object it refuses to
parse is never reported as unadvertised. It first refuses any value that is not
a JSON OBJECT, which is not redundant with the typed parse: serde's derived
struct deserializers also accept a SEQUENCE in field-declaration order, so a
block sent as `[]` deserialized into any capability struct whose fields all
default and read as a fully advertised Present block (the calendars block sent
as `[]` was the concrete case), while `["16"]` fed the core block a
limit positionally. RFC 8620 §2 makes every capability value an object, and the
guard sits at the one door every modelled URI passes through, so the array lane
is closed for all of them at once rather than per struct. `Other` now means exactly one thing: a
URI the crate does not model. `session_cap_accessor!` generates the two readers
each capability needs from one mechanism - `x_capabilities() -> Option<&T>` for
callers that only decline to act, and `x_capability_state() ->
CapabilityState<'_, T>` (`Absent` / `Malformed` / `Present`) for callers that
have to classify. `CoreCapabilityState` is the core block's alias of that type.

The Unadvertised-versus-Invalid rule then decides per reader, and the split is
whether the account DEPENDS on the block:

- **Required.** `urn:ietf:params:jmap:core` and `urn:ietf:params:jmap:mail`.
  A malformed block is `Protocol(ContractViolation)` at
  `sync::capabilities::validate_session`, refused at open BEFORE any probe goes
  out, with the URI in the diagnostic.
  Not `SyncState(CapabilityChanged)`: nothing about this session changes on a
  reopen, so that lane buys an endless reopen loop.

  Account open requires every RFC 8620 §2 core member:
  `maxSizeUpload`, `maxConcurrentUpload`, `maxSizeRequest`,
  `maxConcurrentRequests`, `maxCallsInRequest`, `maxObjectsInGet`,
  `maxObjectsInSet`, and `collationAlgorithms`. A missing member is refused as
  `Protocol(ContractViolation)`. Zero `maxSizeUpload` permits empty uploads;
  zero concurrency limits and an empty `collationAlgorithms` array are valid.
  The request-size, call-count and object-count limits must be positive.
- **Optional.** Everything else the crate models (websocket, submission, sieve,
  quota, blob, calendars, contacts, principals, principals:owner). The family
  degrades to off, and `build` warns per malformed URI via
  `Session::malformed_capabilities()`. Push has its own arm on top of that
  warning, because a malformed `urn:ietf:params:jmap:websocket` block deriving
  `PushCapability::None` silently is indistinguishable from a server that never
  offered push. It still degrades - there is no url to connect to - but the
  reason is on the record.
- **The family gate is where "degrades to off" is actually enforced.** A
  family's enable flag is NOT `primaryAccounts` membership alone.
  `sync::factory::resolve_optional_families` reads each family's block state
  and, on `Malformed`, drops the `primary_account` handle it just resolved,
  warning with the URI and the family name. Dropping the HANDLE rather than
  only clearing the `PimSupport` flag is the point: the derived flag is
  `handle.is_some()` and every family door on `JmapAccount` reads the same
  `Option`, so one decision moves both and a live handle can never sit behind
  a `false` capability. `Absent` is deliberately not gated here - a session
  naming a primary account for a URI it omits from `capabilities` is a
  different question from one that names it and then describes it wrongly, and
  answering it in this gate would drop families off servers that work today.
  `urn:ietf:params:jmap:vacationresponse` has no typed block and therefore no
  malformed lane: `primaryAccounts` is its whole signal.
- **At the door.** `Client::connect_ws` separates the two states as well:
  `Absent` stays `Error::WebSocketNotConnected` (which maps to `Unsupported`),
  while `Malformed` raises `Error::MalformedCapability { capability }`, mapped
  by `sync::error` to `Protocol(ContractViolation)` naming the URI. Filing a
  server contradicting its own advertisement under "feature not offered" hides
  it. A block that parses but whose `url` is unusable (not a valid URI, or a
  scheme other than `ws` / `wss`) is the same kind of fault one level down:
  `Error::MalformedSessionUrl` naming the websocket capability's `url`, also
  `Protocol(ContractViolation)`, raised before any connection is attempted.

### `maxConcurrentRequests` holds across the whole client

`api_request_concurrency` bounds the WIDTH of one fan-out, but the limit
RFC 8620 advertises is on the server's view of the account's concurrent API
requests, and several call sites - a sync engine running inventory, hydration
and mutation at once, plus the fan-outs themselves - overlap. So the HTTP
transport also holds one `bifrost_net::ConcurrencyLimit` sized to the session's
`maxConcurrentRequests`: `ReqwestTransport::set_api_concurrency` is called with
every session the client installs (`connect`, `with_transport`,
`refresh_session`), and `ReqwestTransport` gates every `api_request` by it. Only
the API endpoint is gated - uploads and downloads have their own RFC limits.
Both the gate and `api_request_concurrency` read the field through
`Session::api_request_concurrency`, which reads an omitted or zero
`maxConcurrentRequests` as one, so a non-conformant session that leaves it out
gets serial API traffic rather than an ungated transport beside serial
fan-outs. An API request is a buffered `send`, so it never holds its slot past
its own return.

The cost is a new failure mode on a busy account: time queued for a slot counts
against the request's total timeout, so against a server advertising a small
limit, a few slow calls holding every slot can make queued API requests expire
as `Timeout { Unsent }` without ever reaching the wire. `Unsent` is the honest
evidence - nothing was sent, so any method may be replayed - and the recovery
mapping treats it as such. Requests sent
over the RFC 8887 WebSocket do not go through `bifrost-net` and are not gated.
`session_limits_gate_api_and_upload_requests_separately` and
`every_installed_session_updates_the_transports_concurrency_limits` pin the
separate transport gates and their session refresh.

### Upload requests honor their own core limits

Separate account operations can upload at the same time even though each
individual upload door awaits one request. `Session::upload_concurrency` reads
`maxConcurrentUpload`, using one as the serial minimum when the member is
omitted or zero. The client installs that value on the transport with each
session, and `ReqwestTransport` applies it only to upload endpoint requests.
This gate is shared across tasks using the same client. API requests continue
to use `maxConcurrentRequests`, and downloads have no upload gate.

`Client::upload_to` checks the byte length against `maxSizeUpload` before it
calls the transport. An oversized upload returns `Request(PayloadTooLarge)` with the
advertised and actual sizes, so the file body never reaches the server.
`maxSizeUpload` remains an `Option<usize>` at the protocol layer so absence is
distinguishable from an advertised zero, but account session validation
requires it, as mandated by RFC 8620 section 2: an omitted value is
`Protocol(ContractViolation)`. An advertised zero permits only an empty upload.
Attachment uploads check each chunk before copying or growing the buffer, stop
polling at the first overflow, and bound requested buffer capacity by the
advertised maximum. Caller-owned chunks and allocator overhead remain outside
that bound; the `upload_to` check still guards the transport boundary.

## Feature gates

Per-RFC features: `mail`, `calendars`, `contacts`, `blob`, `quota`. Each gates:

- Internal module declarations in `lib.rs`.
- DataType enum variants (with the `Other(String)` catch-all); the capability lookup for a known type is not gated.
- Capabilities enum variants + session accessors + deserializer arms.
- PushObject/PushNotification variants.
- Test modules.

`sync` enables neither `contacts` nor `calendars`. With a PIM feature off, the
Account layer still builds: `sync/contacts.rs`, `sync/calendar_ops.rs` and
`sync/calendar_mapping.rs` are compiled out, the factory resolves no primary
and no shares for that family, and every door of the family answers
`Unsupported(CapabilityUnavailable)` before I/O (`sync/pim_disabled.rs` stands
in for the operations the account layer names). The `jmap-calendars-off`,
`jmap-contacts-off` and `jmap-sync-pim-off` sweeps build and test the three
reduced shapes.

The Account layer under `crates/jmap/src/sync/` wires optional PIM capabilities at open. `contacts.rs` maps AddressBook/ContactCard methods onto the shared contact primitives (incl. JSContact postal addresses); `calendar_ops.rs` maps Calendar/CalendarEvent onto list/range/get/create/update/delete/RSVP/search. Create payloads stamp the mandatory top-level `@type` (`Card` / `Event`) and the `@type` on the nested RFC-defined objects (Name, EmailAddress, Phone, Organization, Title, Address, AddressComponent, Note; Participant, Location, RecurrenceRule, NDay). JSContact photo media is written with `kind: "photo"` (resource role, not a URI marker) so self-written photos read back; the read path filters on that kind.
Range queries resolve each window bound in its named zone once (when the tz database knows it), plan the window on the viewer's clock (`EventRange::window`, `reference/types.md`), and send `CalendarEvent/query` with `timeZone` set to the viewer's zone and a server-side `AND(inCalendar, after, before)` filter whose LocalDateTimes are `RangeWindow::label_cover()`: the viewer-clock labels of the window, widened across any fall-back or spring-forward transition that could put an overlapping row's label outside it and one second below the start (`after` compares event ends strictly, and a zero-length event at the window start ends exactly there). Draft-26 section 5.4 reads floating events and the filter on that zone, so a floating 23:30 is selected on the viewer's 23:30, not UTC's. The page cursor binds the filter, the zone and the planned window together, since two viewers can send the same labels. `RangeWindow::admits` then runs on the same window after hydration and prunes what the widening let in: zoned rows by the instants their projection carries, all-day rows by their date labels against the viewer's dates; it retains recurring masters and floating local times (a floating end is civil arithmetic that can disagree with the server's zone-aware duration across a transition). Queries keep master ids rather than requesting expanded occurrence ids. Common RRULE fields map to JSCalendar recurrence rules. Simple RDATE/EXDATE map through `recurrenceOverrides`. An override key is a LocalDateTime on the series `timeZone` clock, which is the shared key's clock already (`reference/types.md`, "Recurrence date keys"): on read it becomes the typed key (a midnight key of a `showWithoutTime` series is the bare date), `excludedDates` keys join `exdate` once each, a key that is no LocalDateTime is dropped and marks the recurrence `incomplete`, and two keys naming one instant mark it too. On write, recurrence keys use the same clock as the written start
(`recurrence_overrides_from_shared`). A zoneless offset start uses
`Etc/UTC` when there is no rule or `rule_survives_rekey` proves the rule
expands alike in UTC. When a genuinely written start needs its own offset
to preserve the rule, JMAP uses a verified whole-hour `Etc/GMT` zone with
the IANA sign convention (`Etc/GMT-1` for +01:00). Read-back carries the
generated zone. This preserves the wall clock and weekdays of a copied
series. If UTC equivalence cannot be proven and the offset has no supported
fixed zone, including fractional offsets, the write is refused
`Unsupported`. A supplied UTC cutoff is rendered on the selected clock.
An offset echo of the same wall time and instant keeps a stored fixed zone
when the recurrence is kept, cleared or replaced. A UTC series keeps its
clock when the default offset encoding lands on the stored pair. A recurrence
restated with that start uses the stored UTC clock for its rule and keys. A stored split-off's midnight `recurrenceId` is typed by the row's own `showWithoutTime`: draft-26 section 1.4.1 lets same-`uid` objects share an account only when each carries a distinct non-null `recurrenceId`, so no base is in the account to consult, and an instance that changed all-day mode gets a different key type from its original series slot (an accepted limit, `reference/types.md`). Patched overrides use the base's mode. A date key is written as midnight, a key both added and excluded is refused, a repeated key is written once, an RDATE period is refused `Unsupported` (an override with a `duration` reads back as an edited occurrence, not a period), and a recurrence replacement also writes `excludedDates: null`, since the read folded those into `exdate`. Unsupported outbound RRULE parts are rejected before Set construction, and the payload builders reject a failed conversion again on their own - a rule that does not convert is an error, never a cleared or omitted recurrence - so the refusal does not depend on `validate_shared_recurrence` having run first. Multiple rules, excluded rules, and unrecognized inbound recurrence components return `Unsupported` rather than being silently discarded. A patch's recurrence is read through `EventPatch::recurrence_write` (`reference/types.md`): `RecurrenceEdit::Clear` writes the rule property and `recurrenceOverrides` as `null`, and a `RecurrenceEdit::Set` with no rule and no dates (a copied read) is no edit, dropped by `update` before it plans its read. A `Set` carrying a schedule and marked `incomplete` is refused `Unsupported` before any I/O: its dates are what the read kept, and replayed after the stored keys were repaired, or onto another series, it would delete the rest; the read-time guard sees only the state being written over. `create` refuses a recurrence marked `incomplete` the same way before any I/O, even one with no rule and no dates (`reference/types.md`, "Recurrence on create").

A non-null, non-object `excludedDates` marks the readable recurrence
`incomplete`. Updates refuse to overwrite that container or move the
series clock while retaining it. An Outlook user can still see the series
and tell that its list of cancelled meetings may be incomplete.

The mapper accepts the draft-26 `recurrenceRule` object and the legacy
one-element `recurrenceRules` array. Edits use the stored spelling so that
the repeat pattern the user sees is the one the write changes. When both
spellings contain a rule, hydration and recurrence edits return `Unsupported`.
Creates and edits with neither spelling on the stored row use the singular
property. The Calendars capability has no dialect flag.

Only an absent, null or empty array of legacy `excludedRecurrenceRules` means
no exclusions. A malformed container or nonempty array makes hydration
unsupported and blocks moves to a different series clock, even with a
replacement recurrence. An Outlook user expects cancelled occurrences to
stay excluded when the series moves.

**Rule-only and end-only recurrence edits.** Both read the native event and
guard the write with its state. The patch writes only the rule property for
recurrence, so an Outlook user keeps individually added and cancelled meetings
even if their stored keys are unreadable. A rule-only edit compiles the
authored rule against the resulting series clock. An end-only edit requires
one stored rule and replaces its `count` and `until`, keeping all other native
members, including rules with fields the shared projection cannot read.
Both edits refuse multiple rules, excluded rules, and malformed recurrence
property containers. Every recurrence edit (`Set`, `Clear`, `Rule`, `End`) on
a fetched split-off row, one whose stored `recurrenceId` is non-null (readable
or not), is refused `Unsupported(OperationUnavailable)` scoped to the row,
after the read and before any write: the row is one occurrence of a series not
in the account, an Outlook user cannot change the pattern of one occurrence,
and `Clear` would report a one-off while the row stays an instance. Other
edits, delete and RSVP of such a row stay available. A written rule (on
create, `Set` or `Rule`) whose pattern does not generate the series start the
server will hold (the encoded `start` label, else the stored one) is refused
`Request(Malformed)` naming `recurrence.rrule`
(`RecurrenceRule::admits_start`; an unjudgeable pattern passes): RFC 8984
would add the start as an extra occurrence, but an Outlook user asking for
every Tuesday from a Monday start does not expect a Monday meeting. A stored
series of that shape still reads. A `Set` rule's UTC `UNTIL` in the second
pass of a fall-back hour is refused `Unsupported` (its wall label would
resolve an hour early); a first-pass one is written as its label.
The edited-occurrence guard below applies to the encoded change. A rule-only
edit with `start` or `is_all_day` refuses when stored dates exist. An end-only
edit refuses those fields even if they echo the stored values. A DATE cutoff
is inclusive through the last nanosecond of that day on the series clock.
That end-of-day label projects back as a DATE cutoff. Cutoff conversion refuses
unknown zones and wall times in folds or gaps.

**Edited occurrences (`recurrenceOverrides` PatchObjects).** The reader and
writer share the ignored pointer prefixes from JSCalendarbis-10 section 4.3.4
and JMAP Calendars draft-26, plus RFC 8984 exclusions for legacy properties.
This includes `participants/*/calendarAddress` and descendants, matched on
decoded pointer tokens. This keeps the occurrence Outlook users see aligned
with the one the server uses. Classification uses the effective members: `excluded: true` alone is an EXDATE, no effective member is an RDATE, and anything else is a patched occurrence. `excluded: true` with an edit beside it is malformed and refused, not resolved in favour of the exclusion. `recurrenceOverrides` absent or `null` is no overrides; any other non-object refuses the event. A patched occurrence projects as an event of its own (`series_from_jmap`): the master minus its series-only properties, `start` seeded from the override key (a title-only edit keeps the occurrence's own start), the PatchObject applied atomically (pointer tokens decoded `~1` then `~0`, a malformed escape, a missing or non-object parent, a pointer into an array, or a pointer inside another one in the same patch refuses), a missing `start` refused, then the ordinary projection. Its id is `{native}#{key}`, the shape bifrost-caldav mints for an override VEVENT (a JMAP `Id` holds no `#`, so the first `#` splits it); `native_id` and provenance stay the master's, `recurrence.recurrence_id` is the typed key on the SERIES' clock and mode (an override patching `timeZone` or `showWithoutTime` moves the occurrence's start, not its key), and it carries no rule, RDATE or EXDATE. The master keeps its rule, RDATEs and EXDATEs; the patched keys are not folded into its EXDATE. A series projects all-or-nothing: an occurrence that cannot be projected fails the series, because a master handed back without its exception expands a meeting into the slot the exception moved it from. The range lane admits a series when its master or any occurrence is admitted and then emits every occurrence with it; search applies its cancelled filter per row (its rows are lookup hits, not a placement view) and never writes a synthetic EXDATE into the master. `get` of a bare id returns the master (series details, validated with its occurrences); `get` of `{native}#{key}` reads the master and returns that occurrence on its own, even beside a malformed sibling, and a key the series no longer holds as a patched occurrence is a `NotFound` with `AbsenceEvidence::Local`. Update, delete and RSVP of an occurrence id write that occurrence alone (`update_occurrence`, `delete_occurrence`, `rsvp_occurrence` in `calendar_ops.rs`): the id names no JMAP object, so each reads the master, requires the key to still be a patched occurrence (otherwise the same local `NotFound` as `get`, scoped to the occurrence id), compares a caller version with the read (a mismatch is a conflict), and replaces the one entry `recurrenceOverrides/{key}` whole, pinned to the read's state with `ifInState`; per-item refusals name the occurrence id. Writing the entry whole keeps the wire free of pointers nested in a pointer-keyed map, and the edit is folded into the stored PatchObject on our side (`compose_override`: an edit at or above a stored pointer replaces it, one inside a stored pointer's value is applied to that value, anything else is added, so a `null` stays in the entry and removes the inherited value). An update encodes the shared patch with the ordinary encoder against the occurrence's effective object; it refuses before I/O a recurrence change (an Outlook user cannot change one occurrence's pattern either), and after the read a calendar move, a visibility change (RFC 8984 has the server ignore `privacy` in an override) and a changed attendee list (the whole-map attendee encoder would pin a participant map on the occurrence and stop later answers to the series reaching it); each of those equal to the occurrence's own is an echo and dropped, as is a location equal to the projected one (the projection carries one name, and writing it back would replace the whole `locations` map) and an unrequested `showWithoutTime` equal to the effective one; an edit with nothing left writes nothing. A delete writes `{"excluded": true}`: RFC 8984 s4.3.5 removes an excluded override from the set whether the rule generates its key or the override added it, so no rule expansion is needed; like a series delete it sends no scheduling message. An RSVP chooses the participant from the occurrence's effective participants and writes its status into the entry even when it equals the inherited one (the user answered this occurrence, and a later series answer must not change it), with the series reply rule for `sendSchedulingMessages`. The writer discards ignored stored pointers when
replacing an entry and refuses edits at ignored pointers. The series-edit
guards below do not judge an occurrence write. A series edit fails with
`Unsupported` when the series holds a patched occurrence or unclassifiable
override data and the patch changes the effective value of `start`,
`timeZone`, `showWithoutTime`, either rule property, `recurrenceOverrides`,
`locations` or `participants`. These changes can rebase occurrence keys or
invalidate pointers into maps. An Outlook user editing the series expects a
moved meeting to stay moved. A duration-only edit or unchanged echo passes.

Calendar updates read the stored event or occurrence master and pin the
write to its state with `ifInState`. A differing caller version conflicts
before the write. With `isOrigin` false or absent, draft-26 sections 5.4 and
5.9 allow personal edits such as availability. A patch with an organizer-only
field fails as event-scoped `Unsupported`. Outlook attendees can adjust their
own availability and answer through RSVP. Organizer projection requires an
enabled `owner` role, so a disabled role cannot mask the organizer.

Single-contact reads and raw single-event reads (including event update and
RSVP pre-reads) correlate the requested id before projection. An explicit
`notFound` maps to scoped `NotFound(Contact)` or `NotFound(Event)`; a response
that omits the requested id from both `list` and `notFound` maps to retryable
`Protocol(PartialResponse)`. Unrelated returned objects cannot satisfy the read.
Inbound calendar durations count each week as seven days, for timed and
all-day events alike. A timed duration follows RFC 8984 section 1.4.6: its
whole days are added to the start wall clock, then its time part as exact
elapsed time to the instant that wall clock resolves to in the event
`timeZone` (compatible disambiguation: a fold takes the earlier instant, a
gap moves forward by its length), read back in that zone. The days count from
the WRITTEN wall clock, not the resolved one, because RFC 8984 adds them to the
LocalDateTime before resolving it and a JMAP server computes the end that way:
Oslo `2026-03-29T02:30` (inside the gap) plus `P1D` ends at `02:30` on March 30.
bifrost-types `zoned_end` counts from the resolved start (`03:30`) under RFC 5545;
the two rules differ on purpose, and only for a start written inside a gap. A floating start,
or a zone the tz database does not know, uses civil arithmetic. The writer
inverts it: the most whole days whose start-wall-clock anchor in the start
zone does not pass the end, then the exact remainder (`P1D`, `P1DT10800S`,
`PT39600S`). A timed wall clock in a zone the tz database knows projects with
the instant it names attached (`EventTime::resolved_instant`): the start its
compatible resolution, the end the exact instant the duration lands on, so
Oslo `02:45` plus `PT30M` reads as `02:15` carrying the SECOND pass and
measures back to thirty minutes. The writer measures from the start's written
wall clock in the start's wire zone to the end's instant (attached, explicit,
or its wall clock resolved in its own zone, an end naming no zone being read in
the zone the start names); two explicit instants are exact seconds; two
floating clocks, or two clocks in the same zone nobody knows, use civil
arithmetic (each value's own clock); two bounds a provider resolved in a zone
the tz database lacks are exact seconds; any other pair (a floating start with
a zoned end, a floating end beside an explicit start naming no zone, a known
zone against an unknown one) is refused naming `end`, since a duration derived
from it would be invented. A zoned start carrying the second pass is refused
`Unsupported` like an explicit one. An update whose `start` and `end` say the
same thing as the stored event's projection (same mode, wall clocks, zones
and, once resolved, instants; read by the update's pre-read, whose state pins
the write) writes no time field: re-deriving the duration would re-encode a
stored `PT24H` as `P1D` and move later occurrences across DST. A genuine edit
still takes the most-whole-days inverse; whether the caller meant nominal days
or exact hours is not carried by the shared model. Calendar `myRights` map onto the event flags from the event-write
grants alone: `can_create_events`, `can_update_events` and
`can_delete_events` are all true when `mayWriteAll` or `mayWriteOwn` is
true. `mayDelete` is the right to delete the calendar itself and plays no
part; a writer share (`mayWriteAll` true, `mayDelete` false) can delete its
events, as an Outlook user editing a team calendar expects, and an own-only
grant reports delete like create and update, the server refusing events the
user does not own. Shared `EventTime` values carry parsed date, local-time
and instant kinds; the returned event and create payload derive `is_all_day()`
from the typed start. If a provider omits `start`, the shared time remains
`Unspecified` while retaining `showWithoutTime`, so an all-day event still
appears as all-day without inventing a date or hiding the event.
Writers and range filters consume that parsed state,
including shared compatible-bound and exclusive-date-end validation. Reminder
offsets and absolute triggers likewise use shared parsed timing types, with
malformed provider triggers retained as `Unparsed` observations.

Calendar page walks (`events_in_range`, `search`) reconcile their submitted ids the way `contacts.rs::reconcile_cards` does. Every id the `CalendarEvent/get` answer covered in neither `list` nor `notFound`, and every returned event `series_from_jmap` refuses (an edited occurrence that does not project, multiple or excluded recurrence rules, an unknown participant role or status), rides `Page::failed_ids`; the rest of the page still returns. One unrepresentable event therefore costs its own row, not the walk - before this it failed the whole call, permanently, since the event does not go away. The single-event `get` door is unchanged: with no neighbours to protect it still returns the conversion error itself. `search`'s calendar filter is a server-side `inCalendar` condition (as `events_in_range`'s always was), so an event in several calendars matches a search of any of them. Neither walk reports `estimated_total`: the server counts query hits, which are series, and a series projects to one item per edited occurrence besides its master, so the count is not the item total `Page` promises; the server total still drives the cursor. A walk scoped to one calendar (a range, or a search naming one) projects that calendar as the event's `calendar_id` and `provenance.calendar_native` rather than the lexically first `calendarIds` member, after rechecking the hydrated membership: the query's condition held when the query ran, so an event whose valid `calendarIds` no longer contains the walk's calendar has left the view and is dropped, and one with no valid membership set (absent, empty, or a `false` member) rides `failed_ids`. Unscoped reads keep the lexically first member. `EventSearchRequest::include_cancelled` (default `false`) is a client-side post-filter (draft-26 has no status filter condition and `get_events` always hydrates `status`); the cursor stays live, and a page whose every hit was cancelled is legitimately empty with more pages behind it; an absent JSCalendar `status` reads as `Confirmed` (the draft-26 default), leaving `Unknown` for unrecognized values only. Both calendar page walks (and both contact ones) page by anchor with a pinned `queryState`, not by integer position - see "PIM page cursors".

`UNTIL` conversion and the start/duration write both need the event start timezone and time kind, which an `EventPatch` need not carry. `update` reads the current event (`CalendarEvent/get`, before hydration, so an event whose own recurrence is unrepresentable does not block the patch) for missing context: a recurrence-only patch carrying `UNTIL`, or a time patch that does not restate the conversion instruction. Supplied typed bounds determine the resulting mode unless `EventPatch::is_all_day` explicitly requests a conversion. A metadata or recurrence-only patch retains the stored mode. Time patches emit the matching `showWithoutTime`, so a date cannot accidentally leave a timed event at midnight.
Changing mode on a series or an edited occurrence requires both a start
and a nonblank end. JMAP returns `Unsupported` for incomplete bounds because
an Outlook user expects the selected dates or times to define the new span. RFC 5545 `UNTIL` is converted, not copied: basic DATE and DATE-TIME syntax becomes an extended JSCalendar `LocalDateTime`, a zoned event's UTC UNTIL is resolved into the event timezone, and the inbound direction restores DATE for all-day events, floating DATE-TIME for floating events, or UTC DATE-TIME for zoned events. The inclusive bound is unchanged in both directions.
Event time updates: JSCalendar derives end from `start` + `duration`, so a patch must carry both `start` and `end` (recomputing `duration`); a one-bound patch is rejected Unsupported rather than dropping the change or keeping a stale duration. Empty times: the projection yields an empty `start` for "the provider did not say", and this crate's own read path produces one (a server event with no `start` projects an empty start and `CalendarEvent.end` `None`; an absent `duration` is RFC 8984's `PT0S`, so an event with a start always has an end), so a read-modify-write can echo it. An empty (or whitespace-only) `start` is refused as `Request(Malformed)` naming `start` on create and patch, before any request (JSCalendar `start` is a mandatory LocalDateTime). An empty `end` on a patch means "no duration change": JSCalendar stores the end as `duration`, so the patch drops it, still applies `start`/`timeZone`, and leaves the stored `duration` alone (an empty end with no `start` writes no time fields). Encoding it would have sent `PT0S` and silently collapsed the event to zero length. A non-empty `start` or `end` that is not a date, a zoneless date-time or an RFC 3339 (UTC or offset) date-time is refused `Request(Malformed)` naming the field, before any request (`parse_time`, used by `validate_start`, `event_duration` and the `start` writer `jmap_time_from_shared`, which has no raw fallback, so no caller can put unparsed text on the wire); an all-day event additionally refuses offset date-times. An `end` before its `start`, a timed pair with no common time basis (see the duration rule above), or a date paired with a timed bound, is refused naming `end`. The `start` writer produces the wire `start` and `timeZone` together (`jmap_time_from_shared`): an offset date-time is written as its instant's wall clock in the zone sent beside it, not in its own numeric offset, so the server resolves the instant the caller gave; with no zone annotation it uses `Etc/UTC` or the fixed zone described above; an unknown zone name keeps the value's own wall clock. An offset start in the second pass of a fall-back hour is refused `Unsupported`, since JSCalendar resolves that wall clock to the earlier hour; RDATE or EXDATE keys sent with a zoneless start whose offset is not UTC (written in `Etc/UTC`, so its written wall clock differs from the one its offset spells) are rekeyed onto the written clock (see the recurrence paragraph above). A start that names a zone is on that zone's clock however its instant is spelled (`10:00+01:00` annotated `Etc/UTC` is the write `09:00+00:00` annotated `Etc/UTC` makes), so neither its keys nor the series-move refusal turn on the spelled offset. An update whose ENCODED patch moves the series' written `start` or `timeZone` off the stored pair (an omitted member keeps its stored value; a zoned, offset or zoneless start alike; a date-only move too) is refused `Unsupported` while it keeps stored recurrence data written on the old clock: `recurrenceOverrides` / `excludedDates` keys or a rule `until` when the recurrence is not restated, and `excludedRecurrenceRules` even when it is; a zoneless offset move over an undecodable kept rule is also refused (`refuse_rekeyed_overrides`). A mode change that leaves the encoded start and zone equal to the stored values still refuses a kept rule that becomes unreadable in the new mode, such as a non-midnight `until` on an all-day event, unless the caller restates the recurrence. A move with no recurrence edit whose new start the kept rule does not select (a `byDay` Monday series moved to a Tuesday) is refused `Request(Malformed)` naming `start`, as on every provider, unless the stored start was already off the pattern: an Outlook user moving a series onto another weekday restates the pattern. Moving a `09:00 Europe/Paris` series to `10:00`, or to `10:00 America/New_York`, leaves a `09:00` exclusion naming no meeting, so the cancelled meeting would come back; shifting every key by the start's delta is a guess too, since keys are not all occurrence-aligned. An Outlook user moving a series expects its exceptions to stay on the meetings they were made on, which only the caller can say, so the caller restates the recurrence with the move (its keys are written on the new clock). A write landing on the stored pair passes however its start is spelled (`09:00+01:00` annotated `Etc/UTC` over a stored `08:00 Etc/UTC`). An explicit-instant pair's `duration` is exact seconds. The end is resolved from its own stated clock. A generated start zone supplies no clock for an unanchored end. `event_duration` has no fallback duration: nothing can write a `PT0S` for a time it could not read. An empty `end` on a create is refused `Unsupported` (an absent or `PT0S` duration is a zero-length event the caller never asked for), matching bifrost-google. An inbound timed `start` (and its derived end) is a JSCalendar LocalDateTime and projects as that bare wall clock, never anchored to UTC: with the event `timeZone` it is `EventTimeKind::Zoned` (carrying the instant it names when the tz database knows the zone), without one `Floating`, so a floating 09:00 shows at 09:00 wherever the user is, as Outlook shows it. All-day ends follow the exclusive `EventTime` contract: inbound end is `start + duration` days and outbound `duration` is `end - start` days (a single all-day event is start D / end D+1 / `P1D`), uniform with caldav/google/graph. JSCalendar has no DATE type, so an all-day start is written as midnight on its date (`2026-06-02T00:00:00`) with `showWithoutTime` carrying the all-day sense, and an inbound all-day time is truncated back to the shared bare date. `events_in_range` bounds become the query's `after` / `before` LocalDateTimes on the viewer's `timeZone` (see the range paragraph above): an offset date-time is its instant's viewer wall clock, a bare date is the viewer's midnight, a floating date-time is the viewer's wall clock, a zoned date-time the tz database resolves is its instant's viewer wall clock, and a zoned date-time nobody resolves, an empty or unparseable bound, or an end not after its start is refused `Request(Malformed)` naming `start` or `end` before any request, as the google and caldav range reads refuse theirs.
JSCalendar `alerts` project onto the read-only `CalendarEvent.reminders` surface (OffsetTrigger -> relative offset with `relativeTo`; AbsoluteTrigger -> absolute `when`; alert `action` carried through). Privacy maps JSCalendar `privacy` <-> visibility (`secret` -> `Confidential`); status maps `EventStatus` <-> `status`. Organizers map to/from JSCalendar owner participants (created events write the organizer as `owner`). `freeBusyStatus` standardizes `free`/`busy`, so shared Tentative/OutOfOffice serialize as busy.
New attendees and an explicit organizer write the caller's email as
`email` and as a percent-encoded `mailto:` `calendarAddress` (RFC 6068
section 2). An Outlook user expects scheduling messages to reach the
mailbox they supplied.

When one attendee has the organizer's scheduling address, create writes one
participant with the owner role and the attendee's roles and reply fields.
The organizer's email and any explicit organizer name take precedence.
Matching uses the same address comparison as RSVP, including local-part case
sensitivity. Create refuses several attendee entries for the organizer because
they can supply conflicting participation details. An Outlook user expects one
organizer identity that the calendar can resolve for replies.

Attendee and organizer reads prefer a nonempty `email`. If it is absent,
null, or empty, they can recover a single mailbox from a `mailto:`
`calendarAddress`. An Outlook user can then see invitees whose scheduling
identity is their only address. Other scheduling URI schemes have no shared
email representation.

An attendee patch reads the stored map before replacing `participants`.
It matches by case-insensitive email or equivalent `mailto:` scheduling
address and refuses ambiguous matches. A match keeps its participant ID,
`calendarAddress`, and fields outside the shared model, so an Outlook user
can edit the list without breaking later replies. Omitted projected
attendees are removed. The organizer and participants without a projected
email stay on the event, and each new attendee receives a key unused in the
stored map. A matched attendee can keep an unknown role or participation
status when the corresponding stored field also projects as unknown. The
patch preserves that field so an Outlook user can edit another invitee
without inventing a role or reply. Create and new attendees on update
require a known role and status. Changing either field requires a known value.

RSVP resolves authenticated email aliases from Basic credentials and RFC 9670 Principal/get when available, then patches the matching participant's `participationStatus` by dotted path; without a known email it falls back to the single non-owner attendee, and ambiguous events return unsupported. Shared attendees write `expectReply: true`; `ROLE` / `CUTYPE` information represented by the shared attendee role maps through JSCalendar roles. Unknown enabled inbound JSCalendar roles or unknown participation status strings return `Unsupported`. If the server lacks the relevant capability, flags are false and calls return JMAP-stamped `Unsupported`.

## Error model

The crate-internal JMAP error type uses structured variants. No
`Error::Internal(String)`:

- `Transport(TransportError)` - wraps transport errors. `From<TransportError>` parses a carried body as ProblemDetails and, when it parses, produces `Problem { details, transport }` instead, keeping the transport error for its status and retry evidence.
- `Problem { .. }` - an RFC 7807 problem-details response. An omitted `type`
  decodes as `about:blank`, as RFC 7807 §3.1 requires, while retaining its
  status, title and detail.
- `Method(MethodError)` - JMAP method-level errors. `Set(SetError)` - per-object set errors.
- Local request refusals: `RequestEncode`, `RequestCallLimit { max }`, `RequestSizeLimit { max, size }`, `NoPrimaryAccount { capability }`.
- An `error` answer's body is decoded per call: a body without exactly one string `type` (not an object, `type` absent, non-string or repeated) fails only its own call's read as `ResultDecode`, never the envelope, so a created submission beside it stays proven; a wrong-typed `description` or `limit` reads as absent. For correlation such an answer is an error that is never plausible for an implicit slot.
- Response-shape failures: `EnvelopeDecode`, `ResultDecode { call_id, source }`, `MissingResponseField`, `CallNotFound`, `CallContradicted`, `UnexpectedMethodResponse`, `ResponseAccountMismatch`, `IdNotFound`, `IdUnanswered`, `IdContradicted`, `NotParsable`.

**Response account check.** `Response::get` correlates a success answer by
call id and method name, and then by account: `Request::push` records the
`accountId` each call actually serialized (`CallHandle::wire_account`), and a
success answer whose top-level `accountId` differs, is empty or is not a string
is `ResponseAccountMismatch`. An omitted echo is refused too wherever the
method's RFC requires one (`JmapMethod::ECHO_REQUIRED`, true by default);
`Principal/getAvailability` is the one exception (draft-26 s2.2 specifies
`list` alone), and an echo it does supply is still compared. Correlation alone
cannot tell two accounts apart, so without this a server answering a
colleague's `ContactCard/get` with the user's own same-id card would have it
qualified and versioned as the colleague's. An implicit answer read through
`get_method` is held to its slot's account: the submission's own for its
`Email/set`, `fromAccountId` for a copy's destroy. The check
protects what the crate hands back; the server has already run the batch.
- `InvalidUrl` - a URL or URL-component value the crate's own caller supplied is unusable. Sources include an empty session URL and an empty EventSource type list.
- `MalformedSessionUrl { property, detail }` - a URL or URL template the SERVER published in its session is unusable: `apiUrl` and the `uploadUrl`, `downloadUrl` and `eventSourceUrl` templates (an unbalanced or unknown template variable, or not an absolute http or https URL; `uploadUrl` raises only at an upload and `eventSourceUrl` only when EventSource is used) and the WebSocket capability's `url` (an unparseable URI or a non-websocket scheme). The provider described itself wrongly, so this is never the caller's `InvalidUrl`.
- `MalformedCapability { capability }` - an advertised capability whose object does not parse.
- Behind the `websockets` feature: `WebSocketHandshake`, `WebSocketRuntime` (a read-side failure after the handshake), `WebSocketSend` (a failed frame write to the connection's sink), `WebSocketClosed`, `WebSocketSetup(WebSocketSetupError)`, `WebSocketNotConnected`.
- No `From<reqwest::Error>` - reqwest errors converted to TransportError at point of use. No `From<tokio_websockets::Error>` either - see "Error translation".

Every variant's classification is listed under "Error translation" below.

## PatchObject null semantics

RFC 8620: `null` removes map keys, not `false`. Email `patch` field uses `HashMap<String, serde_json::Value>` with `Value::Null` for removals.

## JMAP-specific code style

- `#[serde(skip_serializing_if = "...")]` on optional fields.
- `Field::is_omitted` for `skip_serializing_if` on `Field<T>` fields (with `#[serde(default)]`).
- `SetObjectCreatable::new()` initializes optional fields to `None`/`Omitted`, not empty collections.
- Dead-code allowances are module-scoped, not crate-wide. Each per-RFC protocol module (object modules, `core`, `blob`, `event_source`, the mailbox rights vocabulary) carries its own `#![allow(dead_code)]` with a one-line reason, because it holds method shapes and builders the Account layer uses only in part. The client, transport, WebSocket and `sync` code keep the lint with individual allowances for retained internal protocol helpers and fields. `sync/error.rs` enables it explicitly so an unreachable translation path is reported. The crate root allows dead code only when `sync` is off: without it the crate has no public items, so every crate-private item is unreachable by construction.

## Account layer

The `bifrost_types::Account` impl under `crates/jmap/src/sync/` (gated on `sync`) is engine-facing only: the sync tree depends on `bifrost-types`, not `bifrost-sync`. It wraps the JMAP client (`Client` + a `Mail`-capability `Account` handle) and maps each `Account` trait method onto one or more JMAP calls.

Cursors are protocol-tagged opaque bytes (hand-rolled length-prefixed format), scope-aware in establishment and change streams. Push uses the JMAP WebSocket subprotocol: one engine-driven `Connection` lane whose sessions each own one connection.

### Module layout

```
crates/jmap/src/sync/
  mod.rs           - public keep-list re-exports (JmapAccountFactory,
                     JmapAccountFactoryBuilder, JmapCredentials, ReconnectPolicy)
  account.rs       - pub(crate) JmapAccount struct + impl Account
  factory.rs       - JmapAccountFactory + builder + JmapCredentials
  capabilities.rs  - AccountCapabilities builder, ObjectLimits
  state.rs         - cursor envelope (V1 tag/length format)
  state_cache.rs   - slot-owned typed Email StateCell observations
  registry.rs      - account slots, optional-family selection, owner routing and push topology
  foreign.rs       - JmapRef / Owner and the legacy consumer-id codec for all id kinds
  discover.rs      - cursor_scopes / memberships / scope_lifecycle_stream
  inventory.rs     - per-scope inventory streaming
  changes.rs       - per-scope change stream dispatch
  state_walk.rs    - shared progress guards, error contexts, and per-walk recovery policy
  hydrate.rs       - get_stream projection logic
  push.rs          - WebSocket push, ReconnectPolicy, subscribe/unsubscribe
  mutation.rs      - bulk_set_flags / bulk_move / bulk_destroy pipeline
  pim.rs           - internal mail-door facade and shared slot aliases
  pim/
    mail_mutation.rs - single-target and thread Email/set workflows and progress
    submission.rs  - immediate / raw / draft / scheduled sends and commit evidence
    drafts.rs      - draft editing and attachment upload
    body.rs        - compose bodies and account-scoped attachment handle codec
    search.rs      - mail query routing, projection and positional page validation
    containers.rs  - Mailbox CRUD, role lookup and owner-email discovery
    message.rs     - message / thread hydration and shared Message mapping
    settings.rs    - identities, vacation and quota
    tests.rs       - retained hermetic mail-door transcripts and mapping tests
  contacts.rs      - AddressBook / ContactCard primitives
  calendar_ops.rs  - Calendar / CalendarEvent doors, query and hydration orchestration
  calendar_mapping.rs - pure JSCalendar / shared event conversion, time and recurrence
  page_cursor.rs   - the anchored, state-pinned page cursor both of the
                     above share (see "PIM page cursors")
  filters.rs       - SieveScript-backed server-side filter scripts
  blob.rs          - open_blob / open_blob_range / open_raw_rfc822 (Email/get blobId + download,
                     correlated on the submitted id rather than the head of the echoed list)
  error.rs         - to_recovery / to_account_error mapping
```

### `JmapAccount` / `JmapAccountFactory` shape and lifecycle

Push close uses the same `subscriptions -> enabled -> push_state` lock order as
subscribe and unsubscribe. On its first poll, `close()` marks the account
closed before acquiring those locks, so a subscribe already holding them can
finish and is then disabled; a subscriber that acquires them later observes
the closed flag and is refused before it can re-enable push. Teardown runs in a
task stored behind a shared completion: dropping a close future before its
first poll starts nothing, while dropping one after its first poll does not
cancel shutdown and later callers await the same result.

`JmapAccountFactory` carries a `JmapAccountFactoryBuilder` config (URL,
`JmapCredentials::Basic`/`Bearer`, optional `Net` via `with_net`, timeout,
`accept_invalid_certs`, `ReconnectPolicy`). `with_net` is available on both the
factory and builder and supplies the HTTP transport used for every open.
Without it, HTTP attaches to `Net::shared_for_tls(accept_invalid_certs)`.
The factory's `accept_invalid_certs` setting also configures the separately
built WebSocket TLS connection when WebSocket support is enabled; when a
custom Net is supplied, its HTTP trust settings come from that Net.

`AccountFactory::open(account_id)` connects a `Client`, passing the engine
account id into the `bifrost-net` attachment so metering / priority / caps /
trace use the real key on reopen. Open resolves the primary `Mail` account
plus the optional `Submission`/`VacationResponse`/`Quota`/`Sieve`/`Contacts`/
`Calendars` handles through `resolve_optional_families` (which gates each on
its own capability block's lane; see "Absent, Malformed, Present" above),
reads the session, and then runs `validate_and_seed`: the session-only half
of the capability validation (`capabilities::validate_session` - the core
block's lane and its mandatory limits, plus the required mail block's lane)
FIRST, and only then the initial `Email/get` and `Mailbox/get` (including
names) probes, batched into one request for the primary and one request per
foreign account. The order is load-bearing, not incidental: validation used
to run only inside `capabilities::build`, after the whole seeding stage, so an
open destined to be refused as a contract violation first spent two primary
probes plus one per share against a server already known non-conformant and
discarded every answer. The half of the validation that genuinely needs
probe results - the `PimSupport` gates, which depend on which shares actually
seeded - stays in `build`, which still calls `validate_session` itself so the
refusal does not depend on the caller having run it. `build` then produces
`AccountCapabilities` + `ObjectLimits`. It builds the push state (`WsState::new`,
which spawns nothing and holds no client or token: the engine opens push
sessions after attach), hands the account its own shutdown `CancellationToken`,
and returns `OpenedAccount` (the handle plus the
foreign-account skip lane; see Foreign accounts below).

The batch is conditional on the session's own numbers. `maxCallsInRequest` and `maxSizeRequest` are hard limits (RFC 8620 §2) the server enforces by rejecting the whole request with a request-level `limit` error, and the commonly quoted 16 calls is the minimum a server is *recommended* to support, never a floor a client may assume. So `batched_open_probes` sends the two-call batch only when the advertised call count allows it and `Request::send_methods_within` finds the encoded request inside `maxSizeRequest`; otherwise nothing is sent and the probes go out one request each. `send_methods_within` takes the size limit as a required argument (and returns `Ok(None)` without sending when the batch does not fit) precisely so a future batching call site cannot forget the question.

`JmapAccount` (`pub(crate)`) owns the `Client`, an `Arc<Registry>`, the built
capabilities, the `WsState`, subscription and shutdown state, and the primary
mailbox lifecycle topology. Its constructor takes these named components rather
than parallel per-account maps. `Registry` owns the primary mail `Slot` and a
lexically ordered account table keyed by typed JMAP account ids. Each slot owns
its capability-scoped `Account<Tr, C>` handle, validated core limits, seeded
cursor scopes, submission support and one typed Email `StateCache` / `StateCell`.
Mail slots and each optional family's slots carry their own capability type.
Families are installed sequentially; handles for one account share the same
observation cell, including two optional families whose account serves no Mail.
No Mail handle is manufactured for an optional-only account.
`Registry::families` is the session's selection of each capability's primary account, not a second table of
per-mail-account facts. These typed slots may select different account ids;
moving them into Mail slots would misrepresent contacts-only accounts.
Colleague address books and calendars are routed through per-family share
tables (`Registry::shared_contacts`, `Registry::shared_calendars`) instead; see
"Shared address books and calendars". Shared submission support is already a
fact on each seeded Mail slot. A Submission account can differ from the Mail primary; send and draft workflows check a
Mail view of that same Submission account before Email operations. A separate
Submission account with Mail gets an owner-qualified object route, sharing the
Submission slot's Email state cache. This lets an Outlook user open the sent
message in the sending account even when both accounts use the same native id.
Only successfully seeded foreign mail slots enter shared discovery, send-as
routing and push topology. An optional-only primary account adds no shared
scope or owner membership.

Mutation, draft, submission and changes doors take the selected slot rather
than a handle, a separate cache and a string cache key. Metering forks the
protocol handle while retaining that slot's state cell. Unknown and unavailable
observations supply no guard. Each cell owns set continuity, changes continuity
and compare-and-replace probe publication. The account-keyed state-map helpers
exist only in hermetic test fixtures, where slot construction selects the real
cell that later assertions observe.

There is no general Mailbox observation cache. Scope lifecycle alone owns the
primary Mailbox position and announced names, separately from Email guards;
delta polling and local `Mailbox/set` cannot consume the lifecycle poller's
window. This is process state, not an engine change cursor, and does not alter
the persisted cursor envelope. Priority and bandwidth caps delegate to
`bifrost-net::AccountNet`. The first polled `close()` starts teardown in a
spawned task behind a shared completion; later callers await that same result.

`Client` carries an optional `ByteTally`; `Client::metered()` / `Account::metered()` hand back a handle over the same transport and session state that reports inbound request bytes into a fresh accumulator, which each sync stream takes at construction and each emitted batch `take`s. `Client::metered_into(&tally)` / `Account::metered_into(&tally)` report into an existing accumulator when one batch crosses differently scoped handles. The tally lives outside `ClientInner` deliberately: forking the inner would fork the session-state mutex, and two clients with independent session state is a correctness bug rather than an accounting detail.

Buffered request counts reach the client through `ReqwestTransport::api_request_measured` and `ReqwestTransport::download_measured`, which report bifrost-net's request-local counter across retries, redirects and 401 recovery rather than the decoded body length. The incremental `ReqwestTransport::download_stream` door reports its request-local counter as body chunks are polled. The sync blob and raw-message facades choose the 512 MiB ceiling and take the tally once per emitted chunk batch; for raw reads, the preceding `Email/get` bytes are attributed to the first chunk or, for an empty body, its empty final batch. They retain one prior chunk while polling its successor for final-boundary lookahead. A transfer error terminates without `Done`, so the consumer discards any incomplete prefix. Uploads stay unmetered: the tally is inbound-only, and an upload's inbound leg is the small JSON acknowledgement already counted by the API door.

Guarded bulk work meters eligibility reads, the set and any conflict retry.
Each emitted verdict batch takes the bytes accumulated since the previous
batch. Blob streams account complete chunks as they are yielded and leave a
failed tail out of batch accounting.

Reopen is engine-delegated: on drop or `close()`, the engine calls `JmapAccountFactory::open` again. `close()` cancels the shutdown token (ending any push session, which observes it at every await, and in-flight streams) and disables push. The disable is bounded by `ReconnectPolicy::connect_timeout`: a WebSocket sink write parks indefinitely on a half-open socket, and teardown blocking there would block the engine's reopen on a connection that is already gone. An unsubscribe that times out is not a close failure (the server drops the subscription with the connection). There is no reader task to join: the engine drains its push sessions before it closes a replaced account, and a session that outlives the drain bound is dropped. The `closed` flag makes a repeated `close()` a no-op and refuses a later push subscribe with `AccountClosed`; other provider methods do not read it, while the outer factory-returned gate refuses new work after close. Cancellation safety relies on the shared `CancellationToken` plus `tokio::select!`; no `Account` method holds non-cancel-safe state across an await.

### Capabilities advertised

`capabilities::build` reads the core and websocket capability STATES (see "Absent, Malformed, Present" above - it refuses a malformed required block, warns per malformed optional one, and derives push from the websocket three-state) to construct `AccountCapabilities`:

- `cursor_freshness: ServerIssued`; `blob_range: No`; `blob_digest_pre_download: false`.
- `push: InProcess` when the session advertises `urn:ietf:params:jmap:websocket` with `supportsPush: true`, else `None`.
- `mutation.concurrency: ExpectedVersion` enables mail flags, move and destroy,
  plus supported contact/event updates, deletes and event RSVP.
  Versioned bulk mail accepts caller `StateAt` and sends it as `ifInState` on
  the owning account's `Email/set`. A stale caller state is a per-target
  conflict without a retry. Unversioned writes that depend on Email eligibility
  use the exact state of their own read (see "Generic mail mutation eligibility").
  `mutation.replay_safety: None`. `mutation.reassertion` declares
  `set_flags` and `destroy`: ids are immutable and `Email/set` keyword patches,
  keyword replacement and destroy converge when reapplied (see "Flag
  observation and reassertion capability").
- `batching_policy`: `max_items = core.maxObjectsInSet` clamped `[1,500]`, `max_wait: 100ms`, `flush_on_input_close: true`.
- `rate_limit_class: Generous`; `quota_signal: None` (quota via `quota_get`); `requires_uidvalidity_recheck: false`; `historyid_/delta_token_expires_after: None`; `discovers_foreign_namespaces_on_rediscovery: true` unconditionally, because shared-account scopes are discovered from the session at open, there is no foreign scope-lifecycle stream, and no session signal can prove a server will never grant a share (the accounts list is only the current grants; RFC 9670 principals support is sufficient but not necessary evidence of sharing).
- `pim_methods` advertises mailbox membership add/remove, keyword/read-state mutation, `set_importance`, attachment upload (only with a usable derived upload template), draft lifecycle, search, mailbox CRUD, identity list/update (Submission), vacation get/set (VacationResponse), quota get (Quota), and thread/message hydration. `scheduled_send` is true iff the selected submission account's `accountCapabilities` block is PRESENT, parseable, and advertises `maxDelayedSend > 0` (onto `PimSupport.max_delayed_send` for boundary validation). The session-level Submission object is an empty support marker. A malformed account-level Submission block does not degrade to `maxDelayedSend = 0`: `SubmissionCapabilities` is not `#[serde(default)]` at the container level, so a block omitting the mandatory RFC 8621 s1.3.2 `maxDelayedSend` fails to parse and lands in the malformed lane, where the family gate takes the whole submission family (send, drafts send, identities, `scheduled_send`) off with a named warning. A well-formed block advertising `maxDelayedSend: 0` is a different server and keeps the family, with only `scheduled_send` false. Gmail labels, Graph categories/extended properties are false.
- `filter_rule_shape: Scripts` and every filter flag true with a primary Sieve account; without Sieve they are false and the shape is `None`.
- `conveniences`: `starred = Keyword`, `replied`/`forwarded`/`mdn_sent` via keyword true, extended-property routes false. `set_starred`/`mark_replied`/`mark_forwarded`/`mark_mdn_sent` map to `$flagged`/`$answered`/`$forwarded`/`$MDNSent`. `set_importance` is two-valued: `High` sets `$important`, else clears; read maps `$important` presence onto `Message.importance`.

`ObjectLimits` holds positive `maxObjectsInGet` and `maxObjectsInSet` for
account batching. `build` and the pre-probe gate read the cached core validation
result rather than decoding or validating the fields again. Call-count,
request-size, upload-size and concurrency enforcement read the same session's
cached interpretation. Required mail-family validation stays in the account
layer: bare core protocol requests do not require a Mail account.

### Cursor envelope

`OpaqueChangeState` for JMAP is tagged with `ProtocolKind::Jmap` and `envelope_version = PAYLOAD_ENVELOPE_VERSION`. `OUTER_CURSOR_ENVELOPE_VERSION` is the matching `ChangeCursor.envelope_version` - the two consts sit on different axes, hence the `PAYLOAD_`/`OUTER_` prefixes. v2 was an OBJECT-ID encoding change, not a payload-shape change, exactly like graph's v2: v1 minted foreign thread ids bare, and a bare id parsed as PRIMARY, so no additive field could detect one. v3 is the next such change (see "Owner-qualified ids"): every id now names its account, the primary's included, so a v2 cursor would resume a primary whose ids it minted unqualified; and the payload now binds the accountId its state belongs to. Older envelopes are refused: `state::decode` distinguishes an OLDER envelope (`SchemaIncompatible` - reseed) from a FUTURE one (`CursorEnvelopeUnknown`), the refusal is pinned at the `changes_stream` door with its derived `Engine(SchemaIncompatible)` directive, and the engine's schema-clear deletes every durable checkpoint row of the account - change cursors and every backfill checkpoint, completion markers included, for scopes the engine does not track as well - and writes an account rebaseline demand in the same store operation, so the ids are re-minted by the repair drive's sweep of every discovered scope (`rebaseline_stream` over the whole account/type domain) - reseeding is the migration. Wrong protocol tags and malformed bytes use the same shared `CursorDecodeFault` schema-clear classification. A readable payload scope disagreeing with the `ChangeCursor` instead uses `SyncState(CursorInvalid)` -> `Engine(RestartScope(scope))`, resetting only that row. The clearing session itself re-keys the consumer: the re-established cursor is `Ready` from the open-time state, and the account demand's destructive topology marker and per-scope sweep re-enumerate every unchanged object under v3 ids before the session ends (pinned engine-side by `a_runtime_schema_refusal_re_enumerates_the_scope_in_the_same_session`). The engine meets a payload-level refusal only at the `changes_stream` door (attach preflight reads the outer envelope alone); no preflight door judges the payload, because meeting it there costs one refused poll and publishes nothing stale. An account whose store holds no v2 change cursor is never cleared by it, and needs no clear: a scope with no change row establishes fresh, which records a `MissingCheckpoint` scope demand before the `Ready` install, and that demand's sweep re-mints the scope's ids whatever completion markers survive. The ruled consumer migration for v3 is that the consumer drops every stored JMAP id and JMAP checkpoint on upgrading; bifrost refusing v2 cursors and unqualified ids guarantees only that nothing stale resolves to a wrong object. `changes_stream` decodes the envelope before it checks the scope's reachability, so a retired share's v2 cursor still reaches the schema refusal instead of stopping at `ScopeRevoked`.

The payload binds the accountId its state was read from, for every scope. A `Type(_)` scope names no account and resolves to whichever account is primary at this open, so a cursor whose bound account is not the routed slot's (the primary changed between opens, and two accounts can share a state string) is refused before any request with the same `SchemaIncompatible` lane: resuming it would run the old primary's state against the new one and skip every row the new one already held, and only the account-wide clear also drops the completion markers that would suppress the new primary's inventory. Attach and reattach catch this case first through `Account::cursor_selection_changed`, which restarts only the affected scope (fresh establishment and a scope demand); the changes-door refusal is the backstop for a cursor that reaches it anyway. Either way the new primary's unchanged mail arrives in the same session through the rebaseline sweep, as for the envelope refusal above; meanwhile no id resolves to a wrong object, because the old primary's rows carry their own account. A `Folder` scope is self-bound and routes through the seeded shares only, so a share promoted to primary loses its `Folder(accountId)` cursor (`ScopeRevoked`) and keeps exactly one `Email/changes` stream, its `Type(Email)` scope.

The payload is hand-rolled, length-prefixed bytes (little-endian `u32` lengths, single-byte tags):

```
state-tag:u8        // STATE_TAG_BOUND = 2 (tag 1, unbound, retired with v2)
scope-tag:u8        // 1=Email 2=Mailbox 3=Thread 4=Query 5=Folder
[query-id:length-prefixed-utf8 when Query]
[account-id + mailbox-id:length-prefixed-utf8 (each) when Folder]
bound-account-id:length-prefixed-utf8
state-string:length-prefixed-utf8
```

`JmapCursorState::Bound { scope: JmapScopeRepr, account_id, state_string }` is the only current variant. Its envelope can decode `Email`, `Mailbox`, legacy `Thread`/`Query(String)`, and `Folder { account_id, mailbox_id }` (a foreign account; round-trips through the `foreign.rs` codec). The SEEDED foreign shape is account-level - `encode_foreign_account(accountId)`, an empty `mailbox_id` (unambiguous: RFC 8620 ids are 1-255 chars) - one scope per share, because `Email/changes` state is per `(accountId, type)`. A legacy per-mailbox `Folder` cursor (non-empty `mailbox_id`) still decodes and still drives correctly if handed to `changes_stream`, but is no longer seeded or discovered. Discovery only exposes Email, Mailbox, and foreign Folder scopes; legacy Thread and Query cursors terminate unsupported rather than silently taking an unseeded or undefined path. `SCOPE_TAG_FOLDER = 5` was additive when it landed (tags 1-4 kept decoding, no bump); the later v2 bump was forced by the thread-id encoding change, not by this tag.

Validation rules in `state::decode`:

- Wrong `ProtocolKind` returns `Error::CursorProtocolMismatch`.
- Unknown `envelope_version` returns `Error::CursorEnvelopeUnknown`.
- Any decode failure (unknown state tag, unknown scope tag, truncated payload, trailing bytes, non-UTF-8 string) returns `Error::SchemaIncompatible`.
- `decode_cursor` additionally rejects a payload whose embedded scope does not match the `ChangeCursor.scope`, returning `Error::Other`.

`open()` probes and records which cursor scopes this account can drive. `establish_initial_cursor(scope)` gates on that seed membership, and answers a scope's FIRST establishment within 60 seconds of the open's probes with the open-time seed itself, no round trip (`OpenSeeds` in `sync/account.rs`): attach and reattach establish right after the open they stage, and reprobing there cost every reconnect one serial round trip per scope, under the reopen lock, which an account with many shared mailboxes felt as slow reconnects. Each seed is taken once, whatever the outcome, and never touches the Email guard cache (mutations may have advanced it past the seed). Every later establishment, and a first one past the window, probes a fresh `Email/get ids: []` state for Email and foreign `Folder` scopes or `Mailbox/get ids: []` for Mailbox immediately before returning `CursorEstablishment::Ready`. For Email scopes, the per-account guard cache publishes the probe compare-and-swap from the value captured before the probe, so a concurrent writer cannot be replaced by a stale probe result. Re-probing matters after `RestartScope`: returning an open-time state that may have expired every time can make `cannotCalculateChanges` restart the same scope against the same expired state indefinitely; the one-shot seed bounds that to one extra restart (the first caller can be a restart of a resumed cursor that failed right after open). A share revoked between open and establishment therefore surfaces on its first live drive, which disables that scope, instead of failing the whole attach or reopen. Unseeded scopes return `Error::Unsupported` rather than a cursor over an empty state, which would present as a working cursor that returns nothing forever. `describe_cursor` reports `Cheap`/`ServerCursor` only for decodable cursors on scopes the change stream drives (Email, Mailbox, foreign `Folder`); legacy Thread/Query cursors still decode but terminate unsupported, so they - like undecodable cursors - report `Expensive`/`None` rather than promising a strategy that dies on its first poll.

### Per-scope inventory, changes, hydration

Supported scopes for `inventory_stream` and `changes_stream`:

- `CursorScope::Type(ObjectType::Email)` - inventory walks `Email/query` (`receivedAt` desc) then `Email/get` with the fixed inventory property set. The first query starts at position zero; every later page uses the previous page's last id as `anchor` with `anchorOffset: 1`. The walk allows `queryState` to move: immutable `receivedAt` plus the stable tie ordering required by RFC 8620 s5.5 keep surviving messages on the same side of the anchor. New arrivals or membership moves behind it are recovered through the change cursor established before inventory. `anchorNotFound` on an Email/query that sent an anchor is classified as `SyncState(CursorInvalid)` -> `RestartScope`, without `Done`; Email/get has the same cursor scope but sends no anchor and keeps the protocol contract-violation mapping. Other errors likewise terminate without `Done`; only an empty query completes the walk, even if its state moved. A short page does not prove completion: RFC 8620 s5.5 permits servers to clamp the requested query limit independently. Contact and calendar page walks still pin state because their sort properties can change - see "PIM page cursors". `inventory_partitioning` reports `Full`: a positional `PageCount` plan would lose the anchor between engine partition calls and reopen the deletion-shift skip at every boundary. Explicit page partitions are refused rather than claiming coverage. Primary and foreign-account inventory share ONE loop, `inventory::email_inventory_loop`, exactly as the change walks share `changes::changes_walk`: the only parameter that varies is the `owner` tag - `Some(accountId)` for a foreign scope, which qualifies the emitted ids and memberships into the owning account's namespace AND routes a permission denial into a per-scope quarantine, and with `None` reduces to the plain error mapping the primary walk always used, since `shared_scope_error` with no owner is `into_account_error`.
- `CursorScope::Type(ObjectType::Mailbox)` - inventory pages `Mailbox/query` (sortOrder, then name) by the previous page's last id as `anchor` with `anchorOffset: 1`, then fetches each page with `Mailbox/get` at `maxObjectsInGet` (Id, Name, ParentId, Role, SortOrder, totals, unread counts, IsSubscribed). It never sends an unbounded `Mailbox/get ids: null`, which can exceed the server's `maxObjectsInGet`. The walk continues after short query pages and completes only on an empty query, just like Email inventory. Changes use `Mailbox/changes`.
- `CursorScope::Type(ObjectType::Thread)` and `CursorScope::Query(_)` are not discovered. A legacy cursor for either terminates unsupported: thread inventory derives from email inventory, and the v1 trait has no registered query definition to supply an `Email/queryChanges` filter/sort.
- `CursorScope::Folder(FolderId(encode_foreign_account(account_id)))` - a foreign (shared/delegate) account, one account-level scope per share. Inventory paginates an UNFILTERED `Email/query` against the foreign account handle (one walk per share); changes use that account's `Email/changes`, which is account-wide and cannot be filtered by mailbox - which is exactly why the topology is one scope per account, never one per mailbox (a per-mailbox topology streamed the identical change set once per mailbox and fanned every foreign push out M ways). Per-mailbox membership is learned at hydration from the qualified `mailboxIds`, the same model the primary `Type(Email)` scope uses. A legacy per-mailbox `Folder` cursor still decodes and takes an `inMailbox`-filtered inventory walk, but is never seeded. See "Foreign (shared/delegate) accounts".

Every change-stream batch carries a `Checkpoint::Change(ChangeCursor)` whose state string is the post-call `newState`. The loop continues until a successful response reports `hasMoreChanges: false`, then emits `SyncEvent::CaughtUp` with its change checkpoint, including a quiet poll. The frontier is the monotonic instant before the final request. The response must echo the requested `oldState` and supply a nonempty `newState` before its page can advance. A forward-progress guard terminates the loop as a `Protocol(ContractViolation)` when a server answers `hasMoreChanges: true` with `newState == sinceState` (RFC 8620 s5.2 requires `newState` to reflect the served changes) - the guard fires before that page's batch, so nothing is lost: the state never moved and the next drive replays from it. A second guard covers the case the first cannot see: a server alternating between two states moves the state at every single step, so each step looks like progress while the walk paginates forever. Each change walk therefore remembers the states it has served and terminates the same way when one comes back. The Email, Mailbox and foreign `Folder` scopes all run ONE paginated walk, `changes::changes_walk`, generic over the `*/changes` method (`core::changes::ChangesMethod`, implemented by `define_changes_method!` so a new `*/changes` object gets it for free). Three things vary and are parameters, not copies: the method (whose `NAME` is also the guard's diagnostic), the `owner` tag - `Some(accountId)` only for a foreign scope, which both qualifies the emitted change ids into the owning account's namespace AND routes a permission denial into a per-scope quarantine, and with `None` reduces to the plain error mapping the primary walks always used - and the selected slot's state cell the scope advances. `ChangesWalk` and `InventoryWalk` in `sync/state_walk.rs` own their respective progress guards and error contexts; only `ChangesWalk` carries a recovery policy. Change and lifecycle walks share the guard for `hasMoreChanges: true` with an unmoved or repeated state; the lifecycle guard resets at each poll pause. Inventory does not send a prior state and accepts `queryState` churn, but `InventoryWalk` owns the anchor guard and refuses a page that re-serves the prior anchor, terminating as a `Protocol(ContractViolation)` WITHOUT a `Done` rather than recording unproved coverage. Change and lifecycle requests are marked state-based. Inventory query contexts also mark whether that specific query sent an anchor; get contexts carry only cursor scope. State expiry in durable changes restarts the scope through the engine, lifecycle reconciles a fresh mailbox snapshot locally, and an inventory anchor loss restarts its scope. `cannotCalculateChanges` or `tooManyChanges` on a stateless inventory query or get is a `Protocol(ContractViolation)`. Each slot's `StateCache` advances compare-and-swap style, so a stale writer cannot clobber a newer observation.

### Consumer rebaseline

Topology discovery uses the session snapshot that supplied the open-time
probes. Its one authoritative namespace family is keyed by native account ID.
A successful primary or shared seed supplies that namespace's cursor scopes;
session accounts without an applicable changes scope have an empty namespace.
A failed share probe carries its open-time skip as Incomplete. An Outlook user
can reconcile a healthy account's missing scopes while preserving data from a
share that could not be checked.

Repair covers primary Email, primary Mailbox and account-level shared Email.
The domain covers all edges held under the scope key. The primary Type key
survives a native account change, so its next complete sweep removes edges
from the former primary even if the session still serves it as a share. The
old primary's shared scope establishes independently. The replacement
checks the native account encoded in the installed primary cursor at
cutover. An Outlook user sees the new primary's data without losing
access to the former primary's shared copy.

Each repair page batches the anchored query and get using a result
reference. Email ordering uses immutable received time. Mailbox ordering
uses mutable properties, so its query state must stay constant through
exhaustion. The repair reads an initial get state R0 and records every
sighting's get state Sk. It drains changes from R0 and each distinct Sk
to a common target R, retracts destroyed sightings, and re-gets surviving
changed ids at R before it offers a complete Done with cursor R. The get
results must account for every requested id. The per-page drains cover
transient objects that RFC 8620 section 5.2 allows the R0 drain to omit
when both creation and destruction fell within that interval. Later
deletions replay from R. State drift during closure retries within a
bounded budget. An expired delta, a changed mailbox query state or
failure to converge gives the consumer no complete sweep.

The CAS is exact: an expected state advances only an entry containing that state. It cannot initialize an absent or explicitly empty entry. Only an advance with no expected state may initialize those shapes.

`changes_walk` advances the shared state cache before yielding its batch. This may put the cache ahead of the engine's durable checkpoint if the stream is dropped between those steps. That is intentional: the cache is only an observed-state hint for mutation `ifInState` calls, while the engine cursor advances from the checkpoint in the batch. Replaying from an older durable cursor still requests the same change page; a stale mutation precondition is rejected by JMAP and refreshed.

`get_stream` (hydration) supports `Projection::FlagsOnly` and `Metadata` for Email; raw-MIME projections fatal-unsupported (whole-message raw is `open_raw_rfc822`: one `Email/get` for `blobId`, then streamed blob batches). Batches size at `max_objects_in_get` and partial route buffers flush after the JMAP batching policy's 100 ms maximum wait, even while the input stream remains open. Hydrated emails emit `ItemOutcome::Succeeded`; locally-invalid ids or transport-drop ambiguity flow through `Failed` / `Uncertain` rather than terminating the stream. A foreign-qualified id's `Metadata` entry is qualified exactly as the foreign inventory mints it - memberships re-encoded `Folder(encode_foreign(accountId, mailboxId))` plus the `Owner(accountId)` owner tag, entry and blob ids in the object namespace. This is the attribution channel for foreign changes: the account-level change stream emits only qualified ids, and hydration is where the consumer learns which shared folder a message sits in.

Each `Email/get` answer is reconciled against the ids the batch submitted (`hydrate::reconcile_hydration`, pure and unit-pinned), so every submitted id leaves on exactly one lane. Repeated submitted ids remain repeated submissions: reconciliation drives from the submitted slice, and one correlated response object supplies one outcome for every occurrence. `notFound` alone cannot carry that: an absent `notFound` decodes as empty (see "`/get` response leniency"), and a present one can still omit an id the server also left out of `list`. Outcomes are keyed by the id the CALLER submitted - a response object whose id was not requested or is missing entirely is discarded rather than minted into an outcome, and a requested id carried by two response objects fails retryably as `Contradicted` (its one outcome is a `Protocol(PartialResponse)` failure) rather than taking whichever came first. Ids named in `notFound` emit `Failed` with `NotFound(Message)`; ids answered in neither list emit `Failed` with `Protocol(PartialResponse)` + `Attempt(Acknowledged)`, which the shared recovery mapping retries rather than dropping (a terminal contract violation would lose the id for a condition the next `Email/get` usually clears). `contacts::get_cards` reconciles the same way, routing both classes into `Page::failed_ids` so the consumer preserves the row instead of reading absence as a deletion.

#### `/get` response leniency

`GetResponse::not_found` carries `#[serde(default)]`. RFC 8620 s5.1 makes `notFound` mandatory, but implementations omit it when empty often enough that rejecting the body would fail every sibling call in the same request over one absent empty array. Decoding it as empty is leniency, not proof that every requested id was answered - any caller with a closed per-item accounting contract must reconcile against its own submitted ids.

`SetResponse::new_state()` / `into_new_state()` return `Option`, not a fabricated `""`. RFC 8620 s5.3 makes `newState` mandatory, so absence means a non-conforming server, and folding it into an empty string made that indistinguishable from a state a server really did report as empty - a distinction the per-`accountId` state cache gives its own meaning ("probed, empty" versus "never probed"). Email set and import observations require both a present, non-empty `oldState`
and `newState`. They advance only when the current cache equals the response's
`oldState`, never a pre-call cache snapshot. Create/import and implicit post-submit
sets are observed separately in wire order, so a concurrent change between them
cannot be laundered into a later cached-state guard. An Outlook user expects
that unobserved edit to cause a conflict rather than be silently overwritten.
Missing endpoints leave the cache unchanged. Explicit probes remain state
observations, and changes walks advance from their requested `sinceState`.
The absent and probed-empty cache forms intentionally both supply no guard.
The separate Mailbox observation map supplies no mutation guard and never
substitutes for the lifecycle walk's delivery position.

### The WebSocket request door

The WebSocket transport wraps its established TCP/TLS stream in
`bifrost_net::MeteredStream` and passes it to tokio-websockets `connect_on`.
Both directions share the JMAP transport's `AccountNet` budget with HTTP under
the same registry account id. Admission happens below framing: frame headers,
control frames, message payloads and the HTTP upgrade exchange are included;
TLS records are excluded. Successful reads and writes also feed the HTTP
account meter through its sink handle. Large sends reach the underlying stream in bounded,
paced writes rather than one prepaid message burst. The read path charges each
byte once before the library assembles messages; parsing, correlation routing
and push delivery add no admission. Library and TLS buffering below this
boundary remain outside the plaintext smoothing guarantee described in
`reference/net.md`.

The upgrade uses the shared Net trace recorder described in
`reference/net.md`, under "Trace context". One exchange covers credential
lookup, connection setup and the HTTP handshake, including a 401 retry
against the same validated destination. Each HTTP handshake is an attempt.
A 401 is an answered attempt. A 101 with the wrong subprotocol is also an
answered attempt and ends the exchange as a failed upgrade. The upgrade
deadline records a timeout, while dropping the caller's future records
cancellation. A successful exchange ends at upgrade establishment.

`send_ws` puts an RFC 8887 `Request` frame on the socket and returns the `requestId` it assigned. Three properties that door needs, and now has:

- The frame is the HTTP request envelope plus RFC 8887 metadata: `WebSocketRequest` flattens a borrowed `Request` beside `@type` and `id`, so `Request`'s own serializer is the single encoder for `using`, `methodCalls` and `createdIds` on both doors.
- The id counter is on the client-owned `WsConnection` (in `client_ws.rs`), not on the per-connection `WsStream`, so ids do not restart at 0 on reconnect. A per-connection counter meant a late response from the dropped connection carried an id the new connection was about to reuse - correlation that is actively worse than none.
- `WebSocketResponse` decodes `requestId` (RFC 8887 s4.3.4) and `WebSocketMessage::Response` carries it, so a reader can match a response frame to the request it answers. It was previously dropped at decode, which made two in-flight WebSocket requests indistinguishable on the read stream.
- `frame_stream` runs the session-divergence comparison on every response frame's `sessionState`, through the same `Client::note_session_state` the HTTP door uses - including on a frame whose method responses fail to decode, whose session state was still truthful. The WS door previously handed responses up without ever looking, losing staleness detection on the connection that stays open longest.
- A `Response` frame decodes in a single pass. The frame is not an HTTP response body - it carries `@type` and `requestId` beside the envelope fields - so `WebSocketResponse` keeps `methodResponses` as a raw JSON slice and hands it to `Response::from_frame_parts`, which runs the same per-call success/`MethodError` split (`split_call_results`) the HTTP envelope deserializer runs; an undecodable `error` body stays with its own call there too. It previously decoded the array into a `serde_json::Value` tree, rebuilt a `json!` envelope from it, and deserialized that a second time, re-allocating every method response on every frame. The frame dispatch is hand-written (`decode_frame` reads the `@type` discriminator by itself, then deserializes the variant from the same bytes) rather than `#[serde(tag = "@type")]`, because an internally-tagged enum buffers the frame into serde's private `Content` tree before selecting a variant and a `RawValue` cannot survive that buffer - it re-emerges as the newtype token. The same trap applies to every `#[serde(tag)]` / `#[serde(untagged)]` type in this crate: none can hold a `RawValue`, and the failure is a runtime decode error, not a compile error. Unknown `@type` values are ignored for forward compatibility. A malformed known push payload is converted to an `UnknownFrame` notification, which the push session turns into a broad invalidation so the bad frame cannot hide a state change or terminate the connection. Malformed text envelopes, unclaimed method-response decode failures, and binary frames close the current WebSocket as `WebSocketClosed`, which ends the push session `Failed` with a retryable class; a correlated method-response decode failure still fails its waiter. Session divergence is still checked on the frame's own `sessionState` before the method responses are touched, so a frame whose method responses fail to decode still reports its truthful session state and still fails its own waiter with `EnvelopeDecode`.

- A `maxSizeRequest` guard (RFC 8620 s2) on the encoded frame, matching the HTTP door's refusal to send an oversized batch. It is measured on the FRAME, envelope and `requestId` included, because over WebSocket the frame is the request. It reads the cached positive bound from the request's session snapshot, exactly as HTTP does. An omitted or zero `maxSizeRequest` is left to the cached session validation result rather than enforced as a request that can never fit. Over-limit raises `Error::RequestSizeLimit { max, size }` -> `Request(PayloadTooLarge)` / `ProviderRefused`; the HTTP door can answer `Ok(None)` against a caller-supplied bound instead because `send_methods_within` has that contract, and `send_ws` has none - it either writes the frame or it does not.

The await side is `PendingRequests`, a map of waiters keyed by `requestId`, held with the sink and the id counter in `WsConnection` on the shared `ClientInner` (not the `WsStream`, and not any one push stream) so it outlives any one connection. `Client::send_ws_awaiting` (and `Request::send_ws_awaiting`, the WebSocket counterpart of `Request::send`) registers a waiter and returns a `PendingResponse` that resolves to the correlated `Response`. `send_ws` is unchanged and still fire-and-forget.

Four properties hold that map together:

- **Registration happens under the WebSocket sink lock, before the frame is written.** A server that answers immediately cannot beat the registration, and a reconnect cannot slip between the two, because `connect_ws` installs the new sink and opens the new pending generation under that same lock.
- **A routed frame is not also yielded.** `frame_stream` hands a `Response` - or a `RequestError` naming a `requestId`, or a response frame whose method responses fail to decode - to the waiter for that id, and yields nothing. The outcome belongs to whoever asked for it; yielding a decode error onto the push stream instead would park that caller until the connection died. Everything else is yielded exactly as before, so the push session is unaffected: all push traffic, pongs, unrouted responses, and - importantly - a `RequestError` with no `requestId`, which is how a push-enable frame's asynchronous rejection arrives and what ends the session `Failed`.
- **An unknown id wedges nothing.** `resolve` hands the outcome back when no waiter is registered (an id nobody awaits, or one whose caller was dropped between lookup and send), and the reader yields it as an ordinary response frame.
- **Teardown is generation-stamped.** A waiter is dropped -> its registration goes with it (`PendingResponse` has a `Drop` impl), so cancelled or timed-out calls cannot grow the map. A reconnect (`begin_connection`) bumps the generation and fails every waiter of the connection being replaced with `Error::WebSocketClosed` - `Protocol(PartialResponse)` -> `Retry(SameRequest)`, retryable rather than hanging. A read stream that reaches its end fails the waiters of ITS OWN generation only: an old stream drained to EOF *after* a reconnect must not reap a waiter belonging to the live connection, which is the same leak moved one layer over rather than closed.

### Push and reconnect

Push exposes one Connection lane when WebSocket push is available. Open
creates state but starts no reader. The engine drives `push_stream(lane,
stop, gate)`, which claims the lane lease, connects, re-applies the committed
data-type union and last RFC 8887 push state, and yields `Established`.
Handshake, re-enable, ping and frame errors end `Failed` with their classified
`PushStream` error. Setup timeout, EOF and pong timeout end `Lost`. Stop or
account shutdown ends `Stopped`. The engine owns the 1s to 60s backoff from
`ReconnectPolicy`; only actual messages yield `Healthy` and reset it. The
keepalive probes silent links after 120s, bounding the pong by the 30s setup
timeout. Connection sessions ignore the maintenance gate.

Each push frame is flattened once by `PushObject::decompose`, the same
decomposition the EventSource lane uses (see the transport section above):
groups are unwrapped in wire order, every `StateChange` merges into one
per-account, per-type change set, the last present `pushState` wins and is
the one remembered for reconnect, and token-free notifications are routed
before the merged state. An `EmailPush` is new mail in one account and routes
exactly as that account's Email state change would, collapsing into a
same-block Email or EmailDelivery entry for the account rather than emitting a
second hint. A `CalendarAlert` reports a reminder, not a data change, so it
emits no hint: an enterprise user expects the reminder, not a full account
repoll. The WebSocket frame decoder forwards `EmailPush` and `Group` frames as
push objects; an undecodable one is a malformed push and invalidates broadly.

Push routing uses the open-time `PushRouting` snapshot. Primary Email and
EmailDelivery changes share the Email cursor; Mailbox maps to Mailbox;
Thread has no cursor; unknown primary types invalidate broadly. Seeded foreign
Email changes target the one foreign Folder cursor. Unseeded account IDs and
foreign Mailbox/Thread changes are ignored. Unknown payloads invalidate
broadly and continue. Every successfully read frame reports `Healthy`.
Subscribe, unsubscribe and close keep their three-lock transaction order
(subscriptions, enabled union, push state); the desired union is reapplied
on every new connection. Each handle records its accepted scopes. A handle is
`jmap-ws-<32 hex>`, 128 random bits (a failed entropy source is `Internal`),
because bifrost-sync retries an orphaned handle against whichever instance of
the account is current, and a per-instance counter let a replacement mint the
orphan's string; an unsubscribe of a handle the registry does not hold is `Ok`
before any other lock or frame. Push without the WebSocket capability is a
whole-request `Unsupported`, answered before any scope is judged; a departed
share or a scope with no JMAP push data type is refused on its failed lane,
and a request of nothing else is `Ok` with no handle. Withdrawal
marks a scope ineligible and wakes the live push lane. The WebSocket type union
shrinks only when its last eligible scope is withdrawn. Hints for an
ineligible scope are suppressed even when a sibling still needs the same
type. Restoring a scope makes its existing subscriptions eligible again. An
enterprise user regaining access to a shared folder gets notifications again
with no need to resubscribe. Reconciliation uses the same lock order as the
subscription operations. The next connection recomputes eligibility after a
failed frame. There is no broadcast adapter or terminal latch.
Close disables push under the existing bounded transaction and joins no reader.

Lifecycle yields `Polled` only after a complete successful pagination burst
and its state commit, or after a successful reseed commit. The engine owns
failure pacing; the provider retains its healthy cadence and session-change
wake.

`scope_lifecycle_stream` polls `Mailbox/changes` against the primary mailbox state, hydrating changed names and emitting `ScopeLifecycle::Created`/`Renamed`/`Deleted` before publishing names and position together. A transient name-hydration failure leaves the state unchanged for replay; terminal/engine classes emit `Terminated`. Renames emit only when the stored and hydrated names differ and carry both names even when the stable scope id is unchanged.

On `cannotCalculateChanges` or `tooManyChanges`, lifecycle fetches a full
`Mailbox/get` name snapshot, diffs it against its known names, emits net
`Created` / `Deleted` / `Renamed` events, then installs the snapshot state and
resumes polling. Unchanged names emit nothing. Transient snapshot failure
retains the old names and state; permanent failure terminates visibly. The
normal poll pause bounds reseed attempts, and each reseed resets the burst
guard. Names and position commit together only after the diff has been yielded;
dropping a partial reseed leaves both unchanged so a new reader can replay it. History expiry is conforming and does not trigger that guard's
provider-contract termination. Changes entirely inside the expired interval
with no surviving scope cannot be reconstructed from the snapshot.

`ChangesWalk` handles delta and lifecycle; `InventoryWalk` handles anchored inventory. Separate types prevent calling a mode-specific guard on the wrong walk while preserving each recovery path: engine-owned delta scopes restart, lifecycle reconciles names locally on expiry, and inventory tolerates `queryState` churn but restarts on a lost anchor.

This poller uses `ChangesWalk`'s changes guard for each `Mailbox/changes` pagination burst. The engine drives this stream for the account lifetime, so an unguarded spin would become a permanent hot poll loop. The guard resets at each poll pause because a state may legitimately recur across separate polls. On a guard fault, the stream yields `ScopeLifecycleEvent::Terminated(Protocol(ContractViolation))` and ends, before emitting the page or committing its state.

The follow-up `Mailbox/get` batches at `maxObjectsInGet` on its own. It was previously bounded only incidentally, by the `maxChanges` the changes call happened to carry - which is fed from the same limit, but that is a fact about the call site, not a bound the read may assume. Its `notFound` and its silent omissions are ONE case and take one path: reconciliation drives from the submitted ids, so an id in either lane lands in the created-then-deleted rule below. RFC 8620 §5.1 gives both the same meaning here - the mailbox is not there any more - and a `notFound` id is by construction absent from `list`.

Two shapes decide which event a change is, and both are about what the CONSUMER has already been told, not about which change collection the server filed the id under:

- **An id the poller holds no name for is a discovery, not a rename.** `updated` is not evidence of a prior announcement: the poller's window opens at the state seeded at `open`, so a mailbox created before that state and renamed after it arrives as an `updated` id the names map has never seen. It used to emit `Renamed { old_name: "" }`, asserting a previous name that never existed and handing the consumer a scope to move rather than one to create. It now emits `Created`, which is both the honest event and the only one that establishes the scope. An id in `created` is `Created` regardless of the names map.
- **A create that vanished before it could be read is surfaced as `Created` then `Deleted`.** An id named in `created`/`updated` that the follow-up `Mailbox/get` answers in neither `list` nor at all was destroyed between the two calls. The state commit cannot be withheld for it - the mailbox is gone, so no later poll will ever mention that id again and there is nothing to replay - which is exactly why the create must be surfaced here or be lost to the lifecycle stream forever. Emitting the pair keeps the engine's per-folder cursor model sound: the scope is established and then torn down, which is what happened on the server, whereas a lone `Deleted` names a scope the consumer never had. Ids the same response already reports under `destroyed` are left to that loop, and an id the poller never knew and that was only `updated` takes the same `Created` then `Deleted` pair: an unknown `updated` id that the get does answer is announced as a discovery, so one that vanished is a discovery torn down. An enterprise user sees no folder either way, and the pair removes any scope the consumer acquired by another route rather than leaving a ghost folder. An id the poller already announced gets only `Deleted`. The 300s poll pauses select on the shutdown token, so the stream ends promptly for a consumer still polling after `close()` (pull-based, so it cannot leak either way). Foreign-account mailbox lifecycle is not polled (see Foreign accounts).

### Mutation pipeline

`bulk_set_flags`, `bulk_move`, and `bulk_destroy` share a `mutation_stream` engine. Targets batch at `max_objects_in_set` clamped to `[1, 500]`. Unversioned narrow keyword patches that do not add `$draft` omit `ifInState`. Whole-keyword replacement, additions of `$draft`, moves and destroys use the exact state of their eligibility reads and retry once after `stateMismatch` (see "Generic mail mutation eligibility"). Other call errors can terminate the stream with `SyncEvent::Terminated(AccountError)`. `set_flags` admits only the four modeled `FlagOp` variants after account validation, and the lower patch builder returns an error for any variant that reaches its fallback. Local routing outcomes and final eligibility refusals or skips are emitted
before the next request. Set outcomes are emitted as soon as the response is
classified. An unversioned conflict retry rebuilds eligibility for the
targets still awaiting a verdict.

An empty additive/subtractive flag operation is a caller error, not a no-op.
`FlagOp::validate_for_account` runs before any routing or batching and rejects
it - along with a wholly empty patch and a patch naming the same flag in both
sets - as a single `SyncEvent::Terminated(Request(Malformed))`. Nothing is
routed, no state is probed, and nothing reaches the wire. The former
`SkipFlags` `mutation_stream` kind, which answered such operations with
per-target `MutationSuccess::Skipped`, is gone with the contract that required
it.

Each bulk target is routed independently: its owner-qualified id selects that
account's `Mail` handle and its own Email-state cache, then carries only its
native id in the account-scoped `Email/set`. A batch never mixes accounts. The
returned outcome still uses the original qualified id. A target with no usable
route (see "Owner-qualified ids") is answered on the item lane with a local
`NotFound(Message)` before any request, never `Skipped`: the absent-target skip
needs the server to confirm the message is gone.

`bulk_move` additionally validates the destination against each target's
owner and fails the mismatched target on the item lane as
`Request(Malformed)` (`RecoveryClass::ClientBug`) before anything is sent,
the same call bifrost-graph makes for a cross-mailbox move. The destination
is a single `MembershipScope` for the whole call, so with mixed-owner targets
it can be right for some and wrong for others; owners are compared as the
declared accountIds, independent of whether the named account is still
registered. A destination naming no account is refused by name as a local
`NotFound(Mailbox)`, not as cross-account: its owner is unknown. This is not a
politeness check: `Email/set` resolves the message and the mailbox inside ONE
`accountId`, so one account's mailbox id sent to another account is not
rejected by the server - it names whatever mailbox that account holds under
the same id, and the move reports `Applied` after filing the message
somewhere the caller never asked for.

Per-owner batching is bounded on both axes (`RouteBuffers`). Draining empties
a route in place rather than removing it, so the owner list holds one entry
per account rather than one per input target. A partial batch is flushed once
`batch_size` further targets have gone to other owners, so a quiet share's
short batch cannot be held to end-of-input by a busy one; the wait is capped
at the same input volume a full batch already accepts. Destination
rejections advance the input count and leave directly without occupying
a route buffer.

The account registers each bulk stop with its close gate. Close fences those
submissions synchronously, and a stopped stream wakes from input and from
any HTTP admission wait before its first wire attempt. Each HTTP attempt
checks admission at net's dispatch boundary, including Email/get, scheduled
submission checks and their fallback reads, and Email/set. Each eligibility
result authorizes only local selection under its exact state. The write
requires its own admission. Requests already admitted may settle, with each
settled verdict available to the caller during drain. Targets still buffered
by route or by the versioned ready chunks, and eligible targets whose write
was stopped before dispatch, yield `StoppedBeforeDispatch`. An Outlook user
detaching an account expects completed edits to remain visible and queued
edits to stay unsent.

No idempotency key reaches the account or the wire, so replay safety stays `None` (read-back observes current state; eligible targets may reassert within bounds). Per-id outcomes flow from `SetResponse::updated`/`destroyed`; an id the server names in neither the success nor error collection becomes `Protocol(PartialResponse)` with `Attempt(Acknowledged)`, so unguarded idempotent flag work retries, guarded flag work reconciles with CheckTarget only, and possibly-applied moves/destroys reconcile rather than being fabricated as `NotFound`. `SetResponse::created`/`updated`/`destroyed`, and the create maps of `Email/import`, `*/copy` and `Blob/upload`, report an omission as `Error::IdUnanswered`, as do omitted parse and blob-copy answers; `IdNotFound` is reserved for explicit misses: an omitted create may have landed, so it is never the terminal `MissingField` of a create that came back without its id. That second case - a success-map entry whose id is absent or empty - never yields an id: no create returns an empty `ServerFilterId`, `ContainerId`, `EventId`, `ContactId`, `EmailId`/`DraftHandle` or submission id. The standalone draft, mailbox, filter, event and contact creates report it through `error::created_or_unidentified` as an acknowledged success, `Created` without an id, whose `CreatedWithoutIdentity` warning carries the `Protocol(MissingField)` leaf with `Attempt(Acknowledged)` evidence: the object exists, and an enterprise user whose save worked expects "saved", not a failure that invites saving it twice. The send doors, whose operation did not complete, return that same leaf (`error::require_created_id`) inside their committed-unidentified partial-commit record. Every direct single-id reader and the shared mail-set classifier translate the request-stamped answer through the ordinary account error boundary. No caller supplies a substitute method name or guessed guard. Guarded unanswered writes narrow idempotency; unguarded writes retain the operation's recovery advice. Send cleanup reports an unanswered destroy as `CompensationOutcome::Unconfirmed`. A `stateMismatch` surviving retry emits `Failed(ConcurrencyConflict)`; real per-id set errors map through the mail-set classifier `classify_set_response`. Empty additive/subtractive flag operations, wholly empty patches, and patches naming the same flag in both sets are rejected up front as `Terminated(Request(Malformed))` rather than transmitting empty patches. `bulk_move` accepts only `MembershipScope::Mailbox`.

### PIM primitives and conveniences

`pim.rs` re-exports the internal mail doors from focused modules under `pim/`.
`pim/mail_mutation.rs` owns the single-target and thread mutation workflows;
`sync/mail_set.rs` remains their shared executor with bulk mutations.
`pim/submission.rs` owns the send pipeline and its partial-commit records,
while `pim/body.rs` constructs compose bodies and attachment handles.
Calendar account doors stay in `calendar_ops.rs`; their pure projection,
recurrence and time conversions live in `calendar_mapping.rs`. Shared recurrence
validation and range overlap remain in `bifrost-types`; duration syntax remains
in `calendar_event/value.rs`. Message/thread field mutations resolve `MutationTarget::Thread` via
`Thread/get`. Narrow keyword patches preserve unrelated properties.
Thread keyword and membership updates and Trash destruction split large
Email id sets at the account's bounded `maxObjectsInSet`. A later failure
retains earlier acknowledged writes as partial-commit steps. The email state cache advances compare-and-swap style from each response. Gmail labels, Graph categories/extended properties return `Unsupported`. `Thread.emailIds` decodes as optional, because a `/get` may project it away; both readers (`thread_hydrate` and the mutation-target expansion) reject a response that omits an explicitly requested `emailIds` rather than treating it as an empty thread. Both also correlate the Thread row to the requested id (`GetResponse::answer`): an unrelated row would move, flag or destroy another conversation, so it, a silent answer, or a contradictory one fails retryably as `Protocol(PartialResponse)` scoped to the thread, and only an explicit `notFound` is `NotFound(Thread)`. The already-in-Trash membership guard reads each member's `mailboxIds` from the one row correlated to it. `thread_hydrate`'s member `Email/get` skips a member declared `notFound` (deleted between the reads) but fails the whole hydration retryably for a member left unanswered or carried by two rows, since a `ThreadHydration` has no per-member failure lane and a conversation silently missing a message is worse than a retry. That expansion failure is reported under the MUTATION's `AccountOperation`, not `HydrateThread` - the thread lookup is an implementation detail of the mutation, and the operation drives the recovery class the engine derives.

`patch_mailbox_membership` (`add_to_container` / `remove_from_container`, and
the two legs of `move_thread` / `delete_thread`) applies the same owner check
`bulk_move` does, for the same reason: the account layer routes by the
TARGET's owner but takes the container id as given, so one account's
container id on another account's route resolves in that account's
namespace. Owners disagreeing is `Request(Malformed)` raised before
`resolve_target` runs; a container naming no account is a local
`NotFound(Mailbox)`. A thread's owner is decoded from its owner-qualified id,
exactly like a message's (the thread-routing section below); other target
shapes are left to `resolve_target`'s `Unsupported`.

`attachment_upload` stores bytes through the upload URL in the same account selected for draft editing (Submission when present, otherwise Mail), and returns an opaque handle carrying both the blob id and its source account. Blob ids are account scoped: a send to another account uses `Blob/copy` and the destination id before constructing the Email body. Handles without a source account are refused because their owner cannot be established safely. A handle whose source account the live session no longer holds (a share revoked since the upload) is a local `NotFound(Account)` with `AbsenceEvidence::Local`, checked before the same-account fast path and before any `Blob/copy`. `Account::upload` refuses an upload answer naming another `accountId` (`ResponseAccountMismatch`, a write whose outcome is unreadable), so no blob ref, attachment handle or inline part ever carries another account's blob id. `draft_create` works against Drafts and creates through the primary Submission account when it exists; mail-only accounts create on their primary Mail account. Draft handles, immediate `SubmissionRef::Message` ids, `SentCopy::Filed` ids and scheduled handles are owner-qualified like every id (see "Owner-qualified ids"). `draft_update`, `draft_discard` and `draft_send` route the handle to the Mail account it names, whichever account is the Submission primary now: `draft_update` checks for a pending submission through that account's own Submission view, `draft_discard` makes the same check, and `draft_send` submits through it, refusing `SubmissionUnavailable` when the account has none. `cancel_scheduled_send` and `reschedule_send` route the handle to the Submission account that minted it (the session's Submission primary, or any session account the live session still lists with Submission, with or without Mail; a slot cached at open is not enough); the replacement a reschedule creates is bounded by that owner's own `maxDelayedSend`, read from the live session. Neither is gated by `scheduled_send`, which describes scheduling a new send through the Submission primary: an Outlook user whose window was closed after queueing still expects to cancel, and cancel needs no window, while reschedule refuses `Unsupported(ScheduledSendUnavailable)` only when the owner's own window is zero. Cancel's `EmailSubmission/set` is added with `call_as`, so a refresh that withdrew Submission between routing and request still keeps it off the wire. `draft_send` refuses when the session has no Submission family (or, scheduled, a zero window). A handle naming no account, or an account this session cannot reach with the capability the door needs, is a local `NotFound` (`Draft` for a draft handle, `Message` scoped to the `Submission` for a scheduled one) before any request: an Email or EmailSubmission id is only unique in its account. A send scheduled before ids were qualified cannot be cancelled or rescheduled with its old handle; `scheduled_sends_list` re-keys it. That door (`pim/scheduled.rs`) walks every session account with Submission, by the same owner rule as the handle doors: per owner an `EmailSubmission/query` for `undoStatus: pending` paged under one pinned `queryState` until `total` or an empty page (a moved state is `ConcurrencyConflict`, a page from the wrong position or a repeated id a contract violation), then `EmailSubmission/get` in `maxObjectsInGet` chunks. A row read back `final` or `canceled`, or `notFound`, left the queue between the two calls and is not listed; a row with no readable status stays, since the query just matched it. `pending` is RFC 8621's "may be possible to cancel", so an immediate send the relay is still handing off can be listed and its cancel refused; `send_at` tells it apart. A page served from a position other than the one asked for, or an empty page short of the reported `total`, fails that owner's walk rather than ending it with sends missing. Each item carries the owner-qualified handle, the `emailId` the submission reports (owner-qualified, possibly naming an Email since destroyed by another client) and `sendAt` in whole seconds. Each readable owner is then swept for held Emails whose send went out (see the scheduled-send paragraph); the sweep's failures never reach the listing. An owner whose queue cannot be read is a `skipped_scopes` entry scoped `ErrorScope::Owner`, so an unreachable delegate never hides the user's own queue nor reads as an empty one; only a call where no owner could be read is `Err`, and a session with no Submission account refuses `Unsupported(SubmissionUnavailable)`. The door is unflagged (no `PimMethodSupport` field); `SyncEngine::scheduled_sends_list` forwards it to the provider. `draft_update` is described below under "Draft update is a replacement Email". `draft_discard` destroys only an Email it has just proved to be an unsent draft, within the limits below (`pim/drafts.rs`): it reads the Email's `id` and `keywords`, refuses `Unsupported(RequestShape)` scoped to the message when `$draft` is gone or (where the account has a Submission view) a `pending` or `final` submission names it, using `draft_update`'s `check_editable`, and destroys under `ifInState` set to that read's Email state. A `stateMismatch` re-runs the read and both checks, up to three attempts, then surfaces as `ConcurrencyConflict`; an Email the read confirms gone is success, as a destroy's `notFound` is for this operation. An Outlook user discarding a stale draft handle expects never to lose the sent message, or the Email a pending schedule needs. Limits: `ifInState` covers Email state only, so a submission another client creates after the query without moving Email state is not seen, and a server may purge `final` submissions, so an empty query is not proof the Email was never sent. `send_message` creates the draft `Email` + `EmailSubmission` in one request, the submission naming the Email by its creation id (`"emailId": "#c0"`, `"#i0"` for `send_raw_message`'s import; RFC 8620 s5.3), never a nested `#emailId` result reference, which RFC 8620 s3.7 resolves only on method arguments, then `onSuccessUpdateEmail` to Sent (or `onSuccessDestroyEmail` when `save_to_sent == Some(false)`, except a scheduled `send_message`, whose Email is created held with no `onSuccess*` action and no implicit `Email/set` to read, see the scheduled-send paragraph). All three sends read the per-item answer of the implicit `Email/set` that RFC 8621 s7.5 runs for the `onSuccess*` argument, keyed by the Email's native id, through one classifier (`take_implicit_email_set`). On the Sent move, `updated` is `SentCopy::Filed` with the Email's owner-qualified id; `notUpdated`, or a method-level error other than `serverPartialFail` (RFC 8620 s3.6.2: no change made), is `NotFiled { MoveRefused }`; an absent, undecodable or `serverPartialFail` response, or one silent about the id, is `Uncertain`. Both carry a `Warning`, with no `AccountError` that might invite a resend. An explicit `notFound` reports that the Email was gone when the server tried to file it. Other refusals or unconfirmed moves warn that the Email may remain in Drafts. The receipt id of an immediate send is `SubmissionRef::Message` of that Email (`submitted_email_ref`), unless the implicit answer established the Email is gone - an applied destroy, or `notFound` for either the move or the destroy - when it is `SubmissionRef::Correlation`; a refused or unconfirmed outcome stays `Message`, since the Email may still be there. On the destroy path the receipt is `NotRequested` whatever the answer, because nothing targeted Sent. Whenever the implicit step was refused or not confirmed (move or destroy, immediate or scheduled, all three sends), `SendReceipt::staging` names the Email by its owner-qualified message id (`None` when the server named it nowhere, see below) with `StagingAction::{FileToSent, Destroy}` and `StagingOutcome::{Refused, Unconfirmed}`: an enterprise user expects a sent message never to sit unseen in Drafts looking unsent. It is a message id, not a `DraftHandle`, so it is never offered for editing or sending again; a refusal proves the step changed nothing, not where the Email is; an explicit `notFound` is absence and names nothing. A scheduled send's surviving Email still backs its pending submission and is what a reschedule resubmits, so it is not cleaned up while the schedule is pending. `send_raw_message` imports the uploaded blob before submitting it, with no explicit envelope, except for a read receipt: a top-level `multipart/report` whose `report-type` is `disposition-notification` (RFC 8098) or `global-disposition-notification` (RFC 6533) is submitted with an empty `mailFrom`, the null reverse path RFC 8098 s3 asks for so a receipt never bounces to someone who did not ask for mail, and RCPT TO from its own To/Cc/Bcc, one per mailbox, first spelling kept. The rule is `bifrost_mime::HeaderMap::read_receipt_recipients`, the one IMAP submits by, with no local copy. A second Content-Type field beside such a declaration, a `multipart/report` giving more than one `report-type` (repeated, or plain beside an RFC 2231 continuation, or a repeated section), whose reading would otherwise depend on parameter order, a `report-type` in RFC 2047 encoded-word form (which only a tolerant reader decodes, however a quoted-pair or RFC 2231 sections spell it), a malformed header line, or recipients that fail the checked address grammar or name nobody, is `Request(Malformed)` before any call; a server that does not allow the empty `mailFrom` refuses the submission and that refusal is reported, never retried with a non-null path. The submission result is examined before the preceding Email create/import result, so a malformed Email result cannot hide an acknowledged submission. After email creation or import succeeds, only a submission `notCreated` entry or a method-level error correlated to the submission, excluding `serverPartialFail`, permits best-effort `Email/set destroy`, and that destroy is guarded (`discard_created_send_email`): once the refusal is answered the Email is a visible draft, and an Outlook user expects a refused send to leave no stray copy but never to lose what another device or delegate did with it meanwhile. The destroy runs under `ifInState` set to the `newState` of the send's own create or import answer; a `stateMismatch` is rechecked with `Email/changes` from that state, and the Email named in `updated`, `destroyed` or `created` is kept, while an untouched one is retried under the walk's `newState` (three attempts, eight pages per walk). Before every attempt an `EmailSubmission/query` asks whether a `pending` or `final` submission names the Email, since a submission need not move Email state; one that does keeps the copy and marks its `Created` step `Blocking`, because that submission may be sending the message, and a copy kept because the walk found it changed is queried again, since the change may be a rival send filing or removing it. That query (`email_submitted`, shared with `draft_update`, `draft_discard`, `draft_send` and reschedule) takes an empty answer as proof of no submission only from position 0 with a `limit` above zero; any other empty page fails closed. No usable anchor state, a failed or uncorrelated changes walk, a failed query or exhausted attempts keep the copy too. A kept copy records no compensation and adds a support-only note; a destroy answered `notFound` records none either (the Email is gone, but this call did not remove it). The same limit as `draft_discard` applies: a submission created between the query and the destroy without moving Email state is not seen. The Email leg of a failed submission is classified once (`email_leg`): an identified create is a committed `Created` step, compensated on a proven refusal; a create answered with no usable id is a committed `Created` with unknown targets, and an unanswered, contradicted or undecodable create is an uncertain `Created` sibling. Beside a proven submission refusal, both are `AuxiliaryResidual`: the user can retry the send without first finding an unidentified working copy that may be in Drafts. An uncertain submission still follows the normal reconciliation plan. A proven Email refusal explaining why the submission could not resolve its reference remains a support-only diagnostic. Missing, undecodable, or incomplete submission results retain the Email and the leaf classification, with an Uncertain Blocking Submitted primary and any readable committed Email identity, requiring reconciliation before another send; a missing or empty created Email id also cannot produce an empty `ObjectId`. After an acknowledged submission, the submitted Email is named by up to three sources (`submitted_email_id`): the create or import answer's id, the response's `createdIds` entry for its creation id (every send door sends an empty `createdIds`, which asks the server for the map, RFC 8620 s3.3), and the `emailId` the correlated submission create echoes. Every source that names an id must name the same one. Any source naming an Email beside a refused create, two that disagree, or a malformed `createdIds` entry (not a string, empty or not a valid native id, or a key repeated with different values, which a JSON parser would otherwise collapse last-wins) is `Protocol(ContractViolation)` and identifies nothing; that contradiction stays an error whose record commits the submission (`Blocking`) and records a `Created` step with unknown targets only when the create's own answer proved one (a correlated `created` row counts, even with no usable id), never beside a refused create. The response envelope keeps `createdIds` raw, so a malformed map never fails the decode of an acknowledged send. A create that was not refused but named no usable id (or went unanswered), with no source naming one, is still a sent message: the submission's `#<creation-id>` resolves only once the Email exists. Such a send is `Ok` (`unidentified_receipt`): an immediate one is `SubmissionRef::Correlation` over `jmap-submission:` plus the owner-qualified EmailSubmission id, or `jmap-local:` plus 128 random bits when the submission was unnamed too (a process-local clock-and-counter token if entropy fails, never an error); a scheduled one is `Scheduled` with its handle, else `ScheduledUnidentified` over such a minted token. An enterprise user expects an accepted send shown as sent or scheduled, not a failure inviting a duplicate. Its implicit `Email/set` transition is observed, but no per-item answer can be attributed, so the Sent copy is `Uncertain` (or `NotFiled` on a method-level refusal, `NotRequested` on the destroy path), never `Filed`, and `staging` keeps its warning with `email: None`, so the user still learns a working copy may remain in Drafts. The email state cache advances before any cleanup. `draft_send` submits an existing draft and moves it to Sent, resolving Sent and Drafts from a single `Mailbox/get` via `role_mailboxes`. Both immediate and scheduled sends read the addressed Email's keywords and From before submitting. Explicit absence returns NotFound(Message). Eligibility is `draft_update`'s `check_editable`, the check `draft_discard` runs too: missing `$draft` (an omitted keywords property included, with wording that claims no state the response did not establish), or a `pending` or `final` `EmailSubmission` naming the Email (one `EmailSubmission/query` through the owner's Submission view), refuses `Unsupported(RequestShape)` scoped to the message before any write. Keywords are case-insensitive. An Outlook user expects a stale handle to refuse after a successful move clears `$draft`, and a message already scheduled or sent never to go out again because a failed Sent move left `$draft` set. Each attempt first reads the EmailSubmission state (`EmailSubmission/get` with no ids, before the draft read and the query) and submits under `ifInState` with it: of two concurrent sends of one draft only the first create lands, the other answers `stateMismatch` (provably not applied) and re-runs the whole preflight, which finds the winner's submission and refuses. Unrelated submission traffic moves the state too; up to three guarded attempts absorb it, then the mismatch surfaces as the refusal it is. A scheduled release time is rechecked before each dispatch. Limits: a server that purged a `final` submission (or a relay that discards submissions once accepted) hides the earlier send. A reschedule of the same Email is seen from either side: its replacement create is guarded too and queries for this send first (see the scheduled-send paragraph). Draft and identity read failures carry idempotent recovery because submission has yet to run. Both paths resolve `identityId` from the saved From, preferring an exact match over a same-domain wildcard, through the same reconciled `Identity/get` a send makes. Missing or unusable From or an unresolvable identity refuses before submission. Immediate sends let the server derive the envelope. With `scheduled = Some(at)` and a positive `maxDelayedSend`, the path validates the instant and also reads To/Cc/Bcc to construct the explicit envelope with `holduntil`. Missing recipient addressing refuses before submission. A successful response returns the `EmailSubmission` id as `SubmissionRef::Scheduled` for cancel or reschedule. Every send door (`send_message`, `send_raw_message`, `draft_send` and the reschedule replacement) asks for `createdIds`, and the submission is named from two sources (`named_submission`): the create's answer id and the map's `submit0` entry. Agreeing sources, or one alone, name it; two that disagree, a malformed or empty entry, or a map that is not an object name nothing, and that only costs the handle (a disputed id is never published, in a receipt or an error record). A submission refusal (or a `stateMismatch`) beside a `submit0` entry, usable or malformed, is contradicted by the server's own record of a create: it is an uncertain submission, never retried by the guarded `draft_send` and reschedule loops and never followed by the Email cleanup, since the message may be queued. On the failure path the Email leg weighs the map the same way (`email_leg`): an answer-named id the map disputes is unidentified; an Email whose answer proved the create without an id, or said nothing (an unanswered id, a missing call, `serverPartialFail`), is recorded by the map's id so the user can find the working copy in Drafts, but only an id the create's own answer named is ever destroyed; a refusal beside an entry is uncertain. A correlated, acknowledged creation without a usable id is a queued send, not an error, on this door and on a scheduled `send_message` alike (`scheduled_ref`): the receipt id is `SubmissionRef::ScheduledUnidentified` over the submitted Email's id, and the Sent copy and `staging` of the implicit `Email/set` are reported as for any send, so a refused or unconfirmed filing still names the Email. An error there would read as a failed send and invite a duplicate; an enterprise user expects to see the message scheduled, losing only the handle, which `scheduled_sends_list` can recover. Staging warnings on a scheduled send say the message was scheduled, not sent. The envelope reflects the addressing read before the write. An Outlook user resuming a deferred send expects to keep the same draft and the requested schedule. Its per-call `save_to_sent = Some(false)` is a provider limit, as `SendRequest::save_to_sent` is for Gmail and Graph: the draft is still filed and the receipt's `SentCopy` reports the filing. Honouring the decline would mean destroying the caller's own Email, which may be filed in other mailboxes, be a stale handle to a message already sent, or change between read and submit, and JMAP has no conditional `onSuccessDestroyEmail`; an Outlook user who declines a copy keeps their sent mail rather than lose a message they filed elsewhere. Its post-submit email-state probe is best-effort because a cache refresh cannot reverse a committed send; a later Email mutation advances the cache from its response. Submission creates omit `undoStatus`, which is server-set by RFC 8621. Every submission create carries an `identityId` (RFC 8621 s7 gives it no default), resolved in `sync/pim/settings.rs` from one `Identity/get` of the submission account before any write (by id when the request names one, else a full listing), with idempotent recovery on a failed read. A full listing is an `ids: null` read, which RFC 8620 s5.1 lets a server refuse with `requestTooLarge` once the account holds more identities than `maxObjectsInGet`; JMAP gives no way to page it (RFC 8621 defines no `Identity/query`, and `Identity/changes` cannot start from nothing), so that refusal proves no identity and the send refuses `Unsupported(IdentityListingTooLarge)` before any write rather than reporting a too-large payload, keeping the server's code and cause as evidence. The reason is its own, not `IdentitySelection`, because the remedy differs: an ambiguous choice is settled by naming an identity, while an unlistable account cannot offer one to name, and a UI should say the account has too many identities to list. `identities_list` makes the same `ids: null` read and refuses the same way (`listing_too_large` in `sync/pim/settings.rs`); only the full listing is reclassified, and a by-id read the server refuses stays `Request(PayloadTooLarge)`. A send naming its identity reads that submission identity by id, which the limit does not touch; the raw lane and `draft_send` always list, and an `OnBehalfOf` send with no discovered own address lists the personal account for its delegate first, so naming the shared identity does not spare it that read. An explicitly selected identity always wins; its id must name the account it is used on (the sending account, or the draft's account), and one naming another account or none is refused `Unsupported(IdentitySelection)` before the lookup, beside an explicit draft From too. Otherwise the identity covering the author wins, exact over a same-domain wildcard, then by id; never the server's row order. Addresses compare as addr-specs (`bifrost_mime::parse_addr_spec`): the domain ASCII case-insensitively, the local part exactly after a whole quoted-string is unquoted, so an identity `alias@x` covers a raw From `"alias"@x`. A bare `*` local part is always a wildcard, a quoted `"*"` a literal mailbox. A row without an id, or whose email is not one addr-spec (`garbled`, `user@`, `a..b@x`), is unreadable and never selects. A by-id read whose correlated row has such an email refuses as an identity with no usable address rather than one not on the account. Draft create and update with an identity and no From read that identity the same way and refuse a wildcard, which names no From to store. Failing that the account default is used: the first discovered own address (login address, Principal address and aliases, then session username) that is the address of exactly one concrete identity (an exact mailbox match on any hint first, then a case-insensitive one, since a login address is often typed in another case), else the account's only concrete identity, and a listing holding a repeated, contradictory or unreadable row proves no default. With no default the send refuses `Unsupported(IdentitySelection)`. Bifrost selects an identity; it does not judge permission. A personal or `OnBehalfOf` From that no identity covers stays on the wire with the default identity, because a server may permit an alias it does not list as an identity, and a refusal arrives as `forbiddenFrom` / `forbiddenMailFrom` (`PermissionDenied` with the code kept in wire evidence). A structured send with no `from` takes the resolved identity's address as From, so a scheduled send with neither `from` nor `identity` schedules as the user's own identity: an Outlook user scheduling from their own mailbox expects that. A wildcard identity never supplies From. The explicit envelope follows From, deduplicates RCPT TO, and is sent on every structured send. `send_raw_message` never rewrites the caller's bytes. Its identity covers the message's completely parsed From list, or else its single Sender, or else is the default. A `SendRequest::send_as` routes both sets to a successfully seeded foreign account that advertises Submission, resolves the foreign identity the same way (no own-address hint applies there), and submits with it. `As` makes the shared mailbox the author: a `from` exactly equal to one of the mailbox's concrete identities selects it, which is the door to a multi-identity mailbox because the consumer cannot list foreign identities. Any other `from`, typically the user's own, is overridden by the mailbox default. `OnBehalfOf` keeps an explicit author (as Graph does), selects the identity covering it, and names the authenticated user as Sender: the first discovered own address (configured login address, then Principal address and aliases, each kept only when it is one addr-spec), spelled as discovered, else the default identity of the user's personal Submission account (the registered default when the session marks it `isPersonal`, else the session's only personal Submission account): the identity the session username names, or the account's one mailbox. The session username alone is never the Sender, since RFC 8620 makes it a credential name that need not be a mailbox. With neither, the send refuses `Unsupported(IdentitySelection)` before any write: an Outlook user sending on behalf of a mailbox expects the recipient to see the delegation, not lose it silently. Every id a send-as hands back is foreign-encoded with the object codec, never the foreign account's bare native id: `SendReceipt::id`, `SentCopy::Filed`, and the Email and Submission targets of a partial-commit record, so id-only readers route them to the owning account; the wire (the implicit `Email/set` lookup and the cleanup destroy) keeps the native id. Scheduled send-as is unavailable. Cancel and reschedule route a handle to the account that minted it. The send-as branch runs BEFORE the primary account's Submission check, so a session whose primary lacks Submission while a seeded foreign account has it reports `pim_methods.send_message == false` with `send_as == true`, and a send-as request through it works. That is the documented contract rather than a mismatch: `send_message` describes the ordinary path only (a request with `send_as: None`), and `send_as` answers for routed sends on its own terms.

Before selecting the saved author, `draft_send` checks that
`header:From:all` contains exactly one raw field and that `Email.from`
contains one usable address. An ambiguous or missing author returns
`Request(Malformed)` before staging or submission. An Outlook user expects
to correct an ambiguous sender before it determines the submission identity,
scheduled envelope, or stamped Message-ID.

A draft create or update with an identity and an omitted From resolves the
requested identity and saves its concrete address as From. An explicitly
supplied From (including a clear) takes precedence. The identity is resolved
on the caller's patch before any merge with the stored draft, so a stored From
never masks the identity the caller asked for.

An immediate send's request that includes an `EmailSubmission/set` create
uses the same wire refusal evidence as a reschedule's replacement create.
A 501 with no earlier possibly committing attempt is a proven refusal. An
ambiguous 5xx leaves submission uncertain and requires observation before
retry. Method-level and per-item submission refusals keep their typed handling.

**Draft update is a replacement Email.** RFC 8621 section 4.6 lets a client change only `keywords` and `mailboxIds` on
a stored Email, so `draft_update` (`sync/pim/draft_update.rs`, pure edits in
`sync/pim/draft_edit.rs`) saves an edit as a new Email and retires the old
one. It returns `DraftUpdated`: the replacement's handle, what became of the
original (`OriginalDraft`), and whether the server stored what was written.
The consumer adopts the returned handle before it saves, sends or discards the
draft again. This reverses the earlier design in which `draft_update`
returned `()` and the consumer kept its handle while implementations remapped
internally. JMAP ids are server-assigned and bifrost holds no durable id map,
so a replacement's id can only reach the consumer through the return value.
Graph and Gmail edit in place and return the same handle.

References entries on `send_message`, `draft_create` and `draft_update` are
held to the entry rule every provider's References writer shares
(`bifrost_types::message_id`): an entry that is blank, only brackets, or holds
whitespace or a control character is refused as `InvalidArgument` field
`references` before any read, upload or write, since the server renders the
array into one header every reader splits on whitespace, and a dropped entry
would turn a non-empty edit into a clear. Each entry then loses exactly one
optional bracket pair (`reference_id`) for the bare-id property, or keeps it
for a header-only splice; an empty list is the clear.

The flow:

1. Read the stored draft and the Email state. Refuse a message that has lost
   `$draft`, or that an `EmailSubmission` with `undoStatus` pending (a
   scheduled send: cancel or reschedule it instead) or final (already sent)
   references. A canceled submission leaves the draft editable. An empty
   patch stops here and returns the same handle: it proves the handle is a
   live, editable draft and writes nothing.
2. Write the replacement with the stored keywords and mailboxes, a fresh
   Message-ID (one per call, kept across re-reads: a rejected write created
   nothing and every re-read reads the same Email id, whose From is
   immutable) and `receivedAt` set to
   the save time, guarded by `ifInState` of the read state. A header-only
   patch splices the stored raw message's top-level header block and
   `Email/import`s it, keeping every body octet. A body or attachment patch
   rebuilds the body tree through `Email/set`, carrying untouched parts by
   blob with their own header fields. The replacement uses the domain of a
   single usable author from the patched From or the one raw From field it
   carries, reading the blob for a splice and the top-level headers for a
   rebuild. Repeated From fields, multiple authors, a cleared From, or no
   usable domain yield `localhost`. A user saving an unrelated edit expects
   the draft's From fields to be preserved without arbitrarily attributing
   the new Message-ID to one of them. Only a body with one reading is
   rebuilt: a plain leaf, an HTML leaf or a two-branch
   `multipart/alternative`, optionally the first child of a
   `multipart/mixed` whose other children are attachments (an attachment
   disposition, or a non-text leaf with a Content-ID or filename). A nested
   multipart carrying any field beyond its boundary and transfer encoding, an
   unknown transfer encoding or an ambiguous leaf refuses before any write.
   An enterprise user who changed one part of a draft expects the rest of it
   exactly as left. A rebuilt multipart's preamble and epilogue are not kept,
   because JMAP does not expose them. A carried leaf that ends up as the
   message root keeps only its Content-* fields, so no header field is stated
   twice (RFC 8621 section 4.6). A nested leaf with fields of its own is kept
   inside a one-child `multipart/mixed` rather than lose them. A full
   attachment list (`attachments_inline`) replaces the visible attachments
   (an attachment disposition, or unnamed) but keeps every named inline
   resource (Content-ID or Content-Location). No reading of HTML, or of the
   stylesheets it loads, can prove such a resource unused, and a stale hidden
   image is harmless where a broken one is not. A part with an explicit
   attachment disposition follows the list even when the HTML also uses it:
   an Outlook user who removes an attachment expects it not to be sent, and
   sending bytes the user excluded is worse than the broken reference their
   own removal leaves. A new part with the same
   Content-ID supersedes the stored one: the stored part goes, or stays under
   its Content-Location alone with its Content-ID removed, so one part
   answers each `cid:` reference. Two new parts claiming one Content-ID are
   refused. A named inline resource is removed by naming its stored
   occurrence in `DraftEdit::remove_parts`: an Outlook user who deletes an
   image from the body expects it not sent. The reference is the
   `AttachmentPart` a Full hydration lists in `Message::draft_parts`: the
   part's `partId` bound to the qualified Email id and witnessed by the
   part's blob id and its header fields in order. A content key (blob id plus
   Content-ID) cannot stand in: identical bytes share a blob id on
   content-addressed servers and location-only parts have no Content-ID.
   `draft_parts` is built from the same classifier and the same body
   properties the editor reads, so a reference is issued exactly where the
   writer accepts it, and only on a `$draft` Email whose every leaf has a
   part id and whose part ids are unique across the whole tree (containers
   included). It is separate from `Message::attachments`, whose reader
   meaning is unchanged. A reference naming another Email (or an earlier
   version), no part, a body leaf, a part whose blob or headers differ, or
   one part twice refuses the whole edit; nothing is ever skipped. Removals
   apply first, then the full-list and Content-ID rules to what remains.
   The body plan and removal checks run after each read and eligibility
   check. A header splice requires a nonempty source `blobId` before
   staging cleanup. An Outlook user expects a save that fails for missing
   source content to leave their staging copy intact. The attachment
   preflight decodes uploaded handles and checks their
   source accounts in the current session before staging cleanup or any
   upload. A stale attachment selection can then fail without changing the
   draft's staging Emails. Cross-account `Blob/copy` runs after cleanup, with
   a live route check at use. A `stateMismatch` re-reads and re-checks the
   draft within the attempt limit. The new body plan reuses the transferred
   attachment blobs for that save, avoiding duplicate transfers when cleanup
   or concurrent mail activity advances the Email state. A header-only edit
   reuses its spliced upload for the same source blob. Each import uses the
   latest Email state, keywords and mailboxes after checking eligibility again.
3. Retire the original only when the replacement is identified, distinct
   from the original, and stored as written (an import whose answered
   `blobId` differs was repaired by the server, RFC 8621 section 4.8, and is
   reported with `stored_as_written: false`). The destroy is guarded by the
   state the write produced and is never retried: a mismatch reads whether
   the original survives and reports it, because a stale copy left in Drafts
   is a better outcome than deleting what another client just saved.

A replacement write that may have landed carries a `Blocking` uncertain
`Created` partial-commit record whose incomplete targets name the original
draft as `Source` and carry the minted Message-ID as
`TargetCorrelation::MessageId`, on both writers and both failure exits (a lost
response and an answer that omits the create). Every replacement that
succeeds reports the same id in `DraftUpdated::written_message_id`, which is
how a consumer finds one the server acknowledged without naming. The
Message-ID is positive lookup evidence only: a header search is a text match,
a server may rewrite the field, and a miss does not prove the write did not
land, so the record still gates replay. Both write legs narrow their errors to
non-idempotent, while `DraftUpdate` itself stays idempotent in the operation
table for Graph and Gmail's in-place writes. Whether a leg may have landed is
the shared write-leg classifier's call (see error mapping): a throttled
create is a plain retryable failure with no record, and a throttled destroy is
`OriginalDraft::Retained` with its error. A cleanup failure never fails
the call: the edit is saved, and `OriginalDraft::Retained` or `Unconfirmed`
carries the evidence.

Known limits. The pending-submission check and the guarded write cover two
object types with no joint precondition, so a submission another client
creates between them is not seen. Two concurrent saves of one version can
each leave a replacement. Both survive, so no version is lost. An uploaded
attachment handle that cannot be decoded or routed is refused only at upload
time, after the staging cleanup.

After a send with an `onSuccessUpdateEmail` or `onSuccessDestroyEmail`, the
implicit `Email/set` response carries the post-move state. The send paths use
that state for their compare-and-swap cache advance. `draft_send` probes only
when the implicit response cannot supply a non-empty state.

When a Trash-thread destroy spans several `Email/set` requests, each response's
`newState` guards the next batch. A later refusal or incomplete response after
an earlier delete retains every committed Deleted step and each failing id's
own error. SetProgress drains all ids in the failing chunk and omits unattempted
later chunks. Keyword and membership patches record Updated Repeatable effects;
guarded thread destroy records Deleted Repeatable because each public replay
re-resolves membership and reads a fresh state. A missing newState after a fully
confirmed chunk is an effectless ParseFailed barrier with committed ids, hence
terminal ProviderContractViolation; a later retryable refusal remains retryable.
Two-leg thread membership operations accumulate both legs and attach once.

The Drafts and Sent role lookup uses a preflight `Mailbox/get` before any
write on structured send, raw send and draft send. Errors keep the public
send operation and the read's transmission evidence, with an idempotent
override. An Outlook user expects a transient lookup failure to retry
without having to check whether the message was sent.

A scheduled send validates the created EmailSubmission id. Missing usable Email
or submission ids after acknowledged creation are committed unidentified
Blocking effects with an effectless extraction primary, not uncertain commits.
They gate before the extraction barrier and project PartialCommit with
CheckTarget, DedupeByClientId and ObserveOnly. draft_create does not: its
operation completed, so an id-less draft is an unidentified success (see the
error model paragraph on create readers).

Dotted patch paths are JSON Pointers (RFC 8620 s5.3 / RFC 6901), so every interpolated token routes through `core::set::escape_json_pointer_token` (`~` -> `~0`, `/` -> `~1`) at every path-construction site: `keywords/{keyword}` (IMAP keywords legally contain `/`), `mailboxIds/{id}`, `shareWith/{principal}`, `addressBookIds/{id}`, `calendarIds/{id}`, and the RSVP participant path. New `format!`-built paths must use the same helper.

The `onSuccessUpdateEmail` payload (`EmailPatch::submitted_to_sent`) is built entirely from dotted-path patches, matching RFC 8621 s7.5's own submission example: `mailboxIds/{draftsId}: null`, `mailboxIds/{sentId}: true`, `keywords/$draft: null`. Assigning `mailboxIds` as a whole value would be a *replacement* and would silently drop any unrelated membership the submitted message also holds (a label-as-mailbox filing, a shared folder). When the caller cannot resolve a Drafts mailbox the drafts path is omitted: the message gains Sent and keeps whatever it had, which is the recoverable degradation.

Scheduled send rides RFC 8621/4865 FUTURERELEASE: when `SendRequest::scheduled` is `Some(t)`, the boundary validates `t` against `max_delayed_send`, forces an envelope, and stamps `holduntil` (RFC 3339) as a `mailFrom` parameter. A scheduled `send_message` returns the **EmailSubmission id** as `SubmissionRef::Scheduled(ScheduledSendHandle)`, the only type `cancel_scheduled_send` and `reschedule_send` accept; `reschedule_send` returns the replacement submission's handle. `cancel_scheduled_send` sets `undoStatus: canceled`; on an owner serving Mail it first reads the row and its Email, and a pending schedule takes the guarded path described below (held and filed alike), any other the plain update. A correlated `updated` is success, an already-canceled submission the server accepts included. Its per-id refusals are scoped `ErrorScope::Submission` and kept apart (`withdraw_answer_error`): `notFound` is a schedule the server no longer holds, `NotFound(Message)` with `AbsenceEvidence::Local`; `cannotUnsend` is one it holds but can no longer withdraw, a terminal `Request(PreconditionFailed)` an enterprise user reads as "too late to cancel", not as a vanished message. Both keep acknowledged-attempt and wire evidence. The cancel leg of `reschedule_send` classifies its per-id refusals the same way. `reschedule_send` first reads the submission and correlates the answer to the requested id: an unrelated, silent, duplicated or contradictory answer refuses before any write (a declared miss is `NotFound`), and a row without `identityId` or without envelope recipients is refused as malformed rather than canceled into a replacement that could not repeat it. Only an `undoStatus: pending` row is rescheduled: `final` (already sent) and `canceled` (withdrawn, typically by a concurrent reschedule that holds the replacement) refuse as `NotFound(Message)` scoped `ErrorScope::Submission`, since the handle no longer names a scheduled send; a missing or unknown status is refused as malformed. A pending submission whose linked Email is confirmed missing is refused `Unsupported(RescheduleSend)` with `UnsupportedReason::RequestShape`, scoped `ErrorScope::Submission`, before any write: the message is still queued and will go out as scheduled, and cancellation can still be requested, but JMAP keeps no copy of a submitted message outside its Email, so nothing can be resubmitted. A `NotFound` there would tell an enterprise user that a pending send is gone. bifrost itself never creates such a schedule. A `send_message` scheduled with `save_to_sent = Some(false)` does not use `onSuccessDestroyEmail` (RFC 8621 s7.5 runs it when the submission is created, which would leave nothing to resubmit): an Outlook user expects to move a scheduled send's time whether or not they keep a Sent copy, so the Email is created **held** (`held_send`): in Drafts, without `$draft`, carrying the fixed keyword `$bifrost-held` and a digest keyword `$bifrost-hold-<sha256 of its Message-ID, NUL, the Drafts mailbox id>`, under a Message-ID minted for it, and submitted with no `onSuccess*` action, so the receipt is `SentCopy::NotRequested` with no `staging`. An Email counts as held only while its current single Message-ID and single mailbox reproduce the digest, `$bifrost-held` is present, and (for the destroying sweep only) `$draft` absent; a copied keyword on another message or a moved Email no longer verifies, and nothing touches it. The digest is a consistency check, deliberately not bound to the Email's server-assigned native id (binding it needs a write after the create, which either opens a held-but-unverifiable window after the submission or splits the single create-and-submit request into a staged phase before it): a same-mailbox, same-Message-ID copy that keeps the private markers and that another client then submits and leaves in Drafts satisfies the sweep and is destroyed by bifrost. Restores are unaffected, since their Email id always comes from the withdrawn submission. The `$bifrost-` keyword namespace is reserved: a caller flag write naming it (`update_flags` in any `FlagOp` shape, versioned or not, and `set_keyword`, matched case-insensitively) is refused `Unsupported` with `UnsupportedReason::FlagOperation` before any request, and the public flag views (hydrated `Message::flags`, flags-only hydration, the inventory flags hash) leave the namespace out, so a client that reads flags, edits one and writes the set back never trips the refusal and a bifrost marker never shows as a user flag change. Every draft door (`draft_update`, `draft_discard`, `draft_send`) refuses an Email carrying `$bifrost-held`, even one some writer added `$draft` to: an Outlook user changes a scheduled message by cancelling or rescheduling it, never as a draft beside its live schedule. A held schedule stays held while its send time moves. Reschedule preflight requests the Email's keywords and hold evidence. An unreadable keyword set or any existing `$bifrost-withdrawn-*` or `$bifrost-dispatching-*` marker refuses before the cancel, preserving the user's existing schedule. Only a caller whose own guarded withdrawal (`ifInState` at the EmailSubmission state its read saw the row pending at) landed may return the held Email to a draft, since a rival withdrawal then loses with `stateMismatch` and no stale answer for an already-canceled row authorizes a restore over a replacement: `cancel_scheduled_send` of a pending held schedule takes that guarded path with the restore riding on the cancel itself (`onSuccessUpdateEmail` keyed by the submission id: `$draft` on, both keywords off), as Outlook returns a cancelled scheduled message to Drafts. RFC 8621 s7.5 runs that patch after a successful update, in the same method as the withdrawal, so no client crash can fall between them; the cost, accepted, is that the patch is conditional on the withdrawal rather than on the Email's current contents. The cancel attaches the patch only when the hold carries no operation markers and one `EmailSubmission/query` (pending or final, naming the Email, `limit` 2 with `calculateTotal`) proves the withdrawn submission is the only one. A dispatching marker can denote a replacement with unresolved cleanup. A withdrawal marker beside a pending row leaves ambiguous evidence of a separate submission. Either leaves the Email held while the requested guarded cancel proceeds, as do a rival and an inconclusive lookup. The implicit `Email/set` answer classifies restoration as restored, gone, refused or unconfirmed. The receipt reports a confirmed withdrawal together with the restoration evidence, so an Outlook user can see that the send stopped even if the draft's return is still unconfirmed. A pending schedule whose Email is not verified held (a filed one, whose Email moved to Sent when the submission was created) gets the same guarded cancel with no patch attached; after the confirmed withdrawal its Email is returned to Drafts by a separate exact-state write, described under "Filed schedules" below. Every other cancel (row not pending, Email gone, no Mail on the owner, a failed read, or a state that kept moving) uses the existing unguarded cancel.

A held reschedule's guarded cancel adds `$bifrost-withdrawn-<generation>-<unix seconds>` through `onSuccessUpdateEmail` keyed by the old submission. Each cancel attempt generates a random 64-bit lowercase hexadecimal generation. Before looking for a rival or dispatching the replacement, the worker must prove its own marker is the sole operation marker on the verified hold and replace it with `$bifrost-dispatching-<generation>` under the exact state of that Email read. A proven refusal of the implicit patch permits installing the dispatching marker directly on a freshly verified, marker-free hold. A missing or undecodable implicit answer requires read-back evidence of the withdrawal. On `stateMismatch` the worker re-reads, up to three attempts. Losing the marker to recovery leaves a committed cancellation and an unapplied replacement. An unanswered claim write only authorizes dispatch when a fresh read verifies the sole dispatching claim. The replacement's `onSuccessUpdateEmail`, keyed by `#submit0`, removes just that claim. Cleanup failure leaves the accepted replacement intact.

Only the worker's proven-unapplied replacement, with no rival from its last attempt and its dispatching claim still the sole marker, can restore it to Drafts. The exact-state patch adds `$draft` and strips the hold, digest and dispatching marker. A lost guard requires a fresh claim check and a fresh rival query before retrying. A failed rival query, rival found, uncertain create or terminal Submission `stateMismatch` leaves the hold. A user whose original send was withdrawn and whose replacement was refused expects to find it in Drafts when it is safe to return it there.

**Filed schedules** (`filed_send`). An Outlook user expects a withdrawn scheduled message back in Drafts, and a message whose send time is being moved to stay a scheduled send the generic doors refuse. A filed Email has no hold keyword, and between a reschedule's cancel and its replacement no pending row names it, so the reschedule claims it BEFORE cancelling: under the exact Email state of the preflight read it adds `$bifrost-rescheduling` (fixed, queryable) and `$bifrost-withdrawing-<generation>-<hint>-<unix seconds>`, `hint` being the first 16 hex digits of the SHA-256 of the original submission id (ids are case-sensitive and servers lowercase keywords). A moved state refuses the claim with nothing written and the attempt restarts from the preflight; a lost answer is read back. The cancel then carries no `onSuccessUpdateEmail`. After the confirmed cancel the worker swaps withdrawing for `$bifrost-dispatching-<generation>` under the exact state of a read showing only its own claim; losing that swap (the cancel door or recovery took the Email over) ends the reschedule with the committed cancel and no replacement. The replacement's `onSuccessUpdateEmail` strips the dispatching marker and the fixed keyword; when an acknowledged create's implicit answer does not confirm that, the worker releases the claim itself under exact state. Who may end a claim follows one rule: its own worker, someone whose exact-state write the worker must lose before it can send another queue-changing request, or anyone once that request's outcome is settled. A worker whose cancel was proven not applied releases its withdrawing claim only while a fresh read shows the original pending or final; canceled by someone else, gone or unreadable, the claim stays for the cancel door or recovery. A worker releases its dispatching claim when no attempt of its generation can have been applied (a rival found, a failed lookup before any create, every create proven unapplied), and, on the same evidence that restores a held Email, returns the Email to Drafts. An unknown dispatch keeps the Email fenced because the provider may have purged an applied submission. Only the explicit abandonment door releases such a reschedule claim without outcome evidence. The restore is a fresh read and a separate exact-state `Email/set`, never a patch riding the cancel, because the move is only right while the Email still sits where its submission filed it: it applies only to a member of the Sent-role mailbox without `$draft` or hold keyword, carrying no marker but the caller's own, when a fresh pending-or-final query finds no submission naming it, and writes `mailboxIds/<sent>` null, `mailboxIds/<drafts>` true, `keywords/$draft` true and the caller's markers null as dotted paths, so other memberships survive. Placement is a heuristic, not provenance: a client resubmitting an old Sent message whose first submission was purged gets it back as a draft; schedules other clients filed carry no provenance and their users expect the same, so none is kept. An Email outside Sent (another client's resend of a received message, a copy already archived) keeps its placement, and the caller's settled markers are still released. A filed cancel first installs a distinct marker in the same fixed-keyword sweep, replacing a withdrawing reschedule claim only when it names the same submission. The exact-state replacement prevents the reschedule worker from taking that claim into dispatch. Once the withdrawal is confirmed, a single exact-state Email write restores Drafts and clears the marker. After a crash, `scheduled_sends_list` can complete that same work from a matching canceled submission on a complete query page. The sweep releases a claim on a matching final submission and leaves pending, missing, or ambiguous evidence alone. Ordinary withdrawing reschedule claims retain their one-hour lease before automatic recovery. A cancel can still stop a send when the Email or its claim cannot be read or written. The receipt reports the withdrawal and its separate draft outcome. Automatic recovery depends on retaining the canceled submission until it can be observed.

An Outlook user needs control of a message even when its provider no longer has the evidence needed for automatic recovery. `abandon_scheduled_send_claim` takes the account-qualified Email id and releases the exact filed claim under the read's Email state. The caller offers it after the user accepts that the message may already have been delivered or may still go out. The operation writes only the claim keywords. A pending submission still protects the Email through the generic submission check, and a released pre-withdrawal claim no longer blocks a fresh reschedule. Releasing a cancel claim also gives up the outstanding draft restoration.

`scheduled_sends_list` runs a best-effort sweep per readable owner. Each call visits one window of 64 held Emails and keeps an in-memory position per owner. It advances over unresolved rows and wraps at the end of the query. Concurrent changes can shift rows across a window. A verified hold with exactly one withdrawal marker older than one hour on the client's clock is restored as a draft only if a pending-or-final query finds no submission naming it. Restoration strips the marker under the exact state of the Email read, which fences recovery against the reschedule worker's claim. The lease gives that worker time to finish. A marker-free verified hold without `$draft` is destroyed under the exact Email state when a final submission names it and no pending one does (final read first). A dispatching marker or ambiguous operation markers leave the Email held. This includes a crash after claiming, an unreadable rival query or refused cleanup. A provider can purge evidence of a dispatched submission, so the sweep cannot safely assume absence for those cases. An unmarked canceled-only or unsubmitted hold also stays in Drafts, as does a sent Email whose final submission was purged before any sweep or whose submission remains pending. A non-bifrost client submitting between the last submission read and the guarded Email write is outside the fence, since JMAP has no guard spanning both types. The `SendRequest::scheduled` contract in bifrost-types states this for JMAP (a `draft_send` files the draft whatever `save_to_sent` says, so it does not apply there). The submission-scoped refusals (declared miss, `final`, `canceled`) are `AbsenceEvidence::Local`, since RFC 8621 keeps the two lifetimes apart and a submission's fate says nothing about whether its Email still exists. The preflight reads wrote nothing, so their failures carry an idempotent override and retry even though `RescheduleSend` is not idempotent. The cancel carries `ifInState` set to the submission read's EmailSubmission state, so of two concurrent reschedules only the first cancel lands: the other answers `stateMismatch` (a method-level refusal, provably not applied), and the loser re-runs the whole preflight, sees `canceled` and refuses instead of creating a second replacement that would send the message twice. Unrelated submission traffic also moves the state; up to three guarded attempts absorb it, after which the `stateMismatch` surfaces as a `ConcurrencyConflict`. The requested time is rechecked before each cancel dispatch, never after a confirmed cancel: an Outlook user who loses a second to the network expects the message to go out, not to find it silently unscheduled. The replacement repeats the original `identityId`, `emailId`, every `rcptTo` address with its parameters, and the `mailFrom` parameters except `HOLDFOR`, `HOLDUNTIL` and `ENVID` (matched case-insensitively; ENVID may be the server's id for the old transaction), then sets the new `holduntil`: an Outlook user moving a send time expects the same sender and delivery options. It then verifies the linked Email still exists, cancels the old submission in its own `EmailSubmission/set`, checks `updated`, then creates the replacement with a new `holduntil`. Once the old submission is canceled nothing stops another door submitting the same Email (a `draft_send` of it, whose `$draft` survived a failed Sent move, passes an eligibility query that skips canceled submissions), so the replacement is never unguarded: each attempt first queries for a pending or final submission naming the Email, then creates under `ifInState` with a state read no later than that query (the cancel's own `newState` first, a fresh `EmailSubmission/get` state after a `stateMismatch`). A rival found is refused `Request(PreconditionFailed)`, terminal, with a partial-commit record of the committed `Cancelled` step and an unapplied replacement: the message goes out once, through the other send. Up to three replacement attempts absorb unrelated churn; exhausting them surfaces the `stateMismatch` with the same record, which claims nothing about what is queued (the write behind the last mismatch may be a rival send). An unguarded fallback was rejected: a failed reschedule can be looked at and redone, a duplicate sent to customers cannot be taken back. Duplicates are prevented while the rival's submission stays observable; a relay that discards a submission once relayed can hide a rival immediate send, the same limit `draft_send` has. A refused cancel cannot leave a replacement submission live. A cancel whose outcome is uncertain (an unanswered or contradicted id, an undecodable result, a wire failure or HTTP answer that is neither `Unsent` nor a proven refusal) returns its leaf with a lone uncertain Blocking `Cancelled` primary on the original submission and no replacement attempted, which projects `[CheckTarget]` with no dedupe: there is nothing to duplicate, only a schedule to look at. A proven refusal stays a plain leaf. A schedule whose Email another client destroyed is refused by this preflight (as above) before the existing submission is canceled. Any replacement failure after confirmed cancellation retains its leaf with a Blocking Cancelled Submission step and the replacement Submitted primary. A terminal proven refusal stays terminal; retryable refusal requires protected PartialCommit reconciliation, and an uncertain replacement adds dedupe guidance. Ordering and the cancel-before-create gate are unchanged.

Search maps the shared `SearchRequest` AST to `Email/query` (query text as a JMAP `text` filter). `search_messages` returns email ids qualified with the account searched; `search` uses `collapseThreads = true`, hydrates the emails' `threadId`, returns thread ids. That projection accounts for every submitted email id (`reconcile_search_threads`), driven by the requested ids through `read_answers` rather than by the rows. An id declared `notFound` (and in no row) was deleted between the query and the get, and is dropped: an Outlook user expects a deleted message gone from the results. An email returned without a non-empty `threadId` is a confirmed match with no thread: it rides `ThreadSearchPage::unplaced` by its requested email id, owner-qualified as `search_messages` returns it, once per page, with a `Protocol(ContractViolation)` scoped to that message, and the page keeps its other threads and its continuation (a page whose every hit is unplaced is a success with empty `items`). It cannot ride `failed_ids`, which is in the item (thread) namespace, and failing the page would let a server that keeps returning it block the rest of the walk; an Outlook user expects the match visible as a lone message. An answer that contradicts itself still fails the page, first failure in query order: an id answered in neither list (`IdUnanswered`), an id carried by two rows or by a row and `notFound` (`IdContradicted`). These are server defects rather than transients, so search makes no retry of its own; the error's recovery class carries that decision. A thread search page never fills `failed_ids`. Its `estimated_total` is the server's `collapseThreads` count, reported as that estimate and never adjusted for unplaced hits. A row or `notFound` entry for an email that was not asked for answers nothing, so no unrelated conversation reaches the results. Thread ids are deduplicated, since `collapseThreads` is not a guarantee that the server collapsed them. Every known `SearchFilter` variant is translated recursively. `Attachment(Any)` is `hasAttachment: true`; `Attachment(MediaType)` is `Unsupported`, because RFC 8621 has no attachment-type condition; `Attachment(Name)` is the bare Cyrus `attachmentName` condition (never `hasAttachment AND` it, which would drop hits and change `Not`) when the session advertises `https://cyrusimap.org/ns/jmap/mail`, whose URI the condition itself puts in `using` through `QueryObject::condition_capability`, and on any other server is verified on the client (below), because RFC 8621 has no attachment-name condition and `text` searches other fields (an Outlook user asking for attachments named "invoice" must not get every attachment-bearing message that mentions the word) and an unadvertised extension is never sent on the chance a server errors rather than ignoring it; a `ProviderQuery` leaf is a verbatim `text` condition (blank is `Request(Malformed)`), so the full-text search among attachment-bearing messages stays composable as `And(Attachment(Any), ProviderQuery(text))`. Before routing or projection, the filter as written is walked (`validate_search_filter`): a blank `From`, `To`, `Subject`, `Body`, attachment name, `ProviderQuery`, `In` (its native mailbox part included) or `Labeled` operand is `Request(Malformed)` wherever it sits, as on Gmail and Graph, because an empty JMAP condition's meaning is server-defined (an empty `subject` substring can match every message). A whitespace-only request-level `provider_query` is no query; a nonblank one goes verbatim. The required non-exhaustive catch-all returns `Unsupported` for the caller's operation so a future shared variant cannot silently become an empty JMAP `AND` that matches everything. Page cursors are opaque position bytes, so the search query pins `receivedAt` desc exactly as the inventory walks do: RFC 8621 gives an unsorted `Email/query` a server-defined order with no cross-call stability guarantee, and paging an unstable order by integer position duplicates and skips results. `route_search` picks the account before the query is built, from the owners of the filter's `In` containers (`search_owner` walks And/Or/Not): no `In` searches the primary, one owner routes both legs to that account and qualifies the result ids with it, two owners are refused `Request(Malformed)`, and an `In` naming an unreachable account or no account is a local `NotFound(Mailbox)` naming it. The `In` arm therefore strips the owner qualifier on the wire - the native part is a mailbox id in exactly the account the query addresses - and the cursor carries the searched account, the primary's included, so a resume cannot cross accounts and an unbound cursor restarts paging. See "Foreign (shared/delegate) accounts".

Client-verified attachment-name search (`sync/pim/search_verify.rs`) serves
`Attachment(Name)` on a session without the Cyrus extension, on both search
doors. The universe is the filter with every `Name` leaf widened (`TRUE` at
even `Not` parity, `FALSE` at odd, constants folded) and the request-level
provider query, walked `receivedAt` desc without `collapseThreads` under its
own `queryState` pin. Each candidate's `bodyStructure` names (requested with
`name`, `type`, `subParts`) are substituted into the original filter; a
constant decides it, and a remaining residual is asked of the server whole,
as one `And(universe, residual, receivedAt window)` read to completion and
intersected with the candidates sharing it. Residual subtrees are never
queried separately: answers read at different moments can both hold for a
message that never satisfied their conjunction. The window's lower edge is a
second early because released Stalwart reads `after` as strict. `Name`
matches a case-insensitive substring of any part name, inline parts
included; an embedded message counts by its own name, not names inside it,
since the user sees the forwarded message as the attachment. A part without
`type`, or a `multipart/*` part without `subParts`, fails the page (under
`Not(Name)` missing evidence would show excluded mail); an omitted `name` is
null. A missing `receivedAt` or `bodyStructure` fails the page for the same
reason. A missing or empty `threadId` decides nothing in the predicate, so
the candidate is verified like any other: on the message door it is simply a
hit, and on the thread door a matching one whose position the page consumed
rides `ThreadSearchPage::unplaced` (owner-qualified email id, once) as on
the server-evaluated projection above. Every non-`Name` leaf is projected before the walk, so an unanswerable
one is refused up front rather than on whichever page first exposes it. One
call consumes at most 500 universe positions and stops at `limit` matches,
so pages can be short or empty while their cursor continues;
`estimated_total` is `None`. A thread search emits a thread at its first
matching member and the cursor (`verify-1:` JSON of criteria, position,
universe `queryState` and the emitted thread ids) suppresses it later; the
criteria bind the universe query, the original filter, the provider query,
the surface and the matcher rule. Residual query work is not bounded when
many messages share one `receivedAt` second: it stays exact and runs long.

`DateRange` uses the Stalwart `sentAfter` and `sentBefore` conditions, with
the session's `urn:stalwart:jmap` capability in `using`. Both wire comparisons
are strict and compare whole-second sent times. The lower bound moves to the
preceding second so the caller's lower edge stays inclusive, and the upper
bound rounds up if it has a fractional second. A bound on a session without
the extension is `Unsupported`. Standard `before` and `after` use
`receivedAt`. An Outlook user searching by send date expects the date filter
to use the original send time for delayed deliveries and imported mail.
Local refusals preserve `Search` or `SearchMessages` through the full filter
tree and cursor conversion.

JMAP send receipts leave `recipients_not_accepted` empty across ordinary,
raw and draft sends, including scheduled submissions. `EmailSubmission` exposes
`delivery_status()` and each entry exposes `smtp_reply()` and `delivered()`,
but these describe asynchronous delivery progress, not the acceptance transcript
of this call. A negative delivery result can follow an accepted submission.
An enterprise Outlook user expects later non-delivery to arrive as a delivery
report, without being invited to repeat an already accepted send. Absence of
recipient entries does not verify delivery; these send doors do not poll for
later delivery status.

Container CRUD is `Mailbox/get`/`set`. Rename and move require the requested
native id in `updated` (including a null value) or surface its `notUpdated`
error. An id absent from both lanes retains its request-stamped metadata as an
unguarded unanswered `Mailbox/set` write; `newState` alone cannot prove that
folder changed. These writes do not alter lifecycle positions; only the lifecycle walk publishes the sidebar changes it delivered.
Rename, move and delete select the
registered owner from the qualified container id; child creation selects its
parent's owner. Wire ids are stripped only for that selected owner, and a
created child returns an owner-qualified id. Moving to the root keeps the
folder in its current account; naming a parent in another account is refused
as `Request(Malformed)` with an InvalidArgument cause, since one Mailbox/set
cannot span accounts. This matches the user's expectation that manipulating
a shared folder acts inside that share. A container or parent naming no
account, or one this session cannot reach, is a local `NotFound(Mailbox)`
before any request, never sent to another account where a same-id mailbox
could answer. Mailboxes surface as `ContainerKind::Folder` (id qualified with the owning account, the primary's included); `Mailbox.role` maps to `FolderRole` (`inbox`->INBOX, `sent`->SENT, `drafts`->DRAFT, `trash`->TRASH, `junk`->SPAM). `container_delete` leaves `onDestroyRemoveEmails = false`, so non-empty deletion fails rather than dropping messages.

Settings use `Identity/get`/`set`, `VacationResponse/get`/`set` (`singleton` id), and `Quota/get`. `identity_update` supports name/signatures/reply-to; default-identity selection is unsupported. Identity ids are qualified with the Submission account that listed them; `identity_update` edits only an identity of that account and answers one naming another account, or none, with a local `NotFound(Identity)` before any request: a same-id identity of another account is somebody else's signature.
Identity and vacation updates require an `updated` answer for the requested id
(the vacation id is `singleton`). A missing per-id answer reports an unanswered
write through `Protocol(PartialResponse)`, matching mailbox rename/move; an
Outlook user must not see settings saved without confirmation.

`thread_hydrate` does `Thread/get` then `Email/get` in order. `message_hydrate` selects headers / preview / full projections and returns blob handles without pre-downloading. `move_thread` and `delete_thread` from elsewhere add-to-target then remove-from-source. When the caller says the thread is already in Trash, `delete_thread` expands the thread and reads each member's active `mailboxIds`; only members present in the resolved Trash mailbox are destroyed, so Sent, Inbox, and other copies survive. The move path resolves the thread once and both membership legs use that fixed id set (`patch_mailbox_membership_of`); the cross-account container check runs for both containers before the resolve. Each leg used to run its own `Thread/get`, so a message delivered to the thread between the two resolves was removed from the source having never been added to the target - it lost its source membership and gained nothing. The two-leg non-atomicity itself is the documented cross-provider shape and remains; each leg now applies the same fixed id set in bounded `Email/set` batches.

Typed message and thread hydration use inventory's membership vocabulary
(`inventory::qualify_memberships`): every mailbox id is qualified with its
account; the primary's stay `MembershipScope::Mailbox`, while a non-primary
account's become `Folder` memberships plus `Owner(accountId)`. The shared
qualifier keeps opening a message in the same mailbox view as inventory and
bulk metadata hydration.

### PIM page cursors

Malformed, retired and out-of-range page cursors are caller state errors:
`Request(Malformed)` with `RequestCause::InvalidArgument`, field `page_cursor`.
This applies to mail search and both contact/calendar codecs. The recovery
class is `ClientBug`, so the ENGINE takes no action; the `page_cursor` field is
the consumer-facing contract, and a consumer seeing it restarts that walk from
page one without surfacing an error (an Outlook user whose saved search page
went stale after an upgrade expects the results to reload). No engine
schema-clear or scope-restart directive is derived.
An enterprise user expects a broken search to leave durable mail and sync
checkpoints intact. Moved result sets still use `ConcurrencyConflict`.

The crate has one persisted payload codec in `sync/page_cursor.rs`, with
anchored and positional variants serving three families of walk. It uses `search-4:` for mail search and
`pim-4:<query method>:` for anchored walks (the retired `pim-3:` and `search-3:`
payloads had no criteria binding and restart paging). The entry points reject the other variant with
`AccountError::invalid_page_cursor`; negative search positions, malformed and
retired formats use that same restart-paging signal. Contact and calendar reject each other's query method. The ambiguous legacy `2:` format is retired: an Outlook user
expects a wrong-collection cursor to restart paging rather than skip objects.

**Mail search (`pim/search.rs`)** is positional:
`search-4:<criteria>:<position>:<queryState>`, qualified with the searched
account. `<criteria>` is the `walk_criteria` digest of the `Email/query` as
built for the wire minus its paging fields (position, limit, total, account):
the filter after dialect translation, the fixed sort and `collapseThreads`.
The owner and `queryState` pins cannot tell two searches in one account apart
(a server may number query states from one counter), so a cursor replayed
with another filter, or across thread and message search, restarts paging
instead of paging that search by the first one's offsets. The decode settles
format, owner and tag before the filter is built, so a retired cursor gets
the restart signal even where its filter no longer translates; the digest is
compared after the build, before any request. It is described under "Known
limitations" below.

**The contact and calendar page walks** - `ContactCard/query` behind
`contacts_list` / `contact_search`, `CalendarEvent/query` behind
`events_in_range` / `event_search` - share ONE implementation in
`sync/page_cursor.rs`, and differ only in id type, query-builder type and
diagnostic wording (each supplies them through the `PageKind` trait). They use
an ANCHORED, state-pinned cursor
instead. The payload is `pim-4:ContactCard/query:` or
`pim-4:CalendarEvent/query:` followed by a JSON three-element array,
`[anchor, queryState, criteria]`. JSON rather than a delimited list on purpose: a JMAP
id and a `queryState` are both opaque and either may contain any character a
delimiter could be, so a delimited list has no unambiguous split, while JSON
escapes its own contents and every element round-trips verbatim. The persisted
cursor wraps that payload in the walked account's native accountId with the
owner codec (`bind_account` / `unbind_account`), for the user's own account as
for a colleague's: the same anchor and `queryState` strings can occur in two
accounts, so the pin alone cannot tell the walks apart. A cursor bound to
another account, or not bound at all (a pre-binding cursor), is refused with
the restart-paging signal before I/O.

`criteria` (`page_cursor::walk_criteria`) binds the walk's selection inside one
account: SHA-256, hex, over the JSON of the query filter as sent plus any
client-side selection the walk applies after hydration (event search's
`include_cancelled`); page size is not part of it. Two address books, two
calendars, two ranges or two search texts can share an anchor id and a state
string, and without it a cursor from book A resumes book B after a foreign
anchor. A cursor minted under other criteria gets the restart-paging signal
too. Hashing keeps literal search text out of the persisted bytes; an unkeyed
digest of a low-entropy query is guessable, so it is not a confidentiality
guarantee.

- A first page sends `position: 0` and captures the response's own
  `queryState` into the cursor it mints. A continuation sends `anchor` with
  `anchorOffset: 1` (RFC 8620 s5.5) and no position, so churn BEHIND the
  cursor cannot shift the window the way an integer offset would.
- The anchor alone is not enough, which is why the state is pinned too. An
  anchor survives reordering AROUND it: an item that moves from ahead of the
  anchor to behind it is returned twice, one that moves the other way is never
  returned, and neither is visible from the anchor, because the anchor is
  still exactly where the server says it is.
- `verify_query_state` compares the served state against the pin BEFORE the
  total, before minting a successor, and before hydration - unconditionally,
  including on an empty or apparently final page. A mismatch is
  `ConcurrencyConflict` -> `Retry(AfterStateRefresh)`, and the call returns
  `Err`: no items, no successor cursor, no hydration `/get` issued. Checking
  afterwards would have already handed the caller items from a list it just
  decided was the wrong one.
- The successor anchors on the LAST QUERY-RESULT id, never on a
  post-hydration survivor. So a page whose every hit was dropped by event
  search's cancelled filter, by the scoped walks' membership recheck, by
  `events_in_range`'s local overlap predicate, or by hydration, still names
  where the server continues
  from and the walk goes on correctly.
- A legacy, malformed or wrong-method payload is refused `Request(Malformed)` ("restart from
  the first page"), not reinterpreted: that covers the v1 bare integer (which
  under anchored paging would read as either a stale offset or an id named
  "100") and, just as deliberately, an anchor with no pinned state, since
  honouring one is exactly the unchecked paging the pin exists to end. An
  empty anchor id is refused the same way.
- `anchorNotFound` on an ANCHORED page is remapped to `ConcurrencyConflict`:
  an item deleted while a consumer pages is ordinary concurrent activity. On a
  first page, which never sent an anchor, it keeps the central
  `Protocol(ContractViolation)` reading.

Be precise about what the refusal buys. It prevents SILENT acceptance of an
inconsistent continuation - the caller learns the walk broke instead of
receiving a page it cannot tell is short. It does NOT recover the lost
results, and it does not guarantee the walk ever terminates: a sufficiently
busy query can move the state on every attempt and fail repeatedly, the same
limitation mail search already carries. A restart re-reads the earlier pages,
so the consumer must replace its prior result set or deduplicate ids. And a
stable `queryState` pins the ordered ID LIST only - the hydrated properties of
those objects can have changed underneath it. Nor does every edit invalidate a
walk: `queryState` describes the ordered matching ids, so an unrelated
property edit need not move it, though RFC 8620 s5.5 permits a server to
invalidate conservatively when it cannot tell.

**Why the email inventory walk differs.** `inventory::email_inventory_loop`
allows query-state churn while retaining anchor paging. Its sort property,
`receivedAt`, is immutable, and RFC 8620 s5.5 requires server-defined ties to
stay stable between query calls. Existing surviving messages cannot cross
the anchor. The change cursor seeded before inventory covers new messages
and membership changes behind it, including in legacy mailbox-filtered walks.
A destroyed anchor still causes `anchorNotFound` and a scope restart. Pinning
`queryState` here would instead restart from zero on ordinary delivery and
could indefinitely starve inventory. Contact/calendar list pages can sort on
mutable properties and have no seeded changes replay, so retain their pins.

**Termination on an absent `total`: continue-until-empty, in all three walks.**
Every one of these queries sets `calculateTotal: true`, and when the server
answers with a `total` that total is the authority: `position + served ==
total` ends the walk, exactly. When the server omits it - permitted, since
`calculateTotal` is a request, not a guarantee - each of the three walks
continues until an EMPTY page: every NONEMPTY page mints a successor whatever
its length, and only an empty response terminates.

Both alternatives are unsound, and both were live in this crate:

- **End the walk on an absent `total`** (what `contacts.rs` and
  `calendar_ops.rs` did, via a `?` on the `Option`) truncates at page ONE
  against such a server, and reports the truncation as completion.
- **Fall back to page fullness** (what `pim/search.rs::search_email_ids` did) is not
  a completion test. Note the reason, because this document and three code
  comments used to give the wrong one: RFC 8620 s5.5 does NOT permit an
  arbitrary short non-final page - `ids` runs to the end of the result list
  or to the effective limit, and a server that clamps the requested limit
  must RETURN the limit it used. The honest argument is that an absent
  `total` is not evidence of completion while a conforming EMPTY page is
  conclusive; fullness would additionally have to trust a `limit` echo a
  server may omit, for no gain over asking once more.
  `a_short_non_final_page_still_yields_a_next_cursor` pins the rule on the
  total-bearing branch.

Continue-until-empty is sound for the anchored contact and calendar walks
because the cursor names the last id of a nonempty page, so the next request
either returns more or returns nothing, and nothing is the honest end signal.
It transfers to `pim/search.rs`'s POSITIONAL cursor because the successor position is
the server's own `position` echo plus what it served. The cost is one extra
round trip against a `total`-less server whose last page landed exactly on
the end.

**An implausible envelope is refused, never read as completion.** A present
`total` used to end a walk on `position + served >= total`, which for a
NONEMPTY page inverts the relationship RFC 8620 s5.5 defines: `position` is
the index of the response's first id and `total` is the length of the whole
result list, so the last id sits at `position + served - 1` and
`position + served <= total` must hold. `>` is a CONTRADICTION, not evidence
that the walk finished, and reading it as completion is the same silent-loss
shape as every other termination defect here. All three walks now validate the
envelope before any termination test, and refuse
`Protocol(ContractViolation)` -> `RecoveryClass::ProviderContractViolation`
on: a negative echoed `position` (the response field is an UnsignedInt); a
nonempty page with `position + served > total`; and, in the anchored walks, an
empty id where a continuation anchor would go. `ProviderContractViolation` is
deliberate over the two neighbouring classes - `ConcurrencyConflict` and
`Request(Malformed)` both prevent continuation, and a
restart re-issues the identical request to the identical broken server, so
the caller would spin. An EMPTY page is exempt from the content rules: with no
first id there is nothing for `position` to index, so a position past the end
of an empty page terminates the walk normally. The comparisons happen in `u64`
rather than `i32`, so an out-of-range `total` is compared instead of being
absorbed into the absent-total branch, and an overflowing position is caught
instead of saturating into a false completion.

**The non-termination residual is detectable, and this document used to say
otherwise.** The claim was that a server which omits `total` and ignores
`position` (or ignores `anchor`) is indistinguishable from an unbounded result
set. That is FALSE: the query state is PINNED and verified equal before any of
this runs, so the server has asserted the result list is one stable finite
ordered list, and a walk that does not advance under an unmoved state is a
contract violation rather than a long list. All three walks now detect it, and
refuse with the same `Protocol(ContractViolation)`:

- `pim/search.rs` compares the response's `position` against the position it SENT
  rather than trusting the echo. On a positive positional continuation - which
  only a decoded cursor produces, and which therefore always carries a
  verified pin - a nonempty response must BEGIN where it was asked to; there
  is nothing for a conforming server to clamp against under a state that did
  not move. It also refuses a successor position that fails to advance past
  the incoming cursor. That second rule is a real backstop (it independently
  catches a server echoing `0` for a page requested at 2) but the echo rule is
  strictly stronger and runs first, so nothing reaches it through
  `search_email_ids` today.
- The anchored walks refuse a continuation page that CONTAINS the anchor it
  was told to resume strictly after. `anchorOffset: 1` means strictly after,
  and the pinned state says the anchor has not moved, so re-serving it is the
  server re-serving the window it was asked to leave. This subsumes the
  narrower "the newly minted anchor equals the incoming anchor" rule, which is
  the same condition restricted to the last id.

What remains genuinely undetectable is narrower: a server that advances its
positions and anchors correctly while inventing an unbounded stream of new
ids. That is not a paging defect the cursor can see, and it is the same
exposure any consumer of an unbounded query has.

### Server-side filter scripts

`filters.rs` maps Stage 2 filter primitives onto JMAP Sieve:

- `filters_list` runs `SieveScript/query`, hydrates with `SieveScript/get`, downloads each script's blob, returns `ServerFilter::Script`. The query's id list is however many scripts the account holds, so hydration is BATCHED at the session's `maxObjectsInGet` (`capabilities::max_objects_in_get`, the reader for doors that hold a bare `Account` rather than the `ObjectLimits` built at open) - one unbounded `/get` is a call a server may refuse wholesale with `requestTooLarge`. Each answer is then RECONCILED against the ids that batch submitted, the way `reconcile_hydration` and `contacts::get_cards` do. An id the server leaves out of `list` used to vanish from the returned `Vec`, which reads to the consumer as "that filter does not exist" - a deletion the response never claimed, and one an absent `notFound` cannot disprove (see the `/get` leniency rule). This door has no per-item lane, so the whole page fails, retryably: `error::query_answer` classifies both an unanswered id and a declared `notFound` as `Protocol(PartialResponse)` with `Attempt(Acknowledged)`, the same class `get_id_unanswered` uses and the same answer `contact_update` gives for an unanswered pre-read id. `notFound` deliberately shares that lane rather than taking the terminal explicit-object-miss one: at page level the honest reading of a script the query named and the get disclaimed is a delete that raced the two calls, and the retry's fresh `/query` will not name it again. The downloads are independent of each other, so they run CONCURRENTLY under `factory::api_request_concurrency` (the server's `maxConcurrentRequests`, clamped `[1, 8]` - the same reading the open-time foreign probes use, deliberately one function rather than a second bound that could drift). Serially this was N+2 round trips for N scripts. It is `buffered`, never `buffer_unordered`: yielding in submission order is what keeps the error accounting identical to the serial loop's, where the first failing script in list order is the error the whole call returns. Arrival order would report whichever download happened to fail first.
- `filter_create` uploads the body as `application/sieve`, creates a `SieveScript`, and `onSuccessActivateScript` when asked active. draft-14 lets the server ignore an invalid activation reference and requires an activated script to appear in `created` with `isActive: true`, so an active create whose `created` entry reports `false` or omits `isActive` is still a saved filter (`Ok(Created)`) carrying a `FilterActivationIncomplete` warning that advises refreshing rather than re-creating; it is judged independently of identity, so an id-less create carries both warnings. An Outlook user who saved a rule as enabled expects "saved" plus a visible note that it may not be running, not a failure that invites a duplicate.
- `filter_update` patches name/body via `SieveScript/set` (body uploads a fresh blob first); `is_active: true` activates the target via `onSuccessActivateScript`. Activation-only first resolves the target with `SieveScript/get` and guards the set with the observed state. An Outlook user enabling a vanished rule gets `NotFound`. A script already active at the read needs no write. Otherwise a successful set must confirm `isActive: true` for that id. Deactivation first reads the target's `isActive`; an inactive target leaves activation alone while still applying name/body edits. An active target uses `onSuccessDeactivateScript` guarded by the read's `ifInState`, so a concurrent activation produces a conflict instead of deactivating another script. There is no automatic re-read and retry after `stateMismatch`, including one caused by an unrelated script edit. The patch can also replace name/body; preserving concurrent rule edits, as an enterprise Outlook user expects, takes precedence over silently authorizing the original patch against a newer ruleset. The caller refreshes and explicitly retries the whole patch; deactivation is not split into a second write. A target omitted from both read-result lanes fails retryably as `Protocol(PartialResponse)`; an explicit `notFound` remains `NotFound`.
- `filter_delete` destroys the id; `filter_validate` uploads then `SieveScript/validate`, mapping set errors to `FilterValidation` diagnostics.
- Filter ids are qualified with the Sieve account that listed or created them. `filter_update` and `filter_delete` act only on an id of that account; one naming another account, or none, is a local `NotFound(Filter)` before any request, because replacing, deactivating or deleting a same-id script of whichever account is the Sieve primary now would edit somebody else's rule.

Typed `ServerFilterCreate::Rule` / `ServerFilterPatch::Rule` return `Unsupported`.

### HTTP redirect handling

`ReqwestTransport` delegates redirects to `bifrost-net` (JMAP trusted-host
allowlist, five-hop limit). `bifrost-net` strips `Authorization` on every
cross-host hop, including injected Basic headers. With an empty JMAP trusted
host list, JMAP selects net's same-origin policy, which rejects changes to
scheme, host, or effective port. The bearer path routes through bifrost-net;
only Basic and the WebSocket handshake build a header via async
`header_value()`.

When `send_streaming` passes through a response that is not successful,
streamed downloads and EventSource preserve its status, headers and bounded
body in `bifrost_net::Error::UnexpectedResponse`. The shared mapper classifies
this as an acknowledged protocol contract violation. These bodies bypass JMAP
Problem Details parsing so they cannot replace that classification.

The WebSocket handshake uses the public `bifrost_net::trace::ExchangeTrace`,
one exchange for the handshake and its 401 retry, sharing HTTP's trace policy. Its ReqwestTransport exposes the
actual AccountNet internally for upgrade setup. Net owns the construction-time
proxy snapshot used by reqwest and by `AccountNet::connect_tunnel`: ws/wss use
HTTP/HTTPS routing and bypass rules, with CONNECT through an HTTP(S) proxy or
direct TCP when no proxy applies. Both proxy TLS and origin TLS use the owning
Net's trust configuration, including an injected Net's roots and certificate
policy. Proxy credentials are confined to CONNECT. Redirects remain refused.

### Which URLs may carry the credential

The JMAP account handle attaches without `AccountSpec::trusted_origins`, by
decision, not by omission. Credential destinations are established by
provenance, not by an origin set:

- Session discovery goes to URLs derived from the consumer-configured factory
  URL (origin-rooted `/.well-known/jmap`, then the path-mounted fallback).
- Every other HTTP door (API, upload, download, EventSource) and the WebSocket
  handshake is handed a URL built from the `SessionState` snapshot its caller
  holds: `apiUrl` verbatim, the other endpoints by expanding the session's
  templates, the WebSocket URL from the session's capability. The transport is
  crate-private and no production caller passes a URL from any other source.
- Admission is per request snapshot, not per latest session: a request keeps the
  `SessionState` it was built with through a refresh and sends to that
  snapshot's `apiUrl`.
- Redirects are a separate authority, owned by net's redirect policy: same-origin
  hops keep the credential (and may reach paths the session never named),
  cross-host hops strip `Authorization`, and the WebSocket handshake refuses
  redirects.
- Template variables are encoded with net's component set, which escapes `@`,
  `:`, `/`, `?`, `#` and `%`, so a value cannot inject userinfo, a port or a
  path. Dots are not escaped, so a host-position variable may span labels or
  supply a whole hostname; that is the server's template choice, and its values
  (`accountId`, `blobId`) come from the same server.

An account-wide origin set is refused in every form. A finite set cannot
describe a template whose variable falls in the host (refusing such servers
breaks spec-valid deployments an enterprise user expects to work; admitting any
host restricts nothing). One replaced on each session install would refuse an
outstanding request whose snapshot names a superseded endpoint, and the
WebSocket handshake bypasses net's request pipeline anyway. A JMAP-owned
destination newtype minted only from the session was also declined: every door
caller already reads the snapshot it holds, so the type would guard only
prospective callers without consolidating any rule. Revisit if a feature ever
fetches an arbitrary resource URL (a calendar attachment href, a link in a
message) with the account credential; none does today - push subscription URLs
and `Blob/copy` are method payload, not client HTTP destinations.

### Cursor scope classification

`sync/state.rs::JmapScopeRepr` is the shared parser into the persisted
scope vocabulary; its exhaustive `data_type` classification is shared by cursor
descriptions, fresh establishment and push. Inventory and changes dispatch on
that same vocabulary. Discovery seeds primary Email, primary Mailbox and one
account-level Folder per share. This discovery topology is narrower than the
supported persisted vocabulary: foreign per-mailbox Folder cursors still drive
filtered inventory and account-wide Email changes. Their v2 rows remain readable
without a schema bump. Thread and Query tags remain readable but unsupported.
Collapsing this vocabulary to only the three discovery shapes would remove the
legacy per-mailbox capability; it is deliberately retained.

Folder ids without a foreign-account separator cannot subscribe to Email push.
The account subscription door checks push availability and account closure before
judging scopes. An empty request is malformed on an open, push-capable account.
The account filters departed shares, and the inner subscription layer maps the
remaining scopes to push data types. Mixed requests retain their reachable scopes.
If every scope is refused, including unmappable shapes or departed shares,
`push_subscribe` returns one refusal per requested position with no handle and
sends no push update. An enterprise mailbox user expects those scopes shown as
unwatched while the account remains usable. Cursor descriptions advertise no
strategy for a departed share.

### Error translation

`sync/error.rs` owns local account-error classification and builder decoration
under `#![warn(dead_code)]`. Capability validation, persisted cursor faults,
caller-owned paging, blob misses, PIM refusals, partial-commit attachment and
push replay decoration all route through it. Shared constructors and recovery
rules remain owned by `bifrost-types`; call sites pass observations and context
rather than constructing kinds and causes themselves. Existing hermetic tests
exercise these paths through their capability, paging, PIM and push callers.

`sync/error.rs::into_account_error(error, ctx)` is the single translation boundary: it consumes `crate::Error` plus a `JmapErrorContext { operation, scope, .. }` and emits an `AccountError` via `AccountErrorBuilder`, routing a single `PrimaryCause` plus operation, scope, and any `AttemptCause` through `bifrost-types::recovery::derive` (central `RecoveryClass`; no private `to_recovery` table).

The request contract is one of `Plain`, `StateRead(CursorScope)`,
`AnchoredQuery(CursorScope)` or `Send`. Only `Send` adds evidence-less
transport in-flight evidence. Decode errors carry acknowledgement at every
operation: a malformed answer still arrived. `Protocol(ParseFailed)` remains
terminal `ProviderContractViolation`, including reads; the shared classifier
uses the protocol fault rather than acknowledgement to decide retryability.
Repeatedly retrying a malformed server response would hide the calendar or mail
failure from the enterprise user. A plain request
may still carry a diagnostic scope without acquiring state-read or anchor
recovery. Provider identity is unset at this generic JMAP boundary.

Mapping highlights for the JMAP signals the central table reads:

Every method error carries `Attempt(Acknowledged)` (the method response
arrived) and, unless its primary cause already is one, the typed
`WireCause::Jmap(JmapMethod::*)` as a forensic layer.

- `Method(stateMismatch | alreadyExists)` -> `ConcurrencyConflict` +
  `State(ConcurrencyConflict)` -> `Retry::AfterStateRefresh`.
- `Method(cannotCalculateChanges | tooManyChanges)` ->
  `SyncState(CursorInvalid)` -> `Engine(RestartScope)` only when the request
  context is `StateRead(CursorScope)`. Its constructor requires the recovery
  scope, so the missing-scope combination is unrepresentable. The same method
  errors on a stateless request are `Protocol(ContractViolation)`. The
  changes and lifecycle walks use state-read contracts. Lifecycle
  handles `CursorInvalid` locally by reconciling a fresh name snapshot.
- `Method(anchorNotFound)` -> `SyncState(CursorInvalid)` ->
  `Engine(RestartScope)` only when the request context uses an
  `AnchoredQuery(CursorScope)` contract. A cursor-scoped `get` or an
  unanchored first-page query remains `Protocol(ContractViolation)`; the
  anchored-query constructor requires its recovery scope.
- `Method(serverUnavailable | serverFail)` -> `Server(Unavailable)` ->
  `Retry::SameRequest`. `Method(serverPartialFail)` is different: some calls
  may have committed, so it is `Protocol(PartialResponse)` (the wire cause is
  the primary) -> `Retry::SameRequest` for an idempotent operation,
  `Reconcile` for a non-idempotent one.
- `Method(invalidArguments | invalidResultReference)` ->
  `Request(Malformed)` -> `ClientBug`.
- `Method(requestTooLarge)` -> `Request(PayloadTooLarge)` -> terminal
  `ProviderRefused`. The typed native code and acknowledgement remain intact.
- `Method(unsupportedSort | unsupportedFilter)` -> `Unsupported(operation)`.
- `Method(unknownMethod)` -> `SyncState(CapabilityChanged)` ->
  `Engine(RestartAccount)` on its first refusal; subsequent refusals of that
  native account/method door are terminal `Unsupported(operation)`.
- `Method(accountNotFound | fromAccountNotFound | accountNotSupportedByMethod
  | fromAccountNotSupportedByMethod)` -> `SyncState(CapabilityChanged)` ->
  `Engine(RestartAccount)`. `Method(accountReadOnly)` ->
  `Authorization(PermissionDenied)`. An unrecognized method error type ->
  `Protocol(Unknown)` carrying `JmapMethod::Unknown { code }` ->
  `UnknownPermanent`.
- `Method(forbidden)` -> `Authorization(PermissionDenied)` ->
  `NoPermission`. For a foreign (shared) `Folder` scope,
  `shared_scope_error` intercepts this into `AccountError::revoke_foreign_scope` ->
  `SyncState(ScopeRevoked)` -> `Engine(DisableScope(scope))` (quarantine
  one scope, not the account); a primary scope stays terminal.
- The wire HTTP status drives recovery for problem documents. A recognized
  JMAP problem can refine a generic 400 or 422 when its body status is
  absent or matches the wire. When the wire status is unavailable, the
  problem's type and reported status supply the classification. Typed
  problem codes remain in the diagnostics even when the wire drives recovery.
- When a problem can refine the classification, `Problem(limit)` splits on
  its `limit` property. `maxConcurrentRequests` and `maxConcurrentUpload`
  map to `Server(RateLimited)` with account throttle scope and the server's
  retry hint. `maxSizeRequest`, `maxCallsInRequest` and `maxObjectsIn*` map to
  `Request(PayloadTooLarge)` and terminal `ProviderRefused`. An enterprise
  user with an oversized attachment or request expects to be able to reduce
  the input. `Problem(unknownCapability)` maps to
  `SyncState(CapabilityChanged)` and `Engine(RestartAccount)`.
  `Problem(notJSON | notRequest)` maps to `Protocol(ContractViolation)`.
  Unknown types and missing or unknown limits use the shared HTTP status
  table. With no status available they map to `Protocol(Unknown)`.
- Shared HTTP classification preserves 429 throttling, 408/502/503/504
  unavailability, 507 quota exhaustion and status-bearing server errors for
  other 5xx responses. 409/412 indicate state conflicts, 400/422 malformed
  requests and 413 a payload limit. Scope-less 404 remains
  `Server(Error { 404 })`. A 410 invalidates the cursor only of a request
  that presented one (`sinceState` or an anchor), on both the problem-details
  and the bare transport-status path; a get or stateless query filed under a
  cursor scope keeps the server-error classification.
  Enterprise users should get the same recovery when the server sends a
  throttle as plain text or as a problem document.
- The transport reads a problem document from `Error::Status` or the final
  response carried by `RateLimited` or `RetryBudgetExhausted`. Retry advice
  uses that response's `retry_after`, the hint bifrost-net anchored when the
  response arrived; the header is never reparsed, since a reparse here would
  restart a wait the transport may already have partly slept.
  `AuthLost` retains bifrost-net's typed 401 classification and transmission
  evidence.
- `Transport(_)` always carries either local or bifrost-net provenance.
  The local branch maps `InvariantViolated` to `Internal(InvariantViolated)`
  and `LimitExceeded` to `Internal(LimitExceeded)`. Both are non-retryable.
  Consented support diagnostics retain the crate-supplied reason and omit
  the underlying error. The net branch uses
  `bifrost_net::into_account_error_with_throttle_scope` with JMAP's explicit
  account throttle scope. It preserves `AttemptCause::transmission_state`
  so the central mapping can distinguish safe retries from writes that
  require reconciliation.
- A handshake routed through a proxy CONNECT tunnel keeps net's typed
  `TunnelError` in the source chain, and it is classified before the generic
  handshake mapping, by net's own `TunnelError::primary_cause` (exhaustive
  inside net, so a variant net adds cannot fall into JMAP's generic network
  arm; JMAP attaches only its fixed labels): a 407 -> `Transport(ProxyAuthentication)`, which derives
  the terminal `ProxyCredentialsRejected` with `CheckProxySettings`, never
  `AuthLost`: the proxy refused, not the JMAP origin, so the user is asked to
  fix the proxy credentials rather than reauthorize the mail account, and the
  push lane parks rather than re-sending a rejected password; TLS to the
  proxy -> `Transport(Tls)`, retried as the same unsent request; any other
  CONNECT refusal -> `Server(Error { status })`, so recovery follows the status.
- WebSocket errors split by handshake position: `WebSocketHandshake`
  (pre-handshake, no typed tunnel source) -> `Transport(Network)` +
  `Attempt(Unsent)`;
  `WebSocketRuntime` (post-handshake read side) and `WebSocketClosed` ->
  `Protocol(PartialResponse)` + `Attempt(Acknowledged)`. `WebSocketSend` (every
  sink write) -> `Transport(Network)` with `Attempt(Unsent)` for
  `tokio_websockets::Error::AlreadyClosed`, which the library raises before
  queueing the frame, and `Attempt(InFlight)` for any other error, which came
  out of the flush; nothing was acknowledged, so it is never stamped
  `Acknowledged`. Push-set frames (`push_set_error`) additionally carry an
  idempotency override: an enable or disable frame carries the connection's
  complete desired data-type set, so replaying it is safe, unlike the
  central table's non-idempotent `PushSubscribe`, and the in-flight case
  stays a replay rather than a reconcile. No blanket
  `From<tokio_websockets::Error>`; call sites map explicitly.
  `WebSocketSetup` splits by cause: `Tls` -> `Transport(Tls)` +
  `Attempt(Unsent)`, `InvalidHeader` -> `Request(Malformed)`,
  `Subprotocol` -> `SyncState(CapabilityChanged)`.
  `WebSocketNotConnected` -> `Unsupported(operation)` where it reaches
  the mapping (a server with no WebSocket capability at `connect_ws`).
  Push `subscribe` and `unsubscribe` never map it: there it means the
  no push session has connected yet, and both absorb it as a deferred
  success. A push session's re-enable cannot see it, since a successful handshake
  has already installed the sink.
- `NoPrimaryAccount` -> `Unsupported(operation)`, with the capability in the
  diagnostic: nothing was sent, and the server offers no account for that
  capability. Not `AuthLost` (re-authorizing cannot add an account to the
  session) and not `CapabilityChanged` (the reopen would re-read the same
  session forever).
- The server's own session describing itself wrongly is terminal
  `Protocol(ContractViolation)` -> `ProviderContractViolation`, naming what
  was wrong: `MalformedSessionUrl` (the session property) and
  `MalformedCapability` (the capability URI). `UnexpectedMethodResponse` and
  `ResponseAccountMismatch` take the same kind; on a write they also carry
  `AttemptCause::unreadable_success()`, so partial-commit application reads
  the write as `Uncertain` (it may have landed) rather than `NotApplied`.
- Response-shape errors are the provider's, not the caller's:
  `EnvelopeDecode`, `ResultDecode` and `NotParsable` -> `Protocol(ParseFailed)`;
  `MissingResponseField` -> `Protocol(MissingField)`, all
  `ProviderContractViolation`.
  `CallNotFound` -> `Protocol(PartialResponse)` with acknowledged transmission
  evidence: an omitted call is unanswered and permits retry/reconciliation.
  `CallContradicted` -> `Protocol(PartialResponse)`: a read carries
  acknowledged evidence and retries; a write carries
  `AttemptCause::unreadable_success()`, so whole-call readers such as
  `SetProgress::call_failure` see `Uncertain` rather than an unapplied write
  to replay, and a guarded write narrows idempotency and reconciles.
  `IdNotFound` -> `NotFound(resource)`
  (`ProviderRefused`) when the scope names a resource, else
  `Protocol(MissingField)`. `IdUnanswered` -> `Protocol(PartialResponse)`
  with acknowledged evidence. Its request-stamped method, write/read kind and
  actual guard determine recovery; guarded writes narrow idempotency.
- Caller faults -> `Request(Malformed)` -> `ClientBug`: `RequestEncode`
  and `InvalidUrl` (field `url`, for
  an empty session URL or an unusable EventSource URL component).
- `RequestCallLimit`, `RequestSizeLimit` and `UploadSizeLimit` ->
  `Request(PayloadTooLarge)`, without dispatch. Set `tooLarge`,
  `tooManyKeywords`, `tooManyMailboxes` and `tooManyRecipients` use the same
  terminal refusal. Set `willDestroy`, `singleton`, `scriptIsActive`,
  `cannotUnsend`, `mailboxHasChild` and `mailboxHasEmail` use
  `Request(PreconditionFailed)`. An enterprise Outlook user must change the
  input or target state; repeating the same write cannot help. The
  scheduled-send cancel (and reschedule's cancel leg) scopes `cannotUnsend`
  to the submission and reads a per-id `notFound` as a gone schedule,
  `NotFound(Message)` with `Local` evidence. Each server
  refusal retains its own typed JMAP wire cause and Acknowledged evidence.
- `Set` routes through the same per-item `set_error_to_account_error` as
  the `Email/set` lanes below.

Cursor-decode failures from `cursor::envelope` (protocol mismatch, unknown envelope, malformed payload) build their own AccountError with `SyncState(SchemaIncompatible)`, routed to `Engine(SchemaIncompatible)`.

Known JMAP `SetErrorType` vocabulary lands on typed
`WireCause::Jmap(JmapMethod::*)` variants, each on its own same-spelled
variant, so the wire cause's `native_code` is the code the server sent. The
primary may collapse types (`forbidden`, `forbiddenFrom`, `forbiddenMailFrom`
and `forbiddenToSend` all classify as `PermissionDenied`); the wire evidence
does not, so a support export tells a sender-identity refusal from a plain
permission refusal. `SetErrorType::Other(code)` is
the only path to `JmapMethod::Unknown { code }`, carrying the actual wire
code (no synthesized `"other"` literal; string-matching unknown
vocabulary is forbidden by the gate-5 invariant).

`sync/error.rs` exposes `terminated_unsupported` (`Unsupported(op)`) and
`terminated_contract_violation` (`Protocol(ContractViolation)`), both taking
the caller's `AccountOperation`. The latter handles non-progressing protocol
responses such as re-served anchors; routine state expiry uses the common
cursor-scoped error classifier instead.

### Foreign (shared/delegate) accounts

JMAP auto-discovers shared/delegate accounts from the session: at `open`, `foreign_mail_account_ids` selects session accounts with `isPersonal: false` advertising `urn:ietf:params:jmap:mail`, excluding the primary; each is probed through a capability-checked `client.account::<capability::Mail>(accountId)` handle and installed as a registry slot only after successful seeding. The accounts are probed concurrently, then results are sorted by accountId before installation so open latency is bounded by the slowest independent share rather than their sum while topology and skip ordering stay deterministic. The concurrency is the server's own `maxConcurrentRequests` (RFC 8620 §2), clamped to `[1, 8]` by `api_request_concurrency`, and a session with no readable core capability probes serially. Exceeding that limit earns a request-level `limit` error, which the probe path would classify as a failure and turn a healthy share into a skipped scope. `api_request_concurrency` is the crate's single answer to how wide any fan-out may go; `filters_list` reads the same function for its blob downloads, so a second bound cannot drift from the session. `seed_foreign_account` runs the primary's two probes (`Email`/`Mailbox` state), and `foreign_seed_slot` installs the observed Email state in that slot and seeds exactly ONE `CursorScope::Folder(encode_foreign_account(accountId))` - the account-level scope, seeded from the account's Email state. One scope per account, never one per mailbox: `Email/changes` is account-wide, so per-mailbox cursors would each replay the identical change set (the original B9 defect) and a foreign push would fan out to every one of them. A successfully seeded foreign slot records its own Submission support; only that same routing set enables `pim_methods.send_as`, so a revoked share never produces an advertised but unreachable send path. A probe failure - revoked grant (terminal `NoPermission`) and exhausted transient retry (retryable) alike - skips that foreign account and records a `SkippedScope` naming its accountId, with the classified error, on `OpenedAccount::skipped_scopes` (`seed_foreign_account_or_skip`). Open itself neither fails (initial attach does not retry `factory.open`, so failing would block the user's own primary mail on a delegate outage) nor skips silently (the original G8 defect); the recovery class on the skip tells the consumer whether a reopen can heal it. Cost is O(foreign accounts) round-trips at open. Since foreign account discovery happens only here and there is no foreign scope lifecycle stream, the capabilities flag advertises that reopening can discover a newly granted share.

Owner-email resolution for those accounts is a two-level RFC 9670 gate
(`owner_email_plans`): no session `urn:ietf:params:jmap:principals`
capability means no plans at all, and per account the
`...:principals:owner` capability supplies the principal id.
`Principal/get` is authoritative; the account name is only ever a
fallback, and a narrow one. `account_name_as_address` PARSES the name
rather than sniffing it for an `@`, accepting only a bare addr-spec with
a dotted domain - display-name forms like `Support <support@example.com>`
are rejected outright rather than having an address guessed out of them,
because a wrong owner is worse than no owner. `fetch_principal_email`
returns a three-way `PrincipalEmail` so a lookup that never completed is
distinguishable from one that completed with no address:
`owner_email_from_lookup` permits the name fallback only on `Absent`.
On `Unavailable` the owner email is left unset, so a transport blip or an
unimplemented `Principal/get` cannot overwrite real ownership with a
label.

The foreign accountId rides in the `Folder` scope's `FolderId` (`foreign.rs` codec, `\u{1f}` separator; the account-level scope leaves the mailbox part empty, which no real RFC 8620 id can produce); `Type(_)` scopes cannot carry an account (`Type(Email)` is identical across accounts and would collide in the engine index), so the variant-free `Folder` shape is used. `Registry::scope` resolves a Folder scope to its slot; the slot supplies the handle, state cell and owner tag. Primary scopes resolve to the primary slot with no foreign owner. `cursor_scopes` appends the seeded account-level foreign `Folder` scopes; `discover::memberships` appends one `Owner(accountId)` owner tag per foreign account, and `inventory_stream` stamps that tag onto every foreign-scope item - and re-encodes each native mailbox membership as `Folder(encode_foreign(accountId, mailboxId))` - so a foreign account's native mailbox ids cannot be conflated with the primary's in the membership index. The request layer is already per-account (`Account<Tr, C>::build` stamps the accountId); the registry selects its owning slot before the request is built.

#### Owner-qualified ids

Every consumer-facing JMAP id names its account: `accountId` + U+001F + the
native id (`foreign.rs`: `JmapRef`, `encode_object` / `encode_foreign`), the
primary account's ids included. This covers Email, thread, blob and mailbox
(container) ids, mailbox memberships, draft handles, receipt and Sent-copy
ids, scheduled-send handles, identity and Sieve filter ids, contact, address
book, calendar and event ids, and mail search page cursors. A JMAP id is only
unique inside one `accountId`, and which account is primary can change between
opens; an id that meant "the primary" would then name an object in another
account, and on a native-id collision another object, whose version a later
versioned write would accept. An enterprise Outlook user whose stored id is
stale expects "not found" and a refresh, never another message, contact,
signature or rule edited in its place.

`JmapRef::parse` yields `Owner::Account(accountId)` or `Owner::Legacy` for an
id with no separator. A legacy id was minted before this rule; the account it
meant is unknowable, so it routes nowhere. Routing resolves the declared owner
against this session, not against a role: object routing (`Registry::route`,
`route_account`) reaches the primary and every other session account serving
Mail (`Registry::insert_reachable`: seeded shares, a share whose open-time
probe failed, a separate Submission account, a personal account demoted from
primary since the id was minted); the PIM families do the same with their
primary, shares and `PimShares::insert_other`. Sync discovery is narrower and
unchanged: cursor scopes, owner memberships, push, send-as and listings read
only the seeded shares (`Registry::shared`), and `Registry::scope` routes a
`Folder` scope through them alone. `Slot::wire` delegates to `JmapRef::wire`,
the only stripping rule: strip when the id names exactly the routed account.

An id with no usable route (Departed: its account is not in this session with
the needed capability, or it is legacy) is answered locally at every door, a
scoped `NotFound` with `AbsenceEvidence::Local` (`error::no_route`), and is
never sent to any account. Hydration answers one refusal per submitted
occurrence without an `Email/get`; bulk mutations put it on the item lane and
never `Skipped`, which needs server-confirmed absence; message, thread,
raw-message, blob, container, draft and scheduled doors refuse before I/O. A
disabled or unusable family still answers `Unsupported(CapabilityUnavailable)`
first. Scope inventory and changes terminate with `ScopeRevoked`; search
refuses an `In` folder whose owner has no usable route with the same local
`NotFound(Mailbox)` naming it, because an empty search from another account
would conceal the routing failure. Cross-account operand checks compare
declared owners regardless of registration, and an operand naming no account
(a destination, parent or `In` container) is refused by name as not found
rather than called another account's. A message and its move destination
must agree before a wire id is selected.

Migration: re-keying every stored id is the accepted consumer migration (ruled
2026-12-06); the consumer drops its stored JMAP ids and checkpoints on
upgrading. Mail cursors from before the change are refused at the
`changes_stream` door as a backstop (see "Cursor envelope"); contacts and
calendars have no cursors and re-key on the next listing. A send scheduled
under an unqualified handle can no longer be cancelled or rescheduled through
bifrost (see the send section).

Hydration buckets ids by registry route so one Email/get cannot mix accounts.
Blob and raw-message reads select one slot for both the Email/get and download
legs. Single-message and thread hydration use the same registry lookup and
qualify returned message, thread, container and attachment ids with the owning
account. Hydration treats an empty native `threadId` as no thread before
qualification, so an Outlook user opening a lone search match sees a message
without a conversation. Thread-keyed mutations also select that slot before
expanding the thread; delete_thread qualifies its resolved Trash id with the
routed account before comparing owners or deciding to expunge.

Discovery reads seeded scopes and owner memberships directly from slots, with
Email then Mailbox first when seeded, followed by shared accounts in lexical
order. PushRouting is a view holding the same registry Arc; it has no separate
foreign-scope map. A share added after open is absent from both until reopen.
The registry, including state isolation and optional-family selection, is
exercised directly by hermetic tests over a scripted wire.

`containers_list` appends each foreign account's mailboxes with
`namespace = Shared`, `owner = PrincipalId(accountId)`,
`native_id = encode_foreign(accountId, mailboxId)` (byte-identical to the
`MembershipScope::Folder` qualification inventory and hydration stamp on
that account's messages - the container/membership join key; the sync
scope itself is the coarser account-level form),
`owner_local_id` = the bare mailbox id,
and the parent re-encoded in the same namespace so a foreign child never
points at a same-id primary mailbox. The primary's own mailboxes are listed
the same way except for presentation: `Personal`, no owner, no
`owner_local_id`, and `native_id = encode_foreign(primaryId, mailboxId)`,
byte-equal to the `MembershipScope::Mailbox` memberships inventory, hydration,
discovery and the lifecycle stream emit for the primary. A per-account `Mailbox/get` failure
degrades to a `SkippedScope` (naming the foreign accountId, carrying the
classified error) on the returned `ContainerList::skipped_scopes`, plus the
remaining containers: one unreachable share neither blanks the sidebar nor
vanishes from it silently. A primary enumeration failure still fails the
call.

A share whose `Mailbox/get` answers WITHOUT `myRights` takes the same lane
per mailbox. `Container::rights` gates submit and the read-only-share
distinction, and `None` there is indistinguishable from a protocol with no
rights notion, so the omission would otherwise project as unreported rather
than as a degradation. `fetch_foreign_containers` reads `my_rights()` before
projection (afterwards the absence is unrecoverable), still lists the
container - a share with unknown rights beats a share missing from the
sidebar - and pushes a `SkippedScope` naming that container's qualified id
with a `Protocol(MissingField)` / `Wire(MalformedResponse)` error.
`fetch_mailboxes` asks for `MyRights` by name and RFC 8621 §2 makes it
server-set, so an answer omitting it is a missing field, not an absent
feature. Primary mailboxes are deliberately not classified: rights on the
user's own mailbox are not consulted, so an omission there hides nothing.

Foreign object mutations route through the same registered-account decision as
hydration: bulk operations partition by owner, and single-message PIM
operations select the owning `Mail` handle before stripping the qualified id
for `Email/set`. Their guard cell belongs to that selected slot. Foreign
mailbox lifecycle remains out of scope: `scope_lifecycle` polls only the
primary. Under the account-level scope this costs less than it used to: a
foreign mailbox created after `open` needs no new cursor (the account scope
already covers its mail, and its qualified membership appears at hydration);
only the container row itself waits for the next `containers_list` call, and
a whole new share still waits for reopen.

### Shared address books and calendars

A colleague who shares address books or calendars appears in the session as an
`isPersonal: false` account advertising `urn:ietf:params:jmap:contacts` or
`urn:ietf:params:jmap:calendars`, with or without Mail. At `open`,
`shared_contacts_accounts` / `shared_calendars_accounts` read those accounts
from the session (excluding the family primary, and dropping an account whose
own family block is malformed) into `Registry::shared_contacts` /
`Registry::shared_calendars`. Discovery is per family and independent of the
Mail share topology: these accounts get no cursor scope, no owner membership
and no push, because JMAP contacts and calendars have no sync scopes at all.
There is no open-time probe; a grant made after open surfaces on reopen. The
session's personal accounts serving the family other than its primary (a
primary demoted since an earlier open) are kept routable beside the shares
(`PimShares::insert_other`) but join no listing.

`sync/pim_route.rs` routes every contact and calendar door. Ids use the mail
owner codec, the family primary's included: every id carries `accountId` +
U+001F (see "Owner-qualified ids"). The rules, each chosen for what an
enterprise Outlook user expects:

- `address_books_list` / `calendars_list` return the user's own collections,
  then each colleague's in accountId order, ids qualified. A shared collection
  never reports `is_default`: the default names where an unscoped create lands,
  which is always the user's own account. A share whose listing is answered
  `accountNotFound` or `forbidden` was revoked and is omitted (Outlook drops a
  calendar whose share was withdrawn); any other share failure fails the
  listing, because a collection missing from a successful answer reads as
  deleted. A collection answered without a usable id (absent or empty) is such
  a failure (`MissingResponseField`): listing it under `""` would route it to
  the user's own account, and dropping it would read as a deletion.
- Address book listings derive contact create, update and delete flags from
  `myRights.mayWrite` (RFC 9610 section 2). An Outlook user with editor access
  to a shared address book expects to be able to delete contacts there.
  `myRights.mayDelete` governs deletion of the address book itself.
  Missing write rights leave all three contact flags false.
- Collection-scoped doors (`contacts_list`, `contact_create`,
  `contact_search`, `events_in_range`, `event_create`, `event_search`) route by
  the named collection's owner; naming none means the family primary. There is
  no implicit union, as for mail search. A book-scoped `contact_search` sends
  the book as an `inAddressBook` condition.
- Object doors route by the id's owner: the family primary, a share, or
  another session account serving the family. An id with no usable route (its
  account is not in the session with the family, or it names no account) is
  answered locally as a scoped `NotFound` and never sent to any account: the
  user's own account takes no part in an operation on a vanished colleague
  item, and a stale id never names another object. A family with no route at
  all (the session serves none, or the crate was built without the feature)
  answers every door, qualified ids included,
  `Unsupported(CapabilityUnavailable)` before I/O.
- A per-item `/set` refusal on an update, delete or RSVP is scoped to the
  consumer-facing contact or event id, so `notFound` reaches the consumer as
  `NotFound` naming that object. A delete of a vanished contact or event stays
  `NotFound`: the shared absent-target policy
  (`AccountOperation::skips_absent_target`) absorbs absence for mail edits
  only.
- A contact or event move whose destination collection has a different
  declared owner than the object is refused `Request(Malformed)` before I/O; a
  destination naming no account is a local `NotFound` naming it.
- Operations work natively inside (projection, the scoped walks' calendar
  membership recheck, patch construction) and qualify once at the
  caller-facing boundary: object and collection ids, memberships,
  `failed_ids`, created ids and error scopes. Provenance stays native.
- Page cursors are bound to the native accountId and the criteria of the walk
  (see "PIM page cursors"), and versions already carry the accountId (see
  "Caller versions on contact and event mutations"), so neither can cross
  accounts. Every success answer is also checked against the accountId its
  call addressed (see "Response account check").
- RSVP on a colleague's calendar answers for the calendar owner, as an Outlook
  delegate answers on a manager's calendar: the participant whose
  `calendarAddress` equals (RFC 3986 s6.2.2 normalisation as draft-26 asks:
  scheme case-insensitive, percent-encoded unreserved characters decoded, the
  `mailto` domain case-insensitive, local part exact) one of the shared account's
  `ParticipantIdentity` addresses. Draft-26 scopes `mayRSVP` to exactly those
  identities. No match, several, or no identity is `Unsupported` before the
  write. The user's own calendar uses the same scheduling-address lookup
  on its account. The sole attendee may be someone else, so that row's
  presence alone never authorizes a status change.
- Every RSVP write is guarded by the state of the read its participant was
  chosen from (`ifInState`), so a concurrent edit cannot redirect the answer
  to another participant; a caller version that differs from that state is
  `ConcurrencyConflict` before the write. The answer is sent to the organizer
  (`sendSchedulingMessages: true`) for the matched participant unless the event is the organizer's own
  copy (`isOrigin`, where a status change would send a meeting update to the
  attendees instead) or the new status is `NeedsAction` (draft-26 s5.9.2 sends
  no REPLY for it).

Capabilities advertise the contact and calendar doors when the family has a
primary or any share. `contact_autocomplete` and `event_autocomplete` stay on
the primary alone: autocomplete searches without naming a collection, and an
unscoped request in a share-only family refuses `CapabilityUnavailable`.

### Known limitations

- Live foreign-mailbox lifecycle is not wired. `get_stream`, `open_blob`,
  `open_raw_rfc822`, bulk mutation, and single-message PIM mutation route to
  the foreign account via the qualified object-id codec. Foreign submission is
  supported, but scheduled foreign submission is not.
- Raw-MIME projections unsupported; only `FlagsOnly` and `Metadata` work. Sync-layer push is WebSocket-subprotocol only; against a server without RFC 8887 the engine falls back to polling. The client-level EventSource API exists but is not wired in as a push fallback (deliberate; see `reference/jmap/DEFERRED.md`).
- `BlobRangeSupport::No`; `open_blob_range` fatals `Error::Unsupported` even when the handle advertises range support (no transport `Range` hook). The refusal is independent of the handle's known size and the requested range, including a start at or beyond the known size.
- `MutationReplaySafety::None`; no idempotency key reaches the account or the wire (the read-back guard observes current target state; it is no lost-update protection).
- `bulk_move` only `MembershipScope::Mailbox`; `inventory_partitioning` is `Full` for every scope, and any explicit
  `InventoryPartition` other than `Full` is refused as
  `Unsupported(SyncInventory)` without sending a request.
- Gmail labels, Graph categories/extended properties, and identity-default selection are unsupported. Attachment handles keep blob id + MIME but not uploaded filenames.
- Typed filter-rule CRUD is unsupported; JMAP exposes literal Sieve scripts instead.
- Mail search covers a share only when the caller names it. A
  `SearchFilter::In` whose `ContainerId` is the owner-qualified form
  `containers_list` mints routes both `Email/query` and the follow-up
  `Email/get` to that owner's handle with the native mailbox id, and the
  returned message and thread ids come back qualified in the object
  namespace. What stays unsupported is the implicit union: with no `In`, or
  with an `In` naming a primary container, a search is primary-only and never
  touches a share. Two `In` filters naming different owners are refused
  (`Request(Malformed)`), not unioned - one `Email/query` carries one
  `accountId` - and an `In` naming an account this session cannot reach is a
  local `NotFound(Mailbox)`: the id is a filter operand, so any other account
  would answer with an empty page instead of an error. The page cursor is qualified with the
  account it was minted against (the same object-id codec), and replaying it
  under a filter that routes elsewhere is refused rather than paging one
  account by another's offsets.
- The search page cursor payload is versioned: `search-4:<criteria>:<position>:<queryState>`,
  qualified with the searched account, the primary's included (an unbound
  cursor is refused and restarts paging). It is the POSITIONAL encoding; the contact and
  calendar page walks use the `pim-4:<query method>:` tag (anchored, see "PIM page
  cursors"), and each decoder rejects the other tag. Old search cursors with
  the shared `2:` tag are refused as `Request(Malformed)` and
  require restarting the search. Two things ride in it because a bare position
  means nothing without either. The account, because the order is
  account-scoped (above); and the `queryState`, because the order is not
  stable across calls - `Email/query` recomputes it per call, so page 2 taken
  under a moved state slides the window and silently duplicates one hit while
  dropping another. A moved state is refused as `ConcurrencyConflict` ->
  `Retry(AfterStateRefresh)` ("repeat the search"), never `Done`-shaped
  silence: it is not the caller's bug (one delivered message moves the state)
  and it is not terminal. `SyncState(CursorInvalid)` is unavailable here on
  purpose - it requires an `ErrorScope::Cursor`, and a search page cursor is
  not an engine cursor scope. A v1 cursor (the bare integer position that
  carried no pin) is refused `Request(Malformed)` rather than
  resumed, since resuming it is exactly the unpinned paging the bump exists
  to stop; the two shapes are unambiguous (a v1 payload is all digits).
- Whether a next page exists is decided by `position` plus `total`, not by the
  page having come back full: reading fullness as "more remains" ended such a
  walk in `Done`-shaped silence with most of the hits unreported. (The old
  justification here - "RFC 8620 permits a short non-final page" - was wrong;
  the correct one is under "PIM page cursors".) The query always sets
  `calculateTotal`; a server that omits `total` anyway gets
  continue-until-empty. `validate_search_page` checks the envelope before any
  of that: the echoed `position` is compared against the position the request
  SENT rather than trusted, and a nonempty page that claims to have served
  past its own `total` is refused rather than read as a finished walk. See
  "PIM page cursors".

### Push failure routing

Every WebSocket session failure is classified and returned to the engine;
providers never choose retry versus give-up or sleep after a failure.

## Unsupported error construction

Local refusal helpers use `AccountError::unsupported` through the shared error
funnel, retaining their provider, scope and diagnostic decoration.
`Account::protocol` returns `Protocol::Jmap`, including for inherited
default-method refusals.

## Caller versions on contact and event mutations

Contact and event update patches, conditional deletes and conditional RSVP
accept a nonempty read-minted `ServerVersion::StateAt` and send it as native
`ifInState`. The value carries the native account ID and object type.
RFC 8620 Section 5.3 requires a mismatching state to reject the entire set
without changes. State belongs to the selected account and object type, not
an individual object's ETag or query state. Reads needed to construct a patch
never replace the caller state; a genuine stale state propagates as
`ConcurrencyConflict` without a refresh or retry. Wrong-owner, wrong-type,
other-kind and empty states are refused as Unsupported before I/O: an enterprise
user must not retry an edit forever with a token that can never match.
Absent versions retain ordinary mutation behavior. Capabilities advertise these
doors only when the corresponding PIM family has a primary or a shared account.
A version minted on a colleague's account carries that account's ID, so it is
accepted only by a door the owner-qualified id routes to the same account.

`ContactCard.version` and `CalendarEvent.version` expose the /get state on
single reads and on every hydrated list/range/search item. Query state remains
pagination metadata only. Email and Mailbox inventory states carry their distinct
object types. Email hydration metadata and foreign inventory carry the selected
native account ID, including shared accounts. Bulk admission validates the token
against each target's resolved account before grouping or submitting a set.

The bulk caller-state contract follows RFC 8620 Section 5.3:
https://www.rfc-editor.org/rfc/rfc8620.html#section-5.3
An Email state belongs to one account, not one message. Ready targets with the
same owner and optional caller state share one `Email/set`, bounded by
`maxObjectsInSet` and the local 500-object cap. Different owners or states
never share a set. A pending input flushes a partial chunk. A later chunk
carrying the same old state can still conflict after an earlier success;
no automatic token advance is allowed on the caller's behalf.

## Generic mail mutation eligibility

Whole-keyword replacement, adding `$draft`, changing mailbox membership and
destroying mail first read correlated Email ids and keywords. The read is
split at `maxObjectsInGet`. A missing or contradictory answer, missing
keywords or empty Email state refuses that target. A correlated `notFound`
follows the operation's absent-target policy. An Email carrying
`$bifrost-held` is refused with message-scoped Unsupported. An Outlook user
must cancel or reschedule through the scheduled queue, including while no
pending submission names the Email during reschedule. Eligible siblings
proceed. Whole-keyword replacement combines public flags with the reserved
keywords read from each eligible Email. Narrow patches that do not add
`$draft` need no eligibility read. An Email carrying any reschedule marker
(`$bifrost-rescheduling`, a withdrawing, withdrawn or dispatching marker) is
refused the same way: a filed schedule mid-reschedule has no pending row
between its cancel and its replacement, and its claim, read under the
write's own exact-state guard, is the only fence. The draft doors refuse
those markers too.

Moves, membership changes and destroys also refuse ready Emails named by a
pending submission on the same owner, including filed schedules from other
clients. An Outlook user moving a scheduled message to Trash expects the send
to stop, so the refusal directs them to cancel or reschedule it. Keyword-only
writes skip the Submission check. Mail-only owners keep their existing
request sequence. The guard queries by ready Email ids and pending status,
then correlates the query hits to an `EmailSubmission/get` by result reference
in one request. A full page without a total or a total beyond the page
triggers independent limit-one checks, so a heavily scheduled Email cannot
block its siblings. A vanished submission row gets one fresh lookup.
Unproven results fail closed as pre-write failures. The Email state guard
cannot detect a new submission that leaves the Email unchanged after the
lookup.

Each set uses the exact common Email state of its eligibility reads.
Unversioned conflicts can repeat the Email and Submission reads and rebuild
the set once. Caller-versioned calls require the read's state to match the
caller's version and retain that guard. Thread moves expand the thread once
and remove source membership only for members whose destination update was
confirmed. The source leg checks eligibility again and retains destination
progress if a member turns pending between legs. Thread expunge checks for
pending submissions only after confirming the Emails are still in Trash,
including in chunks processed after earlier writes succeed.

## Flag observation and reassertion capability

The account declares flag and destroy desired-state reassertion safe on stable
server ids. FlagsOnly hydration requires an explicit keywords property; its
absence is a per-item Protocol MissingField failure. A FlagsOnly success
carries the same `Email/get` `StateAt` the Metadata arm stamps, so a flag
refresh yields the `ifInState` for a caller-versioned flag write. The generic flag judge
uses the same ASCII-case-insensitive keyword identity as writes.

A server can re-add maintained keywords, such as attachment annotations,
after a Set. After an uncertain write, an unsatisfiable target can spend its
remaining attempt budget on writes that cannot stick. This bounded futility
is accepted; reassertion supplies no lost-update guarantee.

## Partial-commit evidence and cleanup

The public operation attaches once; transport and set helpers return typed
progress. Primary application comes from Application::from_leaf. An unreadable
send envelope or missing/malformed submission result raises application to
Uncertain, preserving the protocol leaf and recording the observation barrier.
Every transport failure carries net or local evidence, so no boundary
guesses a transmission state for one. Decode provenance is explicit at the
source: `EnvelopeDecode` covers HTTP envelopes, session/upload documents and
correlated WebSocket envelopes; `ResultDecode` retains the call id from typed
method extraction. Both carry acknowledged unreadable-success evidence at every
operation boundary. There is no blanket `From<serde_json::Error>`; outbound
serialization explicitly uses `RequestEncode`. The single-write legs (the
reschedule cancel and replacement create, the draft-update replacement create
and original destroy) share one classifier, `write_leg_error`: the leaf's own
application, raised to Uncertain for an undecodable or missing result or an
HTTP-level answer that may have landed, never over explicit Unsent evidence.
An HTTP answer may have landed unless `bifrost_net::Error::proves_refusal`
says otherwise (a 429, 401, 405 or 501 with no earlier possibly-committing
attempt), or it is a bare 4xx carrying a recognized RFC 8620 s3.6.1
request-level problem (`unknownCapability`, `notJSON`, `notRequest`, or
`limit` naming its limit) whose body `status`, if any, matches the wire. A
generic problem body is no evidence either way, and the body of a 5xx
cannot establish refusal. An enterprise user expects a throttled save or
reschedule to be plainly retryable, and never to be offered a blind retry of
one that may have landed. A wrong-method or wrong-account answer to a write is
already Uncertain in its leaf.

A proven refusal can destroy only an Email created by this call, never a caller
owned draft. Cleanup runs after advancing the Email-state cache. Its successful,
failed or unconfirmed result is a compensation naming only that Created step;
a missing destroyed(id) result is explicitly Unconfirmed. A serverPartialFail
submission may have changed server state and is excluded from the destroy
predicate: the Email stays, with Uncertain Submitted and committed Created
facts. Cleanup errors retain their own hints, scopes and causes and never replace
the primary refusal. There is no new cleanup or reordered write.

Filter create/update and the raw-send blob upload leave only unreferenced
server-collected temporary storage before the set; they need no separate
partial-commit producer. Calendar/contact writes each use one set call.
Bulk streams already preserve per-item lanes and carry no failed siblings.

Mailbox `mayShare` is projected into `ContainerRights::may_share`, including
false when the server omits the optional sharing right.

### Sync limit policy and lifecycle publication

`core/session.rs` owns cached core-limit interpretation (`CoreLimits`),
required-field validation (`validated_core_limits`), upload-size validation and
the positive object-batching view (`ObjectLimits`). Every installed session
initializes its immutable cache in `SessionState::derive`, including validation
errors. Refresh derives a fresh session and cache before publishing it; existing
requests retain their old snapshot and limits.
`sync/error.rs` maps the three protocol validation failures (absent, malformed
and unusable) to account errors. `sync/capabilities.rs` invokes this boundary
and owns the local set batch ceiling of 500 and the 100 ms batching wait.
Capability advertisement and both bulk mutation streams use the same set-size function; hydration uses the same
wait constant. Sync helpers carry the selected slot and its validated limits. Bare protocol
handles outside the sync registry retain the protocol-owned
`Session::object_limits` accessor.

The primary lifecycle walk stores its single Mailbox position and announced
mailbox names in one `LifecycleTopology` behind one lock. It has no account-keyed
position map: only the primary account is polled, and the account's primary slot
supplies that walk's handle and limits. Both ordinary changes pages and expired
history reseeds publish them together after yielding their events. A dropped
partial page leaves both unchanged, allowing a replacement stream to replay the
page. Duplicate events after interruption are preferable to missing sidebar
changes for an enterprise mailbox user. The open-time names snapshot remains
the baseline for rename detection; membership discovery deliberately performs a
fresh primary `Mailbox/get`, since discovery may run after open.

Membership discovery emits primary mailbox memberships (owner-qualified, like
the lifecycle events and snapshot diffs) and shared owner tags, but does not
enumerate shared per-mailbox Folder memberships. Those qualified
memberships enter the index through inventory and hydration. Foreign mailbox
lifecycle remains primary-only polling's documented limitation.

The foreign Folder codec retains its historical first-separator decoding,
including an empty owner and additional separators in the mailbox suffix.
Older versions accepted arbitrary native ids, so these consumer ids may already
have been minted and persisted. Rejecting them at the consumer reader could
orphan persisted containers. The empty mailbox suffix remains the intentional
account-level scope encoding. New server observations instead reject the reserved
separator during native `Id` deserialization, including account and membership
map keys, before any projection can mint a consumer id. Per-id answer ledgers
retain echoed submitted identities: an explicit notFound must still correlate
to its request. An id with no usable route never reaches a ledger; it is
refused locally (see "Owner-qualified ids"). Single-operation partial-commit
records re-qualify native ids with the routed slot's account.
An enterprise user must never have malformed server data redirect a read or
mutation to another account.
Opaque object/query/session/push state tokens retain their own decoding domain
and do not acquire native-id restrictions. Existing consumer bytes and their
first-separator parser are unchanged.


### Shared mail-set execution and progress

`sync/mail_set.rs` executes the Email/set mutations used by bulk mail writes,
keyword and membership patches, explicit destroys, and guarded Trash-thread
expunges. It correlates eligibility reads, sends exact guarded sets, and
maintains oldState/newState cache continuity. A conflict on an unversioned
eligibility-dependent set repeats the read and rebuilds the selection once.
Narrow keyword patches without a caller version are unconditional, so an
Outlook user can edit a flag during unrelated mailbox activity.

Bulk outcomes and the single-operation progress adapter use one per-id
classifier. A notFound covered by the shared absent-target policy is Skipped,
never Applied: the vanished message should disappear without an error or a
false claim that this operation moved it. Single-operation progress omits such
skips from committed steps. An unanswered id remains an uncertain application,
with the guarded or unguarded recovery advice preserved. Partial-commit primary,
committed and failed-sibling targets retain the consumer's namespace, including
the owner qualification for shared mail. Thread member ids use the same owner
namespace as the thread and its hydrated messages. Submission/create workflows
retain their separate created-object and compensation accounting.

Local unsupported helpers attach a shared `UnsupportedReason`, read through
`AccountError::unsupported_reason`, alongside their operation, scope and generic
unsupported message key. The builder validates that the reason belongs to an
Unsupported kind and preserves it through decoration. JMAP call sites pass
explicit reasons for absent submission, absent scheduled-send support,
unavailable send-as, foreign scheduled sends, a foreign account lacking
submission, container/label/flag variants, cursor scopes, MIME projections and
the range transport hook. Remaining unsupported request/data shapes use typed
RequestShape or DataRepresentation reasons. Diagnostic wording is support-only;
consumers branch on the reason, never on text or invented native codes.
Send-as routing preserves its precedence: feature availability, scheduled-send
support, known mailbox, then that mailbox's submission capability. The unknown
mailbox branch remains Request(Malformed), without an unsupported reason.

Shared-account PermissionDenied quarantine uses
`AccountError::revoke_foreign_scope`, retaining the original error as its source
and its cause and diagnostic evidence. Losing a delegated folder must leave an
enterprise Outlook user's own mailbox usable. Page cursor refusals use the shared
`AccountError::invalid_page_cursor` signal: reload only the caller-owned walk.

Thread deletion compares the caller's current container with the resolved Trash
container by exact opaque id equality, including the owner qualification. An
enterprise Outlook user deleting from a distinct folder expects a move to Trash,
never an expunge because its id differs from Trash only in letter case.

Email-state probes publish with a compare-and-replace under one cache lock and
return the winning state under that same lock. Both initial guard probes and
stateMismatch refresh probes preserve a concurrent cache advance. An Outlook
user expects concurrent edits to remain visible to mutation guards rather than
be hidden by an older in-flight probe. The network probe holds no cache lock.

The send boundary validates recipients through
`SendRequest::validate_recipients` before identity lookup or submission, for
both immediate and scheduled sends. Empty To, Cc and Bcc is Request(Malformed).

### Persisted cursor decoding

Payload header validation uses `OpaqueChangeState::open` in bifrost-types.
JMAP carries its shared `CursorDecodeFault` through error translation: older
payload envelopes retain `RetiredVersion`, and newer ones retain `FutureVersion`.
Both keep schema-incompatible recovery so durable state is rebuilt.
`CursorDecodeFault::builder` owns recovery classification: wrong protocol,
unreadable layout or malformed bytes require `SchemaIncompatible`; a readable
payload under a different scope requires `CursorInvalid` with that scope.
Account identity mismatch requires schema clearing because no retained scope can
safely consume another account's token. An enterprise user expects durable state
to rebuild without blaming the provider or silently missing mail.
Payload versions use `PayloadVersion`; change and backfill outer versions use
`TraitEnvelopeVersion`. These are separate types with explicit numeric access
for storage; existing wire values are unchanged.

## JSCalendar scalar and recurrence boundaries

`calendar_event/value.rs` owns validated `LocalDateTime`, `UtcDateTime` and
unsigned `Duration` values. Event start/duration setters and query bounds take
these types; recurrence override get bounds take UTCDateTime. Local and UTC
forms are distinct. Durations accept ordered weeks, days and time units,
including weeks followed by days and/or time, per RFC 8984 section 1.4.6.
For zoned event ends, weeks contribute seven nominal days each, combined
with the day component before the exact time component is added.
Fractional seconds up to nanosecond precision survive time and duration
conversion. Outbound durations require minutes between hours and seconds,
and a nonzero final fractional digit. Calendar reads accept the legacy
forms with omitted minutes or trailing fractional zeros so Outlook users
can still see those events.
The Account adapter parses shared times before constructing these wire values.
A missing inbound duration keeps its PT0S default. An invalid or
unrepresentable duration, including a duration with a non-ASCII unit, fails
single-event hydration with `Protocol(ParseFailed)`. An invalid nonempty
start or an overflowing end has the same result.
List and range reads retain valid siblings and report rejected events in
`Page::failed_ids`: an enterprise Outlook user expects the calendar to remain
visible with bad events reported.

RRULE validity comes from `bifrost_types::RecurrenceRule`, including duplicate
parts, positive COUNT/INTERVAL, typed BYDAY/UNTIL and frequency constraints.
Malformed outbound rules are Request(Malformed) naming `recurrence.rrule`;
valid parts outside the JSCalendar mapping remain Unsupported. Inbound JSON
rules are checked against the same shared grammar after conversion. Fractional
JSCalendar UNTIL is refused because RFC 5545 has no fractional UNTIL carrier,
except for the end-of-day label that projects to a DATE cutoff.
Raw recurrence text remains an observation carrier; it is parsed when interpreted
or written rather than making unrelated scalar edits depend on its validity.

Scheduled-send instants use the checked timestamp boundary and refuse
unrepresentable values as Request(Malformed). Rescheduling validates the new
instant before cancelling the existing submission, preserving the user's
scheduled message when its replacement cannot be represented.

Email-state probes reject empty states as Protocol(MissingField) before cache
publication or guard construction. Empty seeds supply no guard, and empty
changes observations cannot replace a usable state. A missing method response
is Protocol(PartialResponse) with Acknowledged transmission evidence, retaining
retry/reconciliation rather than declaring a terminal missing field. Unknown
FlagOp variants are local Unsupported refusals, including the defensive patch
builder path; they do not describe malformed provider data.

JMAP persisted cursor scope disagreement has a dedicated `ScopeMismatch` fault.
The changes-stream mapping exhaustively matches cursor faults: only a readable
scope disagreement restarts that scope; malformed state requires schema recovery.
Calendar range guard callers can construct an unlimited first window with
`EventRange::new(calendar_id, start, end, viewer_zone)`, plan it with
`window()`, then call the shared `RangeWindow::admits` guard.

The mail-set classifier reads `AccountOperation::skips_absent_target` for native
notFound responses. blobNotFound retains its error: missing input content does
not prove that the mutation subject vanished. Skips never become committed writes.
The set translator classifies blobNotFound as Request(PreconditionFailed) with
or without an item scope, keeping the typed wire code and acknowledged
transmission: it names a missing input (an expired upload, an attachment or
import blob), and an Outlook user must not be told the message was deleted
because an attachment upload expired.

The JMAP send boundary passes `Protocol::Jmap` to shared recipient validation
so its local empty-send refusal retains the account protocol.


`sync/error.rs` has no separate per-item set classifier. Its mutation-classifier
tests exercise the live `sync/mail_set.rs::classify_set_response` boundary,
including missing input blobs retaining errors for operations that skip absent
subjects. This keeps test expectations on the policy used by real mutations.

## Credential-safe provider error exports

The sync error mapper retains typed set, method and problem codes plus HTTP
status. Problem request ids use bifrost-net's shared correlation shape check.
Server descriptions, problem titles/details and arbitrary limit names are
omitted from exports, including primary-cause detail. Limit classification still
reads the original name. Enterprise users expect support consent to protect
credentials echoed in server prose while keeping typed failure and retry evidence.


## Preencoded Basic credentials

JMAP's internal Basic credential remains an already encoded Authorization value.
It does not join net's username/password credential container: decoding and
re-encoding this header-bound representation would add no authentication
capability, and the HTTP/WebSocket consumers still need the encoded value.
Bearer sources continue to use net's shared coordination. The encoded Basic
value remains reusable credential material despite being base64.

Reusable pre-encoded Basic authorization values use the shared zeroizing `bifrost_net::credentials::Secret`. Problem and method formatting omits raw descriptions and unknown identifiers. Decode diagnostics retain JSON positions and categories without rejected values. Exact known problem limit names remain available to support.

WebSocket runtime, frame-write and handshake diagnostics use fixed categories
instead of formatting foreign errors or their sources. Handshake refusal status
and typed proxy classification remain available, with transmission evidence
unchanged. Subprotocol mismatches omit the returned header text. Enterprise
users expect support consent to protect credentials echoed by a peer.
`JmapCredentials::Basic.password` is the zeroizing `bifrost_sasl::Secret`,
imported through bifrost-net's public re-export, matching the encoded credential.

## Response identity and local batching refusals

A native id containing the reserved owner separator rejects the entire decoded
response. It is not dropped as an individual row: that could silently complete
an incomplete inventory or lose a write outcome. An enterprise Outlook user
expects a visible failed read rather than missing mail or an unaccounted write.
No cursor may advance from the rejected response. Legacy consumer ids and
submitted-id echo ledgers retain their existing treatment.

Raw RFC822 reads correlate Email/get with the requested message. An explicit
notFound is NotFound(Message). A correlated Email without blobId is
Protocol(MissingField) scoped to the message: RFC 8621 makes blobId server-set
on every Email, and the answer just showed the message exists. A
response with neither the requested Email nor its explicit notFound is
Protocol(ContractViolation), including a response containing a different Email.
An enterprise Outlook user must not see unrelated server data reported as a
vanished message or receive that other message's body. An HTTP 404 on either
leg (the Email/get endpoint or the blob download) is Server(Error) with status
404, still scoped to the message for diagnostics, and never permits absence
inference: it cannot tell a deletion race from a failing route or content
store, and the correlated notFound is the only answer about the Email itself.
Every other status keeps the message as its resource, so a 403 is still
PermissionDenied on the message. `JmapErrorContext::message_transfer` carries
this rule.

The first method-level unknownMethod refusal requires SyncState(CapabilityChanged)
and RestartAccount. Typed dispatched methods carry a capability contract; losing
recognition of that method requires rediscovery. An enterprise Outlook user
expects a previously available action to recover against current server
capabilities. Initial local capability selection failures remain Unsupported;
unsupported sort and filter shapes also retain their existing classifications.
The factory retains refusal history per engine account and native account/method
pair across fresh clients, factory clones, and session rediscovery. Further
refusals of that door are terminal Unsupported(OperationUnavailable), even if
the server still advertises its capability. A successfully decoded response clears only that native account/method entry,
including implicit responses. Rediscovery compares session capability URI sets
and each native account's capability URI set; a changed advertisement clears
history, while unchanged rediscovery preserves the terminal-refusal guard.
State tokens and capability configuration values alone do not reset history.
Permanent account removal (`SyncEngine::remove_account`) calls the factory's
`AccountFactory::forget_account`, which prunes the engine account's map entry
across factory clones and clears the history already handed to live clients.
Ordinary handle drop during restart, plain `detach` and `reattach` preserve
history. Dropping the last factory owner releases its map. A consumer removing
an account it already detached calls `forget_account` on the factory itself.
An enterprise Outlook user expects one reconnect attempt followed by a clear
unsupported result rather than repeated reconnects. Other method doors retain
their own discovery attempt. Implicit responses use the same history as explicit
handles: an implicit Email/set refusal is keyed as Email/set in the submission
handle's native account, never as EmailSubmission/set. This also applies to
state-only extraction after a failed Email create or import resolution.
The native unknownMethod cause and acknowledged
transmission evidence survive both classifications.

Exceeding maxCallsInRequest while assembling a library-owned batch is
Internal(InvariantViolated), with InternalFailure recovery. The enterprise user
cannot repair the library's call-budget accounting. A server limit refusal for
a request admitted by the local budget retains its provider-refusal
classification; request byte-size and upload-size refusals remain
Request(PayloadTooLarge).

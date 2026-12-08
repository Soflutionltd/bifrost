# bifrost-caldav reference

Factory-returned accounts have `bifrost_types::ClosingAccount` as their
outermost boundary. The shared `Account::close` contract governs admission:
calling close synchronously shuts admission, and work first polled afterward
refuses with `AccountClosed` / terminal `Cancelled`, including inherited
unsupported methods and new streams. Pure accessors and cursor classification
remain available. Admitted work retains provider shutdown behavior and
transmission evidence. Provider transport and resource guards remain in place
for work admitted before close; an enterprise user removing an account expects
new work to stop without hiding the outcome of an already admitted write.

DAV status errors and generic net failures use `bifrost_net::classify_status`
with the same declared policy: a dialect resource hint and a 423 conflict
override. Shared 409/412 conflicts refresh state, 400/422 are malformed
requests, and 413 is `Request(PayloadTooLarge)`. An enterprise user gets the same recovery for the same refusal
regardless of which transport path preserved it. The policy applies account
throttle scope once for 429/507; dispatch does not stamp it again.
Classification returns one `PrimaryCause`; rate/quota payloads carry the
throttle policy and cursor state causes carry their required `CursorScope`.
Cursor rebinding updates that typed target, so collection-token expiry restarts
the cursor advertised by the account. See `reference/error-model.md`.

Every request declares its `ReplayPolicy` at the call site. Every event PUT
(create, conditional update and unconditional update alike), scheduling
replies, MOVE and versioned deletes are Never and require read-back after an
ambiguous drop; unconditional deletes remain replayable with gone targets
absorbed. See "Which requests are declared unreplayable, and why" below.
Net narrows possible-commit failures; DAV also stamps its own minted failures.

Current Stage 4 standalone CalDAV account implementation.

## Public surface

- `CalDavCredentials` - Basic or bearer credentials. `bearer(token)`
  wraps a raw string; `bearer_source(Arc<dyn TokenSource>)` takes a
  shared rotation source. The bearer token is read via `current().await`
  per DAV request (inside the timed dispatcher), so a token rotated mid-sync is
  honored on the next request without reopen. A target 401 forces one
  `refresh_if_unchanged` with the exact rejected token and replays the owned
  request body using the returned token; a second 401 is `AuthLost`. Basic
  credentials are not refreshed. `Clone` only, hand-written
  `Debug` redacting the source; no `PartialEq`/`Eq`.
- `CalDavConfig` - base URL plus credentials (`Debug`/`Clone`, no
  `PartialEq`/`Eq`).
- `CalDavAccountFactory` - implements `AccountFactory`.

`CalDavAccountFactory::open(account_id)` discovers the current principal once,
then reads the calendar home, scheduling address set, and schedule outbox in
one multi-property principal PROPFIND. Discovery errors fail the open rather
than being mistaken for absent scheduling support. The factory caches the
default calendar URL and returns an `Arc<dyn Account>`
inside an `OpenedAccount` whose skip lane is always empty
(single-principal surface).
The raw DAV client, XML parser, and iCalendar projection stay
crate-private; consumers use only the factory and the shared `Account`
calendar primitives.
Discovery tries `/.well-known/caldav` first - built from the ORIGIN of the
configured base URL via `bifrost_dav_core::url::well_known_url`, never by appending
the suffix to a configured path - and falls back to the configured
base URL only when that initial principal lookup answers that it is not a
discovery endpoint, or its successful body names no principal. Five probe
answers mean that: 404, a 405 (a static site or a proxy sitting on the origin
root in front of the DAV path, common enough that a 404-only rule failed the
open on deployments whose configured base URL works), a locally-refused
redirect - RFC 6764's canonical shape is a well-known redirecting to another
host, which the credential-origin gate cannot admit before discovery has
authenticated anything, so the walk refuses it as `Request(Malformed)` - a
redirect the walk will not follow at all (a chain past the hop cap, or a
`Location` that will not resolve or will not decode), which classifies as
`Protocol(ContractViolation)` (see `client.rs` below), and a
body that will not parse as DAV XML (`Protocol(ParseFailed)`), the motivating
case being the front end answering the PROPFIND with `200 text/html` and its
index page: the same deployment shape one status apart from the 405, and an HTML
document fails the XML parse rather than decoding as an empty multistatus. That
arm is deliberately not narrowed: ANY `Protocol(ParseFailed)` from the
well-known principal lookup triggers the fallback, INCLUDING malformed or
truncated DAV XML from a genuine discovery endpoint. The predicate cannot
distinguish the two - both arrive as an XML parse failure with no headers in
hand - so the distinction is unobtainable at this seam, not merely
unimplemented. It is safe because the fallback cannot accept bad data: it
performs a FRESH principal lookup against the configured base URL and requires
its result, then runs principal discovery normally. Nothing partially parsed
from the failed probe is reused, no origin from it is admitted, and the
base-leg and post-principal failures still propagate. The most a fallback can do
is prefer the user-configured endpoint over a probe that would not parse. The
real cost is a lost DIAGNOSTIC - an operator is not told that the well-known
endpoint is serving truncated XML - and this crate accepts that cost here rather
than fail the open on a deployment whose configured base URL works. A 401 or
403 still FAILS the open: those come from a discovery endpoint that exists and
refused the credential, and retrying the base URL would bury a reauthorization
signal. The widening applies to the well-known probe only, never to a request
against the configured base URL, where a parse failure is a real
contract violation rather than evidence that this was never a discovery
endpoint. A failure after the principal is identified is
not a root-discovery fallback trigger: a principal whose answer parses but names
no `calendar-home-set` is `Protocol(MissingField)` through the same
`missing_field_error`, which is deliberately not an arm of the fallback
predicate. `ParseFailed` says the XML was broken; `MissingField` says it was
well-formed and silent, and both derive `ProviderContractViolation`.

The `ContractViolation` arm exists because those redirect failures used to be
`Request(Malformed)` and fell back through the refused-redirect arm;
reclassifying them without widening the predicate would have silently narrowed
it. A well-known that loops is a probe answer nobody can use, the same shape as
one that will not parse, and the fresh lookup against the configured base
inherits nothing from it. On the probe path, net's redirect classification produces that kind;
an oversized body is mapped to `Protocol(PartialResponse)` first.

The principal walk is not this crate's. It is
`DavDispatch::discover_current_user_principal` in `bifrost-dav-core`
(`discovery.rs`), shared with `bifrost-carddav`, with
`DavProtocol::well_known_service` naming the dialect's well-known suffix. Both
legs run through one private `discover_principal(root)` inside it that performs
the PROPFIND and the decode together, so the probe's parse failure surfaces as
an `Err` the fallback predicate can read rather than being lifted past it. The
base leg never consults the predicate, and a base answer that parses but names
no principal is `Protocol(MissingField)` (built by dav-core's
`missing_field_error`, with an acknowledged attempt), while a base body that will
not parse stays `Protocol(ParseFailed)`. What stays here is the step after the principal: the
multi-property principal PROPFIND in `discover_account_for_principal`. The walk
is pinned once, for both dialects, in dav-core:
`every_fallback_answer_retries_the_configured_base` (the hop-cap loop
included), `a_probe_naming_the_principal_ends_the_walk`,
`a_refused_credential_on_the_probe_fails_the_open` and
`the_base_leg_fails_on_what_the_probe_would_have_survived`.

DAV sends each logical request through bifrost-net's shared redirect walk with
one 30-second total deadline. Net bounds credential lookup, the one-shot 401
refresh, concurrency and rate admission, retries, redirect drains and the final
body by that same deadline. Standalone `auth_headers` calls retain their own
30-second bound. No redirect restarts the clock, so an enterprise user gets a
bounded operation even when a proxy keeps relocating it.

`DavHopPolicy` supplies origin admission and credentials, preserves methods and
bodies on 301/302/307/308, returns 303 as data, rebases MOVE Destination and
checks dialect targets before each dispatch. A GET cannot fulfill a DAV query or
conditional write, which settles the method policy. Origin identity is net's
`origin_key`: scheme, normalized host and effective port; neither a new port nor
a downgrade can inherit a credential. The shared ten-hop cap bounds loops while
allowing ordinary enterprise discovery/proxy chains. DAV overrides an injected
AccountNet's redirect settings with this policy, keeping its existing behavior.

Every request carrying a `Destination` header (MOVE, COPY, or anything else) has
that destination checked against the admitted-origin set by
`DavHopPolicy::check_target`, before each wire hop including the first. The
gate therefore holds for raw `send_raw_request` callers as well as
`move_resource`; a destination on an unadmitted origin, or one that is not
absolute, is a local `Request` refusal with nothing sent.

There is no DAV exchange loop, refresh loop or `RedirectHistory`. Net's
`AttemptLedger` retains every response and possible commit across hops. A later
local, credential or unsent failure after an unreplayable possible commit enters
`Protocol(PartialResponse)` and requires reconciliation. Typed dialect refusals
travel through `Error::HopPolicy` and the same history envelope. Earlier
acknowledged responses remain diagnostic evidence, including when a target is
refused before its dispatch.

Status classification receives the response's `Retry-After` as bifrost-net
anchored it at receipt (`DavResponse::retry_after`), never a reparse of the
headers: delta-seconds are `RetryHint::Until`, HTTP dates stay
`RetryHint::At`, including elapsed dates. Rate-limit and quota errors carry account
throttle scope as DAV's conservative scheduling policy. Client refusals other
than 401/408/429 and the unsupported-method 501 are selected as data through net, preserving complete DAV precondition bodies and
avoiding status retries for MOVE/filter fallback. Authentication recovery and
transient-status retries stay in net; exhausted retry and rate-limit errors
retain its complete history. Earlier possible commits on unreplayable requests
still require reconciliation, using net's shared ledger rather than a private
refusal list. Conditional 412 and locked 423 remain DAV conflicts; 400/422 are malformed requests,
413 is `Request(PayloadTooLarge)`, and 408/502/503/504 are unavailable. Cursor-invalid 410 is interpreted only by the
sync-collection caller before the generic resource ladder.

The local multi-leg error ranking is a DAV aggregation policy. Its inputs are
multiget, filtered-query and directory-query failures. CalDAV's expired-token
error is produced only by its single sync-collection REPORT and propagates
directly, outside these folds; neither the legs nor their cursor-free net
context produce scope restart or disable directives. There is no reachable
mixed cursor-invalidation/terminal-leg case justifying a universal ordering of
engine actions. Adding a cursor-bearing leg would require explicitly preserving
its scope and action.

## Module layout

- `lib.rs` - public config / credentials / factory.
- `account.rs` - crate-private calendar-only `Account` impl.
- `client.rs` - crate-private CalDAV client: discovery, `PROPFIND`,
  `REPORT`, `GET`, `PUT`, and `DELETE`. Wire traffic rides `bifrost-net`
  through `bifrost-dav-core`'s `DavDispatch`, so DAV legs share the retry
  budget, per-host rate limiting, bandwidth metering and observability with
  every other HTTP protocol crate; scripted transcripts exercise DAV flows at
  the wire, below all of it, without a listener. DAV supplies credential policy
  through the shared net walk. Every request path classifies a non-2xx status
  before the body is parsed, so an error page can never decode as an
  authoritative empty report - except the two that must read a status as data,
  and read the raw response through `report_raw_response` to do it:
  `sync_events`, which sees 403 `valid-sync-token` and 410 as cursor
  invalidation rather than failure, and the `href_query_leg` filtered lanes,
  which see a refused filter (400/405/501, or a 403 naming a filter
  precondition) as a signal to degrade to a local match rather than to fail the
  call. Both classify every other non-2xx.
  A response body exceeding the buffered ceiling is classified as
  `Protocol(PartialResponse)` with `Attempt(Acknowledged)`, so a completed
  non-idempotent mutation reconciles instead of replaying blindly.
  Credential-bearing requests are limited to the configured base origin plus
  calendar-home and scheduling origins delegated by an authenticated principal
  on that origin. Resource hrefs, consumer-provided native ids, and a
  cross-origin principal href cannot extend that internal origin set. A
  delegated origin may never weaken the transport guarantee the configured base
  URL established: when the base URL is `https`, a discovered `http` home is
  refused admission, so discovery cannot become a downgrade channel for the
  account credential. A cross-origin `https` home is admitted, because a
  principal and a calendar home on different hosts of one service is a real
  deployment shape. Discovery stages these origins without changing trust;
  they are admitted only after the complete authenticated discovery succeeds,
  before the account is shared or a home request starts. Every hop runs in bifrost-net's shared walk with
  `DavHopPolicy`, re-minting credentials only after the target's complete origin
  has passed the admitted-origin gate. An unadmitted `Location` fails locally
  without dispatch. Methods and bodies survive 301/302/307/308; 303 is returned
  as data. The walk uses bifrost-net's `DEFAULT_MAX_HOPS`.
  A redirect the walk will not follow - a chain past that cap, a `Location`
  that will not resolve against the effective URL, or one that is not valid
  UTF-8 - is classified through
  `bifrost_net::into_account_error_with_throttle_scope` with DAV's explicit
  account throttle policy, matching the transport's own redirect classification:
  `Protocol(ContractViolation)` with `Attempt(Acknowledged)`, deriving
  `ProviderContractViolation`. Each is raised after the server answered a hop
  and is about what it answered. They were `Request(Malformed)` -> `ClientBug`
  with no transmission evidence, and an undecodable `Location` was not an error
  at all: the 3xx came back as a response and the status ladder read it as a
  server refusal. The refused hop to an unadmitted origin is NOT among them; it
  is this client's own credential-gate decision, raised by the walk itself
  before the next hop goes out, and stays a local `Request(Malformed)` - the
  kind the discovery fallback predicate reads a refused well-known redirect by.
  It is stamped with an `Acknowledged` attempt, because the previous hop was
  sent and answered with the redirect being refused (the same stamp covers a
  move `Destination` that cannot be rebased onto an admitted origin after a
  redirect); a first-hop refusal in `auth_headers`, where nothing has been
  sent, carries none. The stamp moves no recovery class. Pinned by
  `a_redirect_the_walk_will_not_follow_is_the_providers_contract_fault` and
  `a_refused_redirect_says_the_first_hop_was_answered` in dav-core. The walk
  also gates its FIRST hop before sending, refusing an unadmitted origin as a
  local `Request(Malformed)` with no attempt: `DavRequest::new` and
  `send_raw_request` are public, so a caller can hand over a URL that never
  passed `auth_headers`. Checking only the final response, as the walk once
  did, ran after the request had already gone out.
- `parse.rs` - XML response parsers for calendar discovery, event
  listing, multiget hydration, and nested href properties. Calendar
  collection metadata and href-valued discovery properties are staged per
  `propstat` and committed only for successful 2xx statuses or a missing
  status, which RFC 4918 requires but the parser tolerates as success.
  Event listing properties (`getetag`, `getcontenttype`) are staged and
  committed by the same rule as everything else - the depth-1 listing wrote them
  straight to the committed field for a while, so an etag echoed back inside a
  refused propstat poisoned the snapshot etag that drives the change diff and
  the inventory fingerprint.
  A response with NO propstat at all still names a member, so it commits as an
  etag-less entry rather than being withheld; only a response whose ONLY
  propstat failed moves to the failure lane. `bifrost-carddav` reads it the same
  way - it used to require a successful propstat, which dropped such a response
  out of both lanes and let the diff destroy a contact that exists.
  `parse_propfind_events` returns a
  `CalDavEventListing`: committed non-collection `entries` plus `failed`
  (non-collection resources whose only propstat failed within the 207, each
  carrying its member status), so the snapshot
  diff preserves a transiently-failed resource instead of destroying it and the
  listing classifies through the RFC 4918 s13 ladder. `failed_hrefs()` projects
  that lane onto the bare ids the diff guard and `Page::failed_ids` take.
  Resource identification does not depend on an `.ics` suffix or a returned
  content type. Depth-1 listing, calendar-query, text-query, and multiget
  requests include `resourcetype` and exclude collection self-responses;
  `sync-collection` accepts every returned member href because
  that REPORT supplies neither content type nor a naming convention - the one
  response it drops is the collection's OWN, identified by href, which is also
  where the RFC 6578 truncation marker rides (see `changes_stream` below). The
  `collection` marker obeys the same commit-on-success rule as every other
  property: seen inside a `propstat` it is staged and promoted only if that
  block's status was 2xx, so a server echoing the requested prop skeleton
  (`<collection/>` included) back inside a 404 propstat cannot discard an
  event whose own properties came back 200.
  Propstat-scoped values live in one `PropStat` staging struct cleared with
  `mem::take` at commit. An absent status remains success, while a present but
  unparseable status remains an explicit non-success - including an
  empty-element `<status/>` inside a propstat, which is present rather than
  absent and therefore refuses it.
  Event listing and multiget parsers use element-stack parent checks so
  nested same-name properties do not overwrite response-level hrefs or
  propstat status. Every text-bearing parser accepts both XML text and
  CDATA. Scheduling address-set extraction returns every nested href;
  single-valued discovery properties use the first. Response hrefs are
  rebased against the URI of the request that produced the multistatus,
  yielding absolute native URLs at the decode boundary before the account
  layer can consume success or failure lanes. The base is the EFFECTIVE
  request URI: the DAV transport carries the post-redirect URL back on
  every response, because the redirect policy follows admitted-origin hops and
  RFC 4918 resolves against the URI that actually served the body.
  Element identity is the resolved XML namespace URI plus local name, so a
  prefix can change without changing a DAV property, while a vendor property
  in its own namespace named `status`, `calendar`, or `href` cannot impersonate
  the protocol element.
  DAV structural tags also accept unqualified spelling and the conventional
  undeclared `D` prefix used by some servers. An undeclared prefix other than
  `D` is left unresolved and never treated as DAV; a declared foreign namespace
  always remains foreign. Protocol readers use namespace-explicit href and
  collection-property variants; these also let an extension caller supply its
  own namespace without editing a name table. The original name-only helpers
  remain source-compatible.
- `ical.rs` - iCalendar projection between DAV resources and
  `bifrost-types` calendar events. Parsing-in uses `caldata`'s streaming
  `ContentLineParser` (RFC 5545 unfolding that strips exactly one fold WSP,
  and quoted-parameter splitting that tolerates `:`/`;`/`,` inside quoted
  values). Property values are stored raw by caldata; TEXT fields (summary,
  description, location) are unescaped at read time via a single
  left-to-right scan. `event_from_ical` projects the ONE VEVENT an event id addresses, and
  `select_block_index` is that selection; the patch writer calls the same
  function (keyed by the event's own `recurrence.recurrence_id`), so a patch
  splices into the VEVENT the event was read from. A bare resource id is the
  master: the first VEVENT without a top-level `RECURRENCE-ID`, wherever it sits
  in the body (an override-first body patches its master, not its first block).
  A resource holding only overrides has no master: a lone override is the event
  of the bare id, and SEVERAL are `AmbiguousResource`, refused as a local
  `Request(Malformed)` naming the qualified ids, because answering with the
  first would return a VEVENT the id does not name.
  `events_from_ical` projects *every* VEVENT (master
  plus each recurrence override / CANCEL), carrying RECURRENCE-ID and STATUS
  through, and is used by the range/search listing paths (override instances
  take a recurrence-qualified `EventId` but keep the resource native id). Both
  it and `event_from_ical` mint ids through `event_id_for`, so a direct read
  produces the id the listing gave.

  **A recurrence-qualified `EventId` reads and updates the override it names;
  delete and RSVP refuse it.** `EventId("{uri}#{recurrence_id}")` is minted for
  every override the listing lanes return, so it is the only id a consumer
  holds for one - including every VEVENT of a resource with no master. The
  instance half is the override's shared recurrence key
  (`2026-06-09T14:00:00`, `2026-06-09`), not the raw `RECURRENCE-ID` text:
  `block_keys` reads each `RECURRENCE-ID` with its `TZID` and `VALUE` onto the
  master's `DTSTART` clock (when the resource holds no master, the one basis
  every identifier states, RFC 5545 putting them all in the master's: one
  clock and one value type; overrides stating different bases, say one
  `TZID=Europe/Oslo` and one `Z`, leave the series clock unknown and fail the
  resource as below), so `;TZID=Europe/Oslo:20260609T140000` and the same instant in
  UTC are one key. Every override's id changed once when this landed
  (`{uri}#20260609T120000Z` became `{uri}#2026-06-09T12:00:00` on a UTC
  series), a change the owner accepted with the shared-key ruling. An override
  whose identifier will not convert (an unresolvable zone that must be
  converted through, the second pass of a fall-back hour, malformed) or two
  overrides on one key fail the resource (`UnrepresentableInstance`: into
  `failed_ids` on a listing, `Protocol(ParseFailed)` on a direct read), since a
  master projected without the override would regenerate the slot it moved.
  `split_event_id` splits at the first `#`, the wire address is the resource
  alone, and the instance half, parsed as a key, selects the VEVENT whose key
  `block_keys` gives; every selection site (listing ids, `event_get`, the patch
  writer, the reply) goes through that one index. An instance half that is no
  key names no VEVENT. `event_get` returns that VEVENT under the id it
  was asked for; an instance no VEVENT carries any more is `NotFound`, with
  `AbsenceEvidence::Local`: the server returned the resource and the client
  read it as the instance missing, so no consumer settles an absence on it.
  `event_update` splices only that VEVENT and PUTs the resource, leaving every
  other VEVENT byte for byte; a recurrence replacement stays `Unsupported`
  (any override present), and a `calendar_id` move is refused before any I/O
  because a MOVE relocates the whole series.
  `event_delete` and `event_rsvp` still refuse an id containing `#` via
  `reject_recurrence_instance_id`, before any I/O, as `Request(Malformed)` ->
  `ClientBug`: a URL fragment is never sent, so the request would act on the
  whole resource. Unguarded, `event_rsvp` answered for the series and
  `event_delete` DELETEd the whole `.ics` - **deleting one occurrence destroyed
  every occurrence**.
  `recurrence_instance_ids_are_refused_before_reaching_the_wire` pins the two
  refusals against an empty transport script, so a removed guard starves the
  script rather than failing quietly; the read and update halves are pinned by
  `a_listed_override_id_reads_and_updates_the_vevent_it_named`.

  The first-`#` split is right because no resource URL holds a raw `#`: it would
  be a URL fragment delimiter, so a conforming server percent-encodes a literal
  one as `%23`, which the split leaves in the resource half. A server that sends
  one raw is normalized where hrefs are resolved (`parse::resolve_href`, the one
  funnel for every href this crate reads) to `%23`; otherwise `Url::join` keeps
  it as a fragment, no request ever carries it, and the split would cut the
  resource in two. A recurrence key never holds a `#`. Pinned by
  `a_raw_hash_in_an_href_resolves_as_a_literal_character` and
  `split_event_id_keeps_an_encoded_hash_in_the_resource`.

  Real per-occurrence delete would mean removing that component (an
  occurrence delete emitting `EXDATE` on the master, or `STATUS:CANCELLED` on
  the override - they differ in what attendees see). This is deliberately not
  scheduled. CalDAV is the only calendar crate with the problem, because it is
  the only one whose provider exposes no per-occurrence resource: Graph syncs
  through `calendarView`, whose occurrences carry genuine Graph ids; JMAP keeps
  overrides inside the master object, projects each edited one under the same
  `{native}#{key}` id shape, and writes one through its `recurrenceOverrides`
  entry on the master (a delete excludes the key); Google's `{calendar}::{event}` ids wrap the provider's own instance
  ids. None can inherit this shape, so fixing it here buys them nothing.

  A nested component this projection does not model - a vendor X-component, a
  nested VTODO - is skipped WHOLE, including any VALARM inside it. Its
  properties used to be appended to the master's own list, where
  `pick_datetime`'s specificity ladder could prefer the sub-component's
  TZID-bearing DTSTART over the event's own value.
  VALARM sub-components project into `CalendarEvent.reminders` (relative
  DURATION or absolute DATE-TIME triggers). All-day ends follow the
  exclusive `EventTime` contract: an iCalendar all-day DTEND is neither
  decremented on read nor incremented on write (it matches bifrost-google's
  verbatim exclusive end).
  The projection constructs shared parsed `EventTime` values. The writer reads
  their kinds rather than an enclosing all-day flag, rejects malformed touched
  bounds, and uses the shared exclusive-end and compatible-shape validation.
  An explicit all-day/timed patch converts merged stored bounds before writing
  them. Missing ends retain the omission policy below, and scalar patches leave
  malformed untouched times alone. Relative and absolute reminder triggers are
  parsed into shared timing types; malformed triggers remain `Unparsed`.
  For an inconsistent observed timed DTSTART and date-only DTEND, the start
  determines the event's mode. Both bounds remain available for inspection;
  a damaged end must not turn a timed appointment into an all-day row.
  Tokenizing rather than using caldata's typed builder means strict
  singleton enforcement never hard-fails ingest: a duplicate DTSTART is
  resolved with a precedence picker (VALUE=DATE > TZID > UTC > floating)
  rather than rejected. A genuinely malformed body (unterminated quoted
  parameter, missing name/value, invalid UTF-8) returns an error;
  `event_from_ical` is fallible and the listing/search paths route a
  single bad resource into `Page::failed_ids`, while the single-resource
  paths (`event_get`, `event_update` and `event_rsvp`, all through
  `fetch_event_from_url`) surface `parse_error`: `Protocol(ParseFailed)` with
  an acknowledged attempt and the event's `ErrorScope::Calendar` (the
  single-resource overload below), deriving `ProviderContractViolation`,
  because the body is the server's answer to a GET. It was `local_error`
  (`Request(Malformed)` -> `ClientBug`), which told the consumer to fix a
  request it had nothing to do with. Pinned for get and update by
  `an_unparseable_event_from_the_server_is_the_providers_fault`, which scripts
  one response per call so an update that went on to PUT would starve the
  script. A TZID-bearing local time
  projects as a bare wall-clock value
  (no false `Z`) with the zone in `timezone`, and a floating local time (no
  TZID, no offset) projects bare with no zone, as `EventTimeKind::Floating`:
  a floating 09:00 shows at 09:00 wherever the user is, as Outlook shows it,
  so it is never anchored to UTC. A bare absolute `TRIGGER` is the exception
  and reads as UTC, since RFC 5545 defines absolute triggers in UTC. A
  floating event has no instant, so the range guard retains it on the
  list-and-filter fallback; the range query selects it on the viewer's clock
  (`events_in_range` below); Microsoft/Windows zone names
  (e.g. `W. Europe Standard Time`) are labelled with their IANA name via
  caldata's proprietary-TZID table; the label is for the consumer, and every
  computation inside the crate keeps the TZID exactly as the wire spells it
  (see "One zone context per resource" below). A non-ASCII DATE or DATE-TIME grammar value is
  preserved verbatim rather than sliced at fixed byte offsets. `DTSTART`
  plus `DURATION` projects an end when `DTEND` is absent, splitting the
  duration the way RFC 5545 s3.3.6 does, the same split bifrost-jmap makes:
  under a known TZID the start is resolved (fold earlier, gap forward, jiff's
  `compatible`), the DAY and WEEK parts are added on the zone's wall clock from
  that resolved start, and the time part is then added as elapsed time, so
  `P1DT1H` from 01:30 the day before a spring-forward ends at 03:30, not in
  the gap. Days run from the RESOLVED start, as the RDATE period rule below
  does; bifrost-jmap adds them to the written wall clock, so the two differ
  only for a start written inside a gap. A floating start or a zone nothing
  defines adds both parts on the wall clock; an instant start adds both as
  elapsed time. Under a definition this crate cannot evaluate the end is
  unknown (`None`), not a wall-clock sum: across a fall-back the sum names the
  wrong pass, and an echo of it as an explicit end would move the meeting; a
  patch keeps the stored DURATION. The duration grammar is the strict RFC one (bifrost-types
  `recurrence_dates::RfcDuration::parse`): a negative or malformed duration, or a time part on a
  DATE start, projects no end. A DTSTART or DTEND under a TZID the
  resource's zone context resolves projects with the instant it names
  attached (`EventTime::resolved_instant`, compatible resolution), and a
  DURATION end with the exact instant it lands on, so one in the second pass of
  a fall-back hour stays the second pass.

  **One zone context per resource** (`ical/vtimezone.rs`, `Zones`). Every
  TZID of a resource - the projected bounds, a DURATION end, RDATE / EXDATE /
  RECURRENCE-ID conversion, the patch writer's encoder, its second-pass
  DURATION and the written-bounds check - resolves through one context: the
  body's own VTIMEZONE of that exact TZID spelling when it carries one with
  observances, since that is the definition the server reads the resource by
  (RFC 5545 section 3.6.5); the tz database through the Windows alias table
  when it carries a bare one or none; nothing for a component in a form the
  evaluator does not read. So a resource redefining `Europe/Oslo` as a fixed
  `+0100` projects its July 09:00 at 08:00Z, an Outlook "customized time
  zone" (`TZID:Office`) resolves and its RDATE / EXDATE values read, and an
  explicit instant a patch writes is encoded on the clock the resource
  carries. An evaluated definition is compiled into a jiff `TimeZone`
  (synthesised TZif data) so the shared bifrost-types helpers apply to it;
  jiff's compatible resolution is RFC 5545 section 3.3.5's reading (a repeated
  wall clock takes its earlier pass, one in a gap is read in the offset before
  it). The compile refuses, as unevaluable, two onsets on one instant naming
  different offsets and two transitions whose skipped or repeated wall-clock
  spans overlap (jiff would read such a wall clock by an offset not in force).
  An open-ended rule is expanded through jiff's last year, so nothing inside
  jiff's range reads a held-over offset. A ruled observance whose `DTSTART` is not an
  instance of its own rule, the form Exchange writes
  (`DTSTART:16010101T030000` beside `BYMONTH=10;BYDAY=-1SU`), contributes its
  rule alone: RFC 5545 section 3.8.5.3 leaves that set undefined, and keeping
  the onset puts a STANDARD and a DAYLIGHT onset on one instant. After the
  earliest onset an observance's `TZOFFSETFROM` only places its onset; the
  offset in force is the previous onset's `TZOFFSETTO`. Compiled definitions
  are cached process-wide (bounded), since a collection's resources repeat a
  few identical components. Under an unevaluable definition nothing is
  attached on read and a bound written under it is refused `Unsupported`
  (`DataRepresentation`, `ZONE_DEFINITION`).

  A clock's identity inside the crate is the TZID exactly as the wire spells
  it: a series clock is named by its `DTSTART` line's TZID, and an EXDATE
  under `Europe/Berlin` beside a master on a `W. Europe Standard Time`
  definition is converted through instants rather than read as the same wall
  clock. The bound handed to the consumer carries the canonical label when
  that label represents its clock.
  A patch binds each bound back to the clock its own stored line spells: a
  start to `DTSTART`'s TZID, an end to `DTEND`'s (to `DTSTART`'s when the end
  is a DURATION), when the patch's label is that line's canonical name. A patch
  naming the canonical label of the event's own clock is read as keeping that
  clock, because the projection hands out exactly that label and an Outlook
  user editing a meeting's time does not mean to change its zone; the bound
  is then written under the stored spelling, beside the VTIMEZONE of that name
  the body keeps, rather than as a `TZID=Europe/Berlin` nothing in the body
  defines. The consequence is that a patch cannot switch such a bound to the
  tz database's rules under the same label. Any other label is written as
  given (`a_patch_keeps_the_stored_tzid_spelling`), and when the body has no
  VTIMEZONE of that exact spelling the patch adds one at calendar level, before
  the first component (`define_written_zones`, RFC 5545 section 3.2.19). Only
  names on `DTSTART`, `DTEND`, `RDATE` and `EXDATE` lines the patch wrote and
  the written-bounds check kept count, so an attendee-only edit or an RSVP
  never touches the zone context. A name the tz database knows gets
  `vtimezone_component` covering every date any VEVENT of the resource spells
  under it (overrides' `RECURRENCE-ID`, recurrence lists, period and
  `DURATION` ends; once a start is on the zone, every date-valued line, since
  recurrence values are converted onto the series clock whatever their own
  TZID) from two days before the earliest to a hundred years past
  the latest and any `UNTIL` (plus the `DURATION` its last occurrence
  runs); inside that span it is the tz database, which an
  undefined name already resolved through, so every existing reference reads
  as before. That is checked: the resource is projected with and without the
  component, and any change to an id, bound or recurrence value is refused
  `ZONE_DEFINITION` (`a_new_zone_definition_covers_untouched_references`). An
  unknown name gets the bare component create writes, a compatibility choice
  that names the zone for a server resolving it itself without making the
  time portable; refusing it would let an event be created in a zone no bound
  could later be moved into. A VTIMEZONE the body already carries for the
  name, bare or not, is kept as it is
  (`a_patch_into_a_new_zone_defines_it`). A zoned bound carrying an
  attached instant must name it under the resource's definition: the later
  pass of a fold at that same wall clock is the repeated-hour case (written as
  a DURATION end, refused as a start), and any other disagreement is refused
  `ZONE_DEFINITION`.

  A patch that echoes the projected end unchanged over an
  unchanged start keeps the stored `DURATION` instead of materialising it as
  `DTEND`, so a nominal day keeps following DST in later occurrences
  (`an_echoed_end_keeps_the_stored_duration`); an explicit end change removes
  DURATION before emitting DTEND. An end whose instant is the later pass of a
  repeated hour (attached or explicit) has no DTEND under its TZID, since a
  repeated wall clock resolves to its earlier pass, so the writer (create
  and patch alike) emits it as an exact positive `DURATION` from the
  instant the written DTSTART resolves to; with a start whose instant is not
  known here (floating, unknown zone) it stays refused as a repeated hour
  (`a_second_pass_end_is_written_as_an_exact_duration`). Ordering is checked
  on the body written, as the server reads it (`check_written_bounds`, create
  and patch alike): each bound through the body's own VTIMEZONE of that exact
  TZID spelling when it carries one with observances (`ical/vtimezone.rs`
  evaluates discrete onsets and the yearly `BYMONTH` / `BYDAY` /
  `BYMONTHDAY` / `BYSETPOS` rules clients write), through the tz database
  when it carries none or a bare one and the zone is known, `Z` and a legacy
  numeric offset as their instants. Two instants, two dates, or two wall
  clocks under the same label (floating, or one TZID nobody defines) are
  compared; any other mix is refused as unordered. So a patch on a resource
  bifrost created refuses Oslo 02:45 -> 03:15 on the spring-forward day (the
  definition reads 02:45 as 03:45) and saves the reverse, while under a
  resource definition without that gap the first is a valid half hour
  (`a_patch_orders_by_the_resource_definition`). A definition with an
  observance form outside that set cannot order anything: a patch that
  writes a bound under it is refused `Unsupported` (`DataRepresentation`),
  and one that writes no bound is not checked. A bound written from an
  explicit instant under a TZID must read back as that instant through the
  body's definition (the writer encodes through that same definition, so
  this holds rather than catches a disagreement), and a
  second-pass `DURATION` must land on the asked instant from the start as
  read; otherwise the write is refused the same way. A timed `DTEND` naming
  the same time as `DTSTART` is not valid (RFC 5545 section 3.8.2.2), so such
  an end is written as no `DTEND` or `DURATION` at all, the zero-length form
  of section 3.6.1; it reads back with no end
  (`an_end_equal_to_the_start_is_written_as_zero_length`). A VEVENT holding a
  reminder relative to its end refuses that zero-length write, since such a
  reminder needs an end (section 3.6.6). A kept DURATION
  with no DTEND is not ordered against the stale projected end, only checked
  for shape (an hour DURATION under a DATE start is no valid end). A resource with no VEVENT
  (a VTODO or VJOURNAL sharing the collection) maps to
  `NotFound(Calendar)` for `event_get`/`event_update` - stamped with an
  acknowledged attempt, since it is read out of the server's answer, and scoped
  to the event like the other single-resource failures - and to *no* events in
  the listing lanes, never to a fabricated empty event.
  A bare CR inside a value is one logical line to caldata's reader and is kept
  in the value, so a text field projects with the `\r` in it and a preserved
  line holding one is spliced verbatim. `escape_text` writes a CR (alone or
  before an LF) as the `\n` line break; it used to delete a lone CR, merging the
  two halves it separated when a consumer echoed the projected text back.
  **The writers refuse what they cannot write; they never strip.** Every value
  the writers emit goes through one of three treatments. TEXT (SUMMARY,
  DESCRIPTION, LOCATION, UID, VTIMEZONE TZID) is escaped by `escape_text` behind
  `text_value`, which carries CR and LF as the `\n` line break and tab as is, and
  refuses any other ASCII control character (RFC 5545 s3.3.11 excludes CONTROLs
  from TEXT; NUL has no escape form). `create_to_ical` builds the VEVENT before
  the VTIMEZONE blocks, so a zone the parameter writers refuse is named by its
  parameter field ("start timezone") rather than by the VTIMEZONE TZID. Parameter
  values (CN, TZID) are RFC 6868 caret-encoded by `escape_param` behind
  `param_value`, which carries CR, LF and DQUOTE and refuses any other control
  character. A value type with no escape form - RECUR (`RRULE`), DATE-TIME
  (`DTSTART`, `DTEND`, `RDATE`, `EXDATE`, `RECURRENCE-ID`) and CAL-ADDRESS
  (organizer and attendee addresses) - goes through `plain_value`, which refuses
  an empty value and any ASCII control character. A refusal is a `WriteError`
  naming the field (`create_to_ical` returns it, `PatchError::Write` and
  `ReplyError::Write` carry it), mapped by `write_error` to a local
  `Request(Malformed)`; a create sends nothing, an update has read the resource
  but not written it. The value is not echoed into the message. Stripping was
  rejected because it writes something the caller did not ask for; before this a
  CR or LF in an `RRULE` injected arbitrary content lines into the stored
  resource. An empty TZID (`TZID=` projects as `Some("")`) is no zone and
  writes no parameter.

  **RDATE and EXDATE values** (`ical/recurrence_dates.rs`, over the value rules
  in bifrost-types `calendar::recurrence_dates`, which bifrost-google shares;
  this crate keeps only the caldata parameters and TZID lookup). The shared
  `EventRecurrence.rdate` / `exdate` are typed keys on the series clock (the
  VEVENT's `DTSTART` clock; see `reference/types.md`, "Recurrence date keys"),
  so the reader puts each value there: a value whose `TZID` is spelled as the
  `DTSTART` zone keeps its written wall clock without resolving the zone, so
  it reads even under a definition this crate cannot evaluate; a UTC value or
  one under another TZID goes through its instant (the resource's zone
  context) and the series zone's wall clock, accepted only when that wall
  clock names the instant back; a floating value is series-local; a `VALUE=DATE`
  value is a date; an RDATE `VALUE=PERIOD` keeps both ends, a nominal duration
  on another clock becoming its end; a comma-packed line yields one value per
  member. The writer emits one line per value on the clock `DTSTART` is written
  in (`TZID=` it, `Z` for a UTC start, bare for floating, `;VALUE=DATE:` /
  `;VALUE=PERIOD:`), rekeyed from the clock the start names when the two differ
  (a zoneless offset start written in UTC also writes its keys in UTC), and
  refuses as `WriteError` a key it cannot convert and a period that does not run
  forwards. A value the reader cannot put on the series clock - one that must be
  converted through a TZID nothing resolves, a value type the property
  does not allow, a malformed or empty member, the second pass of a fall-back
  hour, a period whose ends are unordered - is dropped with a warning and marks
  the recurrence `incomplete`, never guessed: read as floating it would name a
  different occurrence. Two keys naming one instant mark it `incomplete` too,
  and so does a date line whose `TZID` or `VALUE` is given two different
  values (`TZID=A;TZID=B`, `TZID=A,B`): its values are read under the first,
  but the line has no one meaning, as Google rules. The same value restated
  is not a conflict (`VALUE` compared case-insensitively, `TZID` exactly). On a `RECURRENCE-ID` such a conflict makes the key
  unreadable, which fails the resource as any unconvertible override key does.
  caldata exposes no parameter iterator, so the parameter list is read back
  from its own emitter (`param_list`).
  Because a recurrence replacement is built from the
  projection, a patch carrying `recurrence` over a target whose dates did not
  all read, whose date lines carry any parameter but one single-valued `TZID`
  and one single-valued `VALUE` (an `X-` parameter, a repeated `TZID`: the
  values still read, but the rewrite would strip it, and RFC 5545 tells a
  reader to ignore an unknown parameter, not a writer to delete it), or whose
  VEVENT carries more than one `RRULE` (the projection keeps the first) or
  any `EXRULE` (`holds_unmodelled_rule`), is
  refused as `UnrepresentableRecurrence` (`Unsupported`): a user who only
  changed the repeat rule must not see a cancelled meeting come back. An
  `EXRULE` is not among the lines the splice replaces, so a `Set` would
  silently inherit another client's exclusion rule and a `Clear` would leave
  it on a one-off meeting; deleting it instead would make it the one
  unmodelled schedule line a whole-schedule write drops while a second
  `RRULE` is refused, so both are refused alike. The
  check is against the body the writer fetched, and both write paths replace
  only that body: in place under its validator, and after a cross-calendar
  MOVE only when the destination reads back byte-identical to it.
  The input is checked too, before any I/O: a recurrence to write that is
  itself marked `incomplete` (copied from a partial read) is refused
  `Unsupported` (`DataRepresentation`, `refuse_partial_recurrence`) whatever
  the resource now holds. Replayed onto the same series after its dates were
  repaired, or onto another series, the resource guard would pass and the
  copy would delete the dates the read lost; Google and JMAP refuse the same
  write. No echo is inferred from equal projections, since two resources can
  project the same partial recurrence over different hidden dates. A caller
  changing the schedule sends a recurrence it built; one changing anything
  else leaves the recurrence out. `event_create` refuses a recurrence marked
  `incomplete` the same way before any I/O, even one with no rule and no
  dates (`reference/types.md`, "Recurrence on create"). The reader also marks
  the recurrence `incomplete` when the VEVENT carries a second `RRULE` or any
  `EXRULE`: the one rule shown is then not the series' schedule, so a copy of
  it is refused as write input rather than written as the series.
  Scalar patches splice around the stored lines and keep them. Those lines,
  the overrides and a rule `UNTIL` are values written for the master's
  `DTSTART`, so a start or all-day edit that moves it at all - to another
  clock or mode, or to another time on the same clock - is refused as
  `UnrepresentableRecurrence` while the resource keeps an override or an
  `EXRULE` (its `BYHOUR`, `BYDAY` or `UNTIL` can stop matching the meetings it
  excluded once the start moves; refused even where it still would), or keeps
  RDATE / EXDATE lines or an `RRULE` with `UNTIL` the patch does not replace
  (`master_unmoved`, `keeps_recurrence_values`, `keeps_rule_until`). A
  `09:00Z` exclusion names 11:00 once the series is on Oslo time, and names no
  meeting once the series moves to `10:00Z`, so the cancelled meeting comes
  back; an override could land on no key or another one, and a held id would
  select a different VEVENT; a `09:00Z` cutoff drops a moved last meeting.
  Shifting kept values by the move's delta was rejected as a guess: an
  Outlook user moving a series expects its exceptions to stay on the meetings
  they were made on, which only the caller can say, so the caller restates
  the recurrence with the move (the JMAP crate rules the same); a resource
  with override VEVENTs refuses a recurrence replacement as
  `RecurrenceOverride`, so such a series cannot be moved by a patch at all.
  `UNTIL` is checked because it is an inclusive cutoff written for the old
  start. A start that lands where it stood, the same wall clock on the same
  clock and mode at the same resolved instant however spelled, passes this
  guard (the bound checks still apply). The rule is deliberately coarse: a
  weekly series advanced by exactly a week, an RDATE that still adds its own
  meeting, or a bare-`Z` start restated under a named `Etc/UTC`, is refused
  too, since proving a kept value still does its job needs an expansion (or
  a zone equivalence) the writer does not do.
  A written rule (create, `Set` or `Rule`) that is proven not to generate the
  `DTSTART` the body will carry (`RecurrenceRule::admits_start`, judged on the
  wall clock that `DTSTART` is written in: `2026-06-01T00:30Z` under
  `TZID=America/New_York` is a Sunday) is refused as `Request(Malformed)`, as
  every provider refuses that pair: RFC 5545 leaves it undefined and an Outlook
  user asking for every Tuesday from a Monday start does not expect a Monday
  meeting. An `End` edit keeps the stored pattern and anchor and is not judged.
  After the kept-values guard, a start moved under a kept `RRULE` onto a date
  it does not select is refused `Request(Malformed)` naming `start`, unless
  the stored start was already off that pattern.
  A genuinely written zoneless offset start uses UTC when its rule is absent
  or `rule_survives_rekey` proves that the rule expands alike in UTC
  (`reference/types.md`). Otherwise the writer keeps the caller's fixed-offset
  clock so saving a copied series preserves its meeting times and weekdays.
  It uses a verified `Etc/GMT` name when the resource can use it at that
  offset. Fractional offsets and conflicting definitions use a resource-local
  `Bifrost-Fixed-N` name allocated around existing definitions and TZID
  references. The fixed zone has a single STANDARD observance with equal
  offsets. Recurrence keys use that zone. Read-back carries an `Etc/GMT`
  name; a bound under a zone the tz database does not know that the
  resource defines with one constant offset (`Bifrost-Fixed-N`, or another
  client's custom fixed zone) reads back as the zoneless offset time it means
  (`resource_local_offset`). The label means nothing outside its resource,
  so a copy created from the read-back fields would otherwise carry a bare
  definition no reader can place; an Outlook user copying the meeting
  expects it at the same times on the same days. A tz-database name the
  resource redefines with one constant offset reads back the same way unless
  the tz database keeps that offset from the bound onward: `Etc/GMT-1`
  redefined as `+0200`, or a single-offset `Europe/Oslo` block, reads as
  `+02:00` / `+01:00`. The label is an input to every reading of the event,
  so under `Europe/Oslo` a consumer expanding the rule, and a create copying
  it (which reads the name by the tz database), would put a January series'
  summer occurrences an hour from where the server puts them; an Outlook user
  expects the meetings at their scheduled times, so the exact offset wins
  over the name. "From the bound onward" keeps the label on a constant
  definition the tz database agrees with for everything the bound reaches,
  such as the finite table this crate writes for `Asia/Kolkata`. A
  changing-offset VTIMEZONE under a tz-database name can project an opaque
  CalDAV time-zone label containing the resource's observances. Keep that
  label on the bounds when copying through CalDAV `event_create`. The writer
  restores the original TZID and emits the validated observances beside the
  copy, so an Outlook user's copied meetings keep the source times even
  in weeks where its daylight rules differ from the tz database. DTSTART,
  DTEND and recurrence dates are encoded using that definition. CalDAV uses
  the same stored clock when a patch echoes the projected label. Its own
  finite transition tables that agree with the tz database over their
  generated coverage keep the ordinary IANA label. A range REPORT still
  defers to the server for TZID bounds.
  A patch judges echoes and kept-start recurrence against the stored
  `DTSTART` line, not this projection, so a same-instant UTC restatement is
  written rather than taken for an echo.
  A supplied local DATE-TIME `UNTIL` beside a timed start with a fixed TZID
  is converted to UTC on that clock, including when a save keeps the stored
  start. A DATE or a local leap-second cutoff is refused for that timed start.
  A kept cutoff still requires restating the recurrence when moving the
  start. An explicit `DTEND` retains its own clock and instant.
  An echo of the stored start keeps the stored `DTSTART` line
  verbatim (`start_is_echo`: a zoneless instant restated as the same instant
  without a zone, a zoned one with the same TZID, wall clock and instant, a
  start under a zone the resource resolves to one constant offset such as
  `Etc/GMT-1` by the zoneless spelling of the same wall clock and instant on
  that offset, since a caller that sent `00:30+01:00` and saves it untouched
  has not moved it, a floating time or date unchanged), so a legacy
  `DTSTART:20260601T003000+0100` echoed back stays as stored with its rule;
  an `is_all_day` naming the mode the event already has rewrites neither
  bound. A recurrence patch that does not
  rewrite `DTSTART` writes on the clock of the stored line it keeps: a legacy
  `DTSTART:20260601T003000+0100` keeps the rule on +01:00, where it is checked
  and expands as written, and its RDATE / EXDATE values are written as the
  UTC instants they name (no RFC 5545 spelling exists for a zoneless non-UTC
  offset; a reader matching by instant, as this crate's does, gets the same
  occurrences back).
  Whole-schedule edits use `EventPatch::recurrence_write`
  (`reference/types.md`). `RecurrenceEdit::Clear` removes the projected
  recurrence lines, subject to the override, dropped-date and
  unmodelled-rule refusals.
  A `RecurrenceEdit::Set` with no rule and no dates is treated as a no-op
  before checking whether a relocation needs a content write.

  `RecurrenceEdit::Rule` replaces or adds one RRULE, including its termination.
  `RecurrenceEdit::End` changes the stored RRULE's COUNT or UNTIL and preserves
  its property header and remaining rule parts. Both preserve raw RDATE and
  EXDATE lines, including parameters and unreadable values. An Outlook user
  editing the repeat pattern or cutoff expects existing additions and
  cancellations to survive. Both refuse a second RRULE, any EXRULE, or any
  override VEVENT as `Unsupported(DataRepresentation)`. End also requires
  an existing RRULE and refuses any supplied start or all-day field. Rule
  accepts those fields only when the resource has no stored recurrence dates.
  A new cutoff must match the written DTSTART clock and value type. A
  floating cutoff on a fixed TZID uses the existing UTC conversion. Other
  named clocks require a UTC cutoff. The update uses the existing conditional
  PUT and cross-calendar relocation checks for the fetched body.

  `RECURRENCE-ID` is read with its `TZID` and `VALUE` onto the master's clock
  (see the recurrence-qualified ids above) and never written by this writer: a
  create mints a fresh UID, so a supplied `recurrence_id` would name a slot of
  no series and the event is created standalone, and a recurrence replacement
  targets the master. An override's stored line is kept by the scalar splice.

  **Empty event times.** A provider projects an empty `start` for "did not
  say" and this crate's own projection does too (no `DTSTART`), and a
  consumer's read-modify-write echoes it back. No `DTEND` and no resolvable
  `DURATION` projects `CalendarEvent.end` as `None`, which a patch echoes as no
  end change; an empty end a caller passes explicitly means the same.
  An empty start is refused as malformed (`DTSTART:` is invalid and there is no
  honest reading of an event with no position); a patch that only flips
  `is_all_day` over a stored event with no DTSTART leaves it alone. An empty end
  has an honest meaning here, unlike Google, because RFC 5545 allows neither
  DTEND nor DURATION: on create it writes no DTEND (zero-length for a DATE-TIME
  start, one day for a DATE start), which reads back as no end, and
  it is not refused. On a patch it leaves the stored DTEND and DURATION untouched,
  since the empty value may stand for a DURATION the projection could not
  resolve and deleting it would destroy data. A patch cannot clear an end.
  Pinned by `an_empty_start_is_refused_on_create_and_patch`,
  `an_empty_end_on_create_writes_no_dtend` and
  `an_empty_end_on_a_patch_leaves_the_stored_end_untouched`; the value refusals
  by `create_refuses_line_breaks_in_unescapable_values`,
  `create_encodes_parameter_values_and_refuses_unencodable_ones`,
  `patch_refuses_line_breaks_in_unescapable_values`,
  `text_values_refuse_control_characters_and_still_escape_line_breaks` and, at the account,
  `unwritable_event_values_are_malformed_before_any_write`.

  Serialization-out (create/patch/RSVP) stays
  hand-rolled and verbatim-preserving: patches splice on *physical* lines,
  folding only newly emitted lines, so long preserved/unmodeled values
  round-trip byte for byte. The patch writer does not read the stored body by
  line rules of its own. `parse_vevents` records a `BlockSpan` per VEVENT - the
  caldata `LineReader` line numbers of its `END:VEVENT`, of each top-level
  property and of its first nested component, where new properties land - and `patch_to_ical` works from those spans over the
  same parse the projection ran, so a folded `END:VEVENT` or property name, a
  blank line inside a fold, a lowercase `RECURRENCE-ID`, a trimmed property name
  and a `RECURRENCE-ID` inside a nested component are read exactly as the projection read them.
  `splice_lines` groups logical lines with that same reader (a head plus every
  physical line up to the next head), emits untouched ones verbatim and folds
  only the replacements. The physical lines come from `physical_lines`, which
  splits exactly as caldata's `LineReader` does (on `\n` alone, dropping one
  `\r` before it; a bare `\r` is a break to neither, so a value holding one is a
  single logical line and a preserved `\r\r\n` ending keeps its first `\r`),
  and the pairing is VERIFIED, not assumed: every logical line rebuilt from the
  physical lines must equal what the reader produced, and the landing line must
  exist, else `splice_lines` returns `None` and the patch is refused as
  `NoSpliceableVevent` rather than spliced at a guessed line. Replacement matching is case-insensitive and
  limited to depth-zero VEVENT properties, so VALARM properties are
  preserved; new event properties are inserted before the first nested
  component. An event with no stored source body is REFUSED, never rebuilt
  from the model: a rebuild would silently drop alarms, time zones, overrides
  and every property the model does not carry, and PUT the result as a
  successful edit. `PatchError` classifies what stopped a patch:
  `RecurrenceOverride` (a recurrence replacement on a resource with override
  VEVENTs, an override being a VEVENT with a top-level `RECURRENCE-ID`) is
  `Unsupported`. The refusal still stands after the target selection above: the
  replacement would orphan the overrides when the target is the master, and
  rewrite an override's own `RECURRENCE-ID` when it is not.
  `UnrepresentableRecurrence` (a recurrence replacement on a target VEVENT
  whose RDATE / EXDATE values did not all project, or which carries several
  RRULEs, see above) is `Unsupported`
  too. `NoSpliceableVevent`
  (which also covers a body whose lines the splice cannot pair with the
  reader's) and `MissingSourceBody` are
  `Internal(InvariantViolated)` with no attempt, because an event projected
  from its own body always has both. Parameter values use
  RFC 6868 caret encoding on write and are decoded once by caldata on read.
  Projection and fixed-zone label reservation both use the tokenizer's
  decoded values. This preserves saved display names and lets literal caret
  sequences in a TZID match the resource's own VTIMEZONE. RFC 6868 defines no
  backslash escape, so a backslash is written and read verbatim in CN and TZID.
  The one legacy tolerance is `normalize_exchange_cn_param`: an unquoted `CN=Doe\, John`
  carrying a genuine `\,` / `\;` separator escape (which caldata would
  otherwise split at the comma) is resolved and re-encoded conformantly
  before tokenization. The CN read path is a pure RFC 6868 decode, which is
  what keeps a literal backslash from being eaten. The cost is that a
  display name that genuinely contains `\,` is read as Exchange's escaping;
  the two are indistinguishable on the wire.
- `capabilities.rs` - calendar-only `AccountCapabilities`. Mutation
  reassertion is `MutationReassertion::NONE`: the account has no mail bulk
  doors.

## Account behavior

Supported calendar primitives:

- `calendars_list` - `PROPFIND` depth 1 on the discovered calendar
  home, filtering `resourcetype` entries that contain `calendar`. A home
  that is itself a calendar collection is returned by that same depth-1
  parse (its own response carries `<calendar/>`), so a home enumerating
  zero calendar collections yields an EMPTY list rather than a fabricated
  placeholder calendar. This lets a consumer distinguish a genuinely empty
  backend (and reap stale calendars) from a real single calendar, and
  avoids a phantom home-calendar whose `events_in_range` REPORT a
  spec-correct server 404s.
  A CalDAV `CalendarId` IS the resolved collection href used by the account;
  `Calendar.id`, `Calendar.native_id`, event `calendar_id`, request routing,
  and `ErrorScope::Calendar` all carry that same collection URL identity.
  Single-resource failures use `ErrorScope::Event` with the event URL, including
  fetch/projection failures and dropped creates, so reconciliation names the
  resource to probe. The resource kind on a 403 / 404 follows what the request
  addressed: a request for one event resource (the event GET and PUT,
  conditional and unconditional DELETE, MOVE, and the no-VEVENT
  `not_found_error`) goes through `item_status_error` /
  `DavProtocol::item_resource` and names `ResourceKind::Event`. A collection
  request (PROPFIND, REPORT, sync-collection, multiget and inventory member
  failures, discovery, the schedule outbox POST) keeps `status_error` /
  `DavProtocol::resource` and names `ResourceKind::Calendar`. Collection
  requests are the only ones `should_fallback_discovery` sees. CardDAV names
  `ResourceKind::Contact` on both paths.
- `events_in_range` - `calendar-query` `REPORT` with a CalDAV
  `time-range` filter, followed by local overlap filtering as a defensive
  guard. The guard applies RFC 4791 s9.9's two overlap shapes: an event with
  duration overlaps a half-open `[start, end)` window when it starts before
  `end` and ends after `start`; an explicit zero-length timed instant
  overlaps when `start <= DTSTART < end`, so an instant sitting exactly on the
  window's start is IN the window. A VEVENT with neither `DTEND` nor
  `DURATION` is compared by the end RFC 5545 section 3.6.1 gives it - a timed
  one is the instant it starts, a DATE one its day - while its projected `end`
  stays `None`; a present but unusable end (an unresolvable DURATION) remains
  uncertain and is retained. Invalid time bounds fail locally
  before a REPORT is sent, and the encoder preserves legal one-sided ranges.
  **The window is the viewer's** (`EventRange::viewer_zone`,
  `reference/types.md`): a floating or date bound is the viewer's wall clock
  or start of day, and the query carries a `CALDAV:timezone` (RFC 4791
  section 7.3, after the filter) whose VTIMEZONE is the viewer's zone, so the
  server reads floating times and DATE values on the viewer's clock rather
  than UTC (section 9.9). The VTIMEZONE (`viewer_timezone_calendar`) holds
  the zone's whole transition history up to ten years past the window end, as
  discrete observances with RDATE lists: a recurring master whose DTEND
  crossed a transition years earlier fixes the exact duration its in-window
  occurrences inherit, so a definition clipped to the window could misjudge
  one. A master more than ten years after the window shaping an in-window
  occurrence (an RDATE before its own DTSTART) is the accepted residue. A
  pair of dates the viewer's zone skipped (Samoa's 2011-12-30) has no instant
  for a time-range, which RFC 4791 requires to be nonempty, so it goes to the
  listing fallback and the guard finds its all-day rows by label. All-day
  rows are matched by their date labels against the viewer's dates.
  Query REPORTs use `Depth: 1`; `calendar-multiget` REPORTs enumerate their
  hrefs in the body and use `Depth: 0`.

  **The filter runs on the server and the query asks for `getetag` ONLY.**
  Requesting `calendar-data` there is what made this lane O(collection) per
  page: the whole matching result set arrived on every page and all but
  `limit` of it was thrown away. The REPORT now answers with hrefs, those are
  sorted and sliced at the cursor watermark, and the `calendar-multiget`
  carries only the page. `QUERY_HREF_PROPS` is the prop skeleton both filtered
  lanes share.

  **A server that will not run the filter degrades rather than failing.**
  `bifrost_dav_core::filter_unsupported` decides: a `400`, a `501`, a `405`, or a
  `403`
  naming `supported-filter` / `supported-collation` / `valid-filter` /
  `supported-report` in its body. The `405` is the server refusing the REPORT
  method itself - the same answer one layer down, and the one that matters most
  for the cursor listing lane below, whose alternative would be failing a sync
  the unfiltered PROPFIND would have served. A bare `403` is deliberately NOT degraded (it
  is far more often a permission refusal, and swallowing it would replace a
  classified `NoPermission` with whatever the listing answered), and a `401`
  never is - a stale credential must reach the consumer as a reauthorize signal
  rather than as a quietly different query. The degrade lane is the depth-1
  PROPFIND: it lists the whole collection but still hydrates only the page.
  Both lanes then run through the same `hydrated_event_page`, and the local
  match is the AUTHORITY over the page either way - the server filter is a
  prefilter that may be generous, or (on the degrade lane) absent.

  Range and search results use a local WATERMARK cursor: when the page size
  truncates the page, `next_cursor` carries the RESOURCE HREF of the last
  member served, and an absent cursor is the start of the collection. The
  cursor is local and every continuation re-runs the remote request, so
  `bifrost_dav_core::sorted_candidate_hrefs` sorts (and dedups - the text
  lane's per-property REPORTs name a resource once per property it matched)
  by `DavHrefKey` before slicing. Equivalent host case, default-port and
  percent-encoded path spellings are one candidate. The slicer compares the
  watermark by that same key, so a spelling change between requests cannot
  repeat or skip a resource. One deterministic original href is retained for
  hydration and the cursor. An enterprise user expects one row per resource.
  DAV guarantees
  no ordering on a multistatus; slicing raw response order let an unchanged
  result set come back permuted between pages, skipping the events the
  permutation moved behind the cursor and serving twice the ones it moved
  past. The watermark also holds exactly-once under a concurrent insert,
  which an integer offset did not: an event filed BEFORE the watermark
  between two pages cannot displace the unserved remainder, and one filed
  after it is served on a later page. An empty payload is a corrupt cursor,
  refused rather than read as a silent restart from the first member.

  The cursor is BOUND to its walk: `bifrost_dav_core::encode_watermark_cursor`
  writes a versioned payload carrying a `walk_criteria` digest (SHA-256 over
  the operation and the walk's inputs) beside the href, and a continuation
  under other criteria, an unversioned cursor or bytes this crate never minted
  are refused with `AccountError::invalid_page_cursor`, the restart-paging
  signal. A range binds the resolved calendar URL, the planned window's
  instants and dates, the viewer zone and the rendered `CALDAV:timezone`
  (`range_walk`: rendered once, so the bytes sent are the bytes bound; a
  skipped-date plan binds no timezone). A search binds the calendar, the query
  as sent and `include_cancelled`. The lane and the page size are not bound,
  so a mid-walk degrade from REPORT to listing keeps the cursor. Without the
  binding a cursor reused under another week or viewer zone continued a
  different walk from a foreign href and skipped whatever sorted before it; an
  Outlook user flipping weeks expects the view to reload, never to miss
  events. A tzdb or renderer change between pages also restarts paging, which
  is the accepted cost.

  Every digest also binds the OWNING ACCOUNT: the absolute
  `current-user-principal` URL discovery resolved at open
  (`CalDavAccount::page_owner`, hashed as the first part; the codec tag is
  `dav-page-2:`, and a `dav-page-1:` cursor is refused as retired). Two
  principals can share an absolute collection URL and be shown different
  members, so a cursor carried to another account would skip hrefs; a user
  whose saved page belongs to another login expects the list to reload. The
  principal, not the engine `AccountId`, is the identity: a label reused for
  another login refuses, two labels on one login share, and a principal that
  changes across reopen restarts paging. This assumes the discovery principal
  is the identity the collections are served to, which holds because one
  `DavDispatch` and one credential serve both, and a credential serves one
  principal for its lifetime (the `TokenSource` contract). A
  `limit` of zero is an exhausted page - no items and no continuation -
  rather than an empty page that names its own watermark again and loops a
  cursor-following consumer forever. Event search answers a zero `limit`
  after the cursor checks and before any request, so that page carries no
  `estimated_total` and no discovery failures: nothing was searched (the
  cross-provider rule in `reference/types.md`, "Paginated results").

  **An OMITTED `limit` means `EVENT_PAGE_SIZE` (250) candidate resources, on both
  paging lanes.** `events_in_range` and `event_search` map `limit: None` to that
  constant, matching the CardDAV twin's `CONTACT_PAGE_SIZE`; the page carries a
  `next_cursor` whenever more candidates remain, so a consumer that omits the
  field still walks the collection a page at a time. The bound exists because an
  unbounded default would issue O(collection / `MULTIGET_BATCH_SIZE`) REPORTs and
  materialize the whole collection's projected events in memory. The page counts
  RESOURCES, and a recurring resource expands into an event per override, so a
  page can still carry more than 250 items. An EXPLICIT `limit` is honoured as
  given, however large (`usize::MAX` reaches
  `bifrost_dav_core::slice_after_watermark` and truncates nothing), and
  continuation rides `page_cursor`.

  `event_search` honours `EventSearchRequest::include_cancelled`. When it is
  `false` (the default) events whose status is `Cancelled` are dropped by a
  client-side filter on the local match, which is the authority over the page:
  the server-side text match is only an advisory prefilter, and a server that
  refuses the filter degrades the search to an unfiltered listing where a
  server-side status filter would be lost anyway. `estimated_total` stays the
  number of candidate resources the server named, an upper bound that the text
  match and this filter can only lower. A missing `STATUS` projects as
  `Confirmed`, following universal practice (RFC 5545 defines no default);
  `Unknown` means only an unrecognized value. IMAP-shaped accounts delegate
  `event_search` here unchanged, so they inherit all of this.

  **The key is the href, never the event id, and that is load-bearing.** The
  recurrence-qualified `EventId` (`{uri}#{recurrence key}`) survives on the
  ITEMS - a time-range filter matches a recurring master whose instances fall
  in the window, `events_from_ical` still projects every VEVENT, and the local
  overlap guard still decides which instances are in range - but the cursor
  cannot key on it. The filtered lane slices before hydration and only knows
  hrefs, so keying the cursor on the event id would make a lane and its degrade
  disagree about what "already served" means: a server that started refusing
  the filter mid-walk would re-serve or skip the override instances of the
  boundary resource. The consequences are that the page size counts RESOURCES,
  so a page may carry more items than `limit` when its members expand into
  overrides and fewer when the local match rejects some, and that
  `estimated_total` is the number of candidate resources the server named -
  an upper bound on the items, not a count of them. A short or empty page that
  still carries a cursor is normal.
  `EventRange::new(calendar_id, start, end, viewer_zone)` constructs an
  unlimited first window. A window bound under a zone the tz database knows
  is resolved once, the range is planned once (`EventRange::window`), and the
  same window feeds the server filter and the local guard; the wire's
  whole-second end rounds up.
  The local guard is `RangeWindow::admits`, shared with JMAP, run over each
  resource's projected events together (`select_range_resource`): a resource
  is kept whole, a recurring master with every override VEVENT it holds, when
  any of them is admitted, and dropped whole otherwise. Filtering an override
  that moved out of the window while keeping its master would let a consumer's
  expansion put the meeting back at its original slot. Which instants the
  guard reads depends on the lane. On the REPORT lane it reads only explicit
  offsets, never the instants attached to TZID wall clocks: a server resolving
  a known name by its own rules can disagree with the resource's definition,
  and a meeting it matched is not dropped on that disagreement. On the listing
  fallback there is no server match to defer to, and ignoring them let every
  non-recurring zoned meeting in the collection into every window, so the
  attached instants are used: the resource's own evaluated definition, or the
  tz database through the Windows alias table (a best effort that can disagree
  with a server's own Windows mapping in a narrow window); an unevaluable
  definition attaches none and is retained. Both lanes compare nonrecurring
  intervals and all-day date labels, with the RFC 5545 implied end above
  (`fill_implied_ends`), retaining recurring masters (RRULE or RDATE),
  floating times, unresolved zoned times and unknown ends for the provider's
  decision (`an_event_without_an_end_is_judged_by_the_end_rfc_5545_implies`).
  UNTIL bounds occurrence starts, not ends, and explicit dates can extend a
  series. Without recurrence expansion a listing fallback can include extra
  candidates; discarding a matching meeting would be worse for a calendar user.
  Per-resource failures are not swallowed - the failed
  hrefs surface on `Page::failed_ids` so a consumer can tell a transient
  failure apart from a real remote deletion. Two kinds land there and they
  are equivalent to the consumer: a resource the server refused inside the
  207 (non-2xx propstat, or 2xx with no `calendar-data`), and one that
  fetched 200 but would not tokenize. `parse_multiget_report` returns
  `CalDavMultigetReport { events, failed, missing_data }` and reserves `Err`
  for a malformed document, so a single bad propstat can no longer abort the
  whole pull. `event_search` reports the same way, deduped across its four
  per-property REPORTs.

  Ids appear in exactly one lane. `one_outcome_per_id` drops from the failure
  lane anything that materialized in some leg, because the per-property
  REPORTs can disagree about the same resource and a consumer that saw it in
  both would count it twice and treat a displayable event as lost.

  Multiget is chunked and search runs one REPORT per property, so each REPORT
  is classified independently. A query leg that reports the filter unsupported
  degrades the WHOLE lane to the listing rather than the one property:
  answering out of the three properties a server happened to accept would
  narrow the search with no signal to the consumer. The shared
  `DavCollectionClient<D>::fetch` folds transport, HTTP, parse and complete-207
  failures into one `degraded` lane. Parsing is inside the leg result, so a
  malformed later body cannot discard earlier observations. A wholly failed
  later leg keeps earlier events, and the worst recovery class
  encountered rides `MultigetFetch::degraded` into `Page::skipped_scopes` as
  an `ErrorScope::Calendar` entry - `failed_ids` carries ids with no
  classification, so folding a 401 into it would keep the data and destroy
  the reauthorize signal. A refusal with nothing usable anywhere is still an
  `Err`. That funnel governs the MULTIGET legs, which every lane now spends on
  its page, so `events_in_range` can carry a skipped scope too - it did not
  while its single REPORT both filtered and hydrated.

  The CANDIDATE leg is classified through the SAME ladder. Its 207 is read by
  the listing parser, whose failure lane carries a `FailedResource` (href plus
  the member status) rather than a bare href, so `CalDavEventListing::classify`
  runs `bifrost_dav_core::classify_207` exactly as the multiget report does: a
  207 in which every response failed, for a reason other than 404/410, is an
  `Err` with that status's recovery class, not an empty candidate set. The
  member status comes from `ResponseParts::failed_member`, which reads
  `member_status_code` - a response-level code wins, and below it only a
  response whose every propstat failed reports a failed code, chosen by the
  two-rung ladder described under "The 207 parser, collapsed": the first
  refusal that is not a 404/410, and document order only among the
  missing-property answers. Document order alone let a `404` propstat written
  ahead of a `403` one report a wholly refused collection as a benign missing
  resource, so the 207 classified `Usable` with no entries and the diff
  destroyed everything in it. The
  depth-1 listing and the snapshot poll go through the same `ResourceListing::failure`
  funnel and inherit the classification. A listing with any committed entry
  never reaches it, so a member refused beside members that answered stays a
  per-id failure on `Page::failed_ids` and the page is served; only a wholly
  refused 207 becomes an error. Pinned by
  `an_all_refused_query_207_classifies_rather_than_serving_an_empty_page` and
  `a_partly_refused_query_207_still_serves_the_page` on both sides.

  Properties are collected propstat-scoped and promoted to the response
  only by `commit_propstat`, and only from a 2xx propstat. That is what
  makes a multi-propstat response order-independent: `calendar-data`
  inside a refused block is never adopted, and a trailing non-2xx block
  for an unrelated property never retracts data a successful block
  supplied.

  The body is classified, not merely parsed. Per RFC 4918 s13 a 207 may
  describe success, partial success, or complete failure, so
  `CalDavMultigetReport::classify` returns `CompleteFailure` when no
  resource yielded usable data and at least one resource carries an actual
  non-404/410 DAV failure (a resource deleted between listing and multiget
  is the benign per-resource case). A 2xx response that omits
  `calendar-data` remains an absent-data `failed_ids` outcome but is not a
  server failure. `MultigetReport::failure` routes a complete failure through
  `status_error`, so an all-401 body reauthorizes and an all-503 body
  retries instead of returning an empty page that a consumer would
  record as a completed walk - which would drop those resources
  permanently.
- `event_get` - direct `GET` of the event resource. Calendar id and calendar
  provenance are derived from the resource URL rather than stamped with the
  account's default calendar.
- `event_create` - creates a VEVENT resource with a UUID-backed
  `.ics` path using `PUT`, including STATUS from shared lifecycle status,
  TRANSP from shared availability, CLASS from shared visibility when
  present, ORGANIZER from the shared organizer field, and VTIMEZONE
  components for TZID-bearing start/end times. Each generated VTIMEZONE
  (`vtimezone_component`, the builder the range query's `CALDAV:timezone`
  uses too) carries the zone's real transitions from jiff's bundled tzdb, so
  a server that trusts the supplied component reads every occurrence of a
  series on the offset its date has (an Oslo weekly 09:00 stays 09:00 across
  DST, as an Outlook user expects). Coverage: from two days before the
  earliest date the event writes (start, end, RDATE / EXDATE values and
  period ends; the margin puts a gap or fold transition at that date inside)
  to two days after the latest of those and the rule's `UNTIL`, and at least
  ten years past the start, since a patch keeps the component a later drag
  or "make it weekly" edit relies on; a rule with `COUNT` or no end reaches a
  hundred years past the start. Past the coverage a server trusting the
  component reads the last offset in it: the accepted residue, since jiff
  gives transitions, not a recurring observance rule. Blocks are discrete
  onsets grouped by offset pair and the tzdb's DST flag, offsets carry
  seconds when they have them, and the component keeps the TZID the DTSTART
  spells (a Windows name resolves through the alias table). An unknown zone
  emits the bare VTIMEZONE with no observance: asserting an offset for it
  would invent one. A CalDAV copy label supplies the source observances
  described above. The written-body check orders a pair with a resolved TZID
  by instant (Oslo 02:45
  -> 03:15 on the spring-forward day is refused, since the server reads 02:45
  as 03:45), and under an unknown TZID by the wall clocks it emits.
  A TZID-bearing time whose value is an explicit instant (`...Z` or a numeric
  offset alike) renders as that instant's wall clock in the named zone,
  projected through the written definition: the value's own clock under the
  zone label would move the
  meeting by the difference between the two offsets. A repeated wall clock
  resolves to its earlier instant (RFC 5545 section 3.3.5), so an instant in
  the second pass of a fall-back hour is refused as `Unsupported`
  (`DataRepresentation`), for DTSTART and DTEND alike, rather than rewritten in
  UTC, which would drop the zone the series recurs in. An unknown zone keeps
  the value's own wall clock (for `Z`, the UTC one), as the JMAP writer does:
  a compatibility choice, not instant-preserving, since a server resolving the
  name through a definition of its own reads that clock in its offset.
  The UID is the bare UUID, with `.ics` only in the resource path. CardDAV
  uses the same separation for new contacts; existing contact UIDs retain
  their original spelling so edits and moves preserve identity for peers.
- `event_update` - fetches the current resource to preserve its content and
  applies `EventPatch`. `expected_version: Some(ServerVersion::ETag(...))`
  sends the caller's strong validator as `If-Match`, accepting the unquoted
  strong ETags returned by DAV reads. A stale validator produces
  `ConcurrencyConflict`. Weak validators and other token kinds are refused
  as `Unsupported`; they never degrade to unconditional writes. With no caller
  version the existing fresh-read strong ETag guard is retained. With a caller
  version the fresh read supplies content only.
  Versioned relocations are refused before I/O because the MOVE fallback
  cannot preserve the guard across its multiple writes. Capabilities advertise
  `MutationConcurrency::ExpectedVersion` for this update door and
  `event_delete_if_version`. The conditional delete door validates a strong
  caller ETag before I/O, sends `If-Match` without fetching a replacement, and
  maps 412 to `ConcurrencyConflict`. It reports a missing resource as an error;
  ordinary deletes and conditional deletes with no version retain the existing
  already-gone success policy.

  **A cross-calendar move is PERFORMED.** A `calendar_id` differing from the
  event's own collection (derived by `event_calendar_url`) relocates the
  resource; a patch that RESTATES the event's current calendar is not a move and
  takes the ordinary GET-plus-PUT path. "Differing" is decided by
  `bifrost_dav_core::same_dav_url`, which normalizes percent-encoding, host case
  and a redundant default port before comparing path segments as bytes.
  Distinct invalid UTF-8 octets stay distinct, while a percent-encoded valid
  UTF-8 spelling matches its literal spelling. Previously, a byte comparison
  after a slash trim read a restated id in a different
  spelling as a relocation and issued a MOVE onto the collection the resource
  already lives in, which `Overwrite: F` then refused with a spurious 412. The assertion here has been inverted
  twice - the request originally returned `Ok(())` having moved nothing, was
  then refused outright as better than a silent drop, and is now carried out -
  so `event_update_moves_across_calendars_and_updates_in_place_otherwise` pins
  both halves.

  WebDAV `MOVE` is the atomic form and is tried first, with the resource's own
  file name at the destination and `Overwrite: F`, so a collision refuses rather
  than destroying a stranger's resource. `Destination` is credential-gated
  against the same admitted-origin set as the source, so a consumer-supplied
    `CalendarId` cannot steer a write anywhere the gate would refuse. A redirect of
  the SOURCE rebases `Destination` onto the same hop, inside the credential gate
  and re-checked against `is_trusted_url` after the rebase: the destination is
  made relative to the pre-hop URL and joined onto the post-hop one, so a
  cross-collection move stays cross-collection in the new namespace, and a
  destination on a different origin than the source is left verbatim, and the
  rebased destination is what the rest of the relocation addresses. A 405 or
  501 permits fallback when every earlier attempt is known to have refused.
  A direct 412 (destination occupied, or the source no longer
  matching the MOVE's `If-Match`; the answer does not say which, and both are
  `ConcurrencyConflict`) and 502 (destination refused) stay real errors. A
  207 Multi-Status (RFC 4918 section 9.9.4) is read by each member's
  response-level `<status>` only, never a propstat's. A member must be a
  direct child of the root with an href and exactly one response-level status;
  any member that is not voids every verdict in the body. A well-shaped member
  with a readable 300-599 status is that member's refusal, classified by its
  own status, not a committed move, even before a malformed tail - unless an
  earlier redirect hop may have committed, in which case the refusal speaks for
  the last hop only. The 207 moves only when the whole document parses, ends
  at its root, names at least one member, and every member's status is 200,
  201 or 204; the href is required but not matched against source or
  destination. Anything else (truncated or malformed XML, no member, an
  unreadable, duplicated, 1xx or non-completion status such as 202, a nested
  response) is an unknown outcome: `Protocol(PartialResponse)` with an
  acknowledged attempt and the idempotency override set to false, so it derives
  `Reconcile(CheckTarget)` like a MOVE dropped mid-flight. The error's
  `ErrorScope::Event` (CalDAV) or `ErrorScope::Contact` (CardDAV) names the
  recorded `Destination` of a hop that may have committed. When several
  distinct destinations are possible, the uncertain MOVE's partial-commit
  record lists them as typed destination targets. A final success still
  requires reconciliation when an earlier hop may have written to a
  different destination. A final refusal excludes that hop's destination
  unless another hop also used it. Read back the candidates because an empty
  source can also mean another client deleted the item.

  **A move with edits never overwrites a concurrent edit.** The edits were
  built from the fetched body, so they may only replace that exact body. The
  MOVE carries `If-Match` on the fetch's strong validator, an early refusal
  before anything moves on servers that evaluate it (RFC 4918 applies it to the
  source). After the MOVE the destination is read back, and the edits are
  written only when that body is byte-identical to the fetched one, with
  `If-Match` on the read-back's own validator at the URL that served it; a
  weak or absent validator there keeps `If-Match: *`, the accepted loss of every
  weak-validator update. Byte identity rather than validator equality: two URLs
  may number their revisions independently, so equal tags at source and
  destination prove nothing. A differing body is refused as
  `ConcurrencyConflict` carrying the committed Moved step: the event moved, the
  edits were not saved, and a refresh shows the other client's change. That
  also keeps the recurrence-replacement guard sound, since it inspected the
  body that is replaced. A failed read-back keeps its own classification, so an
  in-flight drop of that GET reports the Updated primary as uncertain although
  no PUT was sent: conservative, never in the unsafe direction. A server that
  serves a moved resource with different bytes than the source did fails every
  move with edits this way, which is the loud direction.

  A server without MOVE falls back to PUT-to-new then DELETE-from-old. That
  order is the recoverable one: a failed copy leaves the event exactly where it
  was, while a failed delete leaves it readable in two places. A move-only
  patch copies the body as fetched, not a re-serialisation. An uncertain copy
  puts the effective PUT destination in the error scope and records any other
  candidates from the redirect chain. This includes a successful final PUT
  when an earlier hop may have written to a different destination. Cleanup
  waits so the user can check whether a second copy exists. After a confirmed
  copy, the source is read again: already gone is the cleanup's end state; a body
  other than the one copied (edited or replaced since the fetch) is kept and
  reported as `ConcurrencyConflict` with the committed Copied step, since
  deleting it would destroy the other client's change while the copy made the
  move look done; a matching body is deleted with `If-Match` on that read's
  strong validator, unconditionally when it is weak or absent (the window
  between that read and the delete stays open on such servers). A copy that
  someone deletes at the destination before the guarded source delete can still
  leave neither copy: the property of any non-atomic copy-then-delete. The
  delete-leg failure keeps its leaf classification and carries a committed
  Copied step.
  The relocation helper returns typed progress; event_update attaches once,
  with source/destination targets and a Repeatable Deleted primary. A MOVE
  followed by a failed PUT similarly records a Blocking Moved effect and
  Repeatable Updated primary scoped to the destination. Retryable leaves
  project to PartialCommit reconciliation with CheckTarget and ObserveOnly;
  terminal and auth/permission leaves retain their classes and the record.

  A move-only patch is ONE request beyond the fetch, an unconditional MOVE (a
  move that carries someone else's concurrent edit along still does exactly
  what the user asked) - no content changed, so no write is issued and no partial-failure verdict can attach to a leg that was
  never needed. Whether content changed is decided by zeroing `calendar_id` on
  the patch and comparing against `EventPatch::default()`, not by comparing
  serialized bytes: the writers re-emit, so a byte comparison reads a move-only
  patch as a content change. Deriving it from the patch also means a field added
  to `EventPatch` is covered automatically.

  `event_update` returns `EventUpdated` with the resource URL where the write
  landed. For a move this is the URL reported by the relocation helper. An
  Outlook user who moves a meeting can keep working with it immediately. An
  in-place occurrence edit keeps its recurrence key on the returned URL.

  Weak ETags retain their `W/` marker for
  snapshot comparison but deliberately make the PUT unconditional because
  If-Match requires strong comparison (RFC 7232), so a weak validator has
  no conforming conditional form. Against a server that only ever emits
  weak ETags this means `event_update` has no lost-update protection at
  all; no better option exists inside HTTP, and a consumer that needs the
  guarantee needs an application-level revision check. When the current resource carried raw
  iCalendar data, updates rewrite each VEVENT property the patch carries -
  summary, description, location, start/end, status, transparency
  (TRANSP), class (CLASS), recurrence, and attendees - while preserving
  untouched properties such as organizer. A `visibility` patch that
  resolves to `Default` strips any existing CLASS rather than writing one,
  matching the create path. Non-VEVENT components such as
  VTIMEZONE are preserved on raw-backed updates. Multi-VEVENT recurrence
  override components are preserved for scalar patches, but recurrence
  replacement is rejected as `Unsupported` for resources with override VEVENTs
  because the shared recurrence model cannot rewrite those instances
  losslessly, and for a target whose RDATE / EXDATE values did not all
  project, because the replacement would delete them.
- `event_delete` - deletes the DAV resource. A target already gone (404 /
  410) is a success, and the DELETE replays after a mid-flight drop; see
  "DELETE is replayable" below.
- `event_rsvp` - uses an email-like Basic username, or a mailto address
  discovered from the principal's `calendar-user-address-set`, to rewrite
  the matching attendee's participation status. When the principal
  exposes `schedule-outbox-URL`, RSVP first posts an iTIP `METHOD:REPLY`
  (with `PRODID`, `UID`, any nonzero `SEQUENCE`, `DTSTAMP`, `ORGANIZER` and
  the answering `ATTENDEE`, and no `DTSTART`, `DTEND` or `DURATION`: RFC 5546
  section 3.2.3 makes them optional and any included must match the request,
  so the reply restates none of the schedule and needs no VTIMEZONE)
  to that outbox - with the RFC 6638 `Originator` (the replying user's
  calendar address) and `Recipient` (the organizer's address) headers,
  each normalized to a `mailto:` URI when bare - and then applies the same
  raw-preserving replacement path to the local resource. Accounts without
  an identifiable attendee, organizer, or schedule outbox return
  `Unsupported`. The advertised `pim_methods.event_rsvp` flag is
  discovery-derived, not assumed: both the capability and method gate use
  `scheduling_available`, treating blank values as absent. It requires BOTH a
  `CALDAV:schedule-outbox-URL` on the current-user-principal AND a
  calendar-user-address for this user (from
  `CALDAV:calendar-user-address-set`, or configured explicitly). A plain
  RFC 4791 store that advertises neither reports `event_rsvp = false`, so
  a consumer's capability gate rejects the call up front instead of the
  iTIP POST failing on the wire. The address-set is treated as a set:
  discovery examines every href and uses the first case-insensitive
  `mailto:` URI.
  The outbox POST and local-resource PUT remain two server operations. Every
  failure after the POST succeeds records a committed Blocking Submitted
  effect scoped to the event. The PUT primary is Repeatable Updated; local
  patch/encoding failures are effectless. Leaf evidence is never replaced by
  the POST's acknowledgement. A local refusal stays terminal with its record;
  a retryable PUT projects PartialCommit with CheckTarget, DedupeByClientId and
  ObserveOnly, preserving the PUT timing. The flow remains non-atomic.
- `event_search` / `event_autocomplete` - non-empty searches issue
  CalDAV text-match `calendar-query` `REPORT`s over VEVENT summary,
  description, location, and attendee, asking for `getetag` only. The union of
  the four legs is a PREFILTER over candidate hrefs; `event_matches` over the
  hydrated page is the authority on what the page finally carries. The two
  are not the same predicate - the local match reads PROJECTED fields and
  folds case with Rust's full Unicode rules, where `i;unicode-casemap` sees
  four raw properties - and the decision is to keep the server side wide and
  narrow locally, because the reverse direction drops matches silently.

  Empty search lists the collection to preserve match-all behavior, and a
  server that refuses the text filter degrades to the same listing. All three
  sources - the time-range query, the text query, and the depth-1 listing -
  produce the same `HrefQuery` and run through the same `hydrated_event_page`,
  which is what keeps one cursor valid across a mid-walk degrade. Paging a
  large calendar therefore never costs a hydration of anything but the page.
  `Page::estimated_total` is the candidate count, and `failed_ids` carries
  both legs - the candidate leg's refused hrefs (collection-wide, and
  re-observed on every page per the `Page::failed_ids` contract) and the ones
  this page's own multiget lost. A watermark past every href is an empty final
  page that spends no multiget at all.

Cursor support is calendar-event only. `discover_cursor_scopes` returns one
`CursorScope::FolderType { folder: FolderId(collection_href), ty: ObjectType::CalendarEvent }` per discovered calendar, and
NOTHING when the calendar home holds no collections - the collection walk
already returns the home itself when the home is a calendar, so an empty walk
is an empty backend and fabricating a home scope would point every cursor and
inventory request at a 404. Discovery uses cached collection URLs and sends no
request, so its `bytes_in` is zero.

`discover_topology` reports one namespace in the `caldav` family with
key `configured`, scoped to the engine account. That binding identifies the
configured CalDAV lane across opens, independent of the resolved home URL.
The provider declares the family authoritative because it knows its configured
lane. An enumerated empty home is complete. Refused resource types and
unusable collection hrefs leave the namespace incomplete while still listing
known collection scopes under their absolute DAV hrefs. Additional advertised homes outside the selected
home leave the lane incomplete.

A live poll certifies a checkpoint-bearing `CaughtUp` after a successful,
untruncated sync REPORT with a usable token, including a quiet response.
Tokenless polling certifies a complete href listing. Refusals, missing
tokens in a sync REPORT, and an unfinished truncation drain yield no
frontier. The certificate covers continuation from the installed cursor.
Consumer rebaseline enumerates the installed cursor's collection URL, including
for legacy type scopes. One complete listing supplies the full-scope inventory
and the href/etag baseline for the replacement change cursor. The inventory
page carries no checkpoint. Only complete `Done` hands back the replacement
cursor, so the next live poll can report a deletion of an href first seen
during repair. A member refusal terminates the repair. CalDAV requires a
VEVENT-filtered listing. When the collection provides a sync token, reads
before and after the listing must agree so continuation from the earlier
token covers all repair sightings. A refused filter or moving token
terminates the attempt. Without a token, the replacement starts in snapshot
diff mode.

`establish_initial_cursor` reads the
collection `sync-token` with a depth-0 PROPFIND and builds a hybrid cursor from
that token and a sorted href/etag snapshot. Inventory and tokenless polling use
the same collection-scoped read; they do not rediscover the token from a home
listing.

**Establishment seeds** (`bifrost_dav_core::establish_seeds`, shared with
CardDAV). The engine establishes scopes one at a time, in attach and under the
reopen lock in a reattach, so an account with many calendars paid one snapshot
after another on every cold attach or replacement. Once a second distinct
calendar asks for an establishment within 60 s of open (once per opened
account), the account starts the next calendars' establishment snapshots in
discovery order, at most four unclaimed at once, each claim starting one more.
A seed is the same snapshot the direct path builds (same partial-member and
token-withholding rules), taken once, and only while its read started at most
60 s ago; a failed or expired seed falls back to a direct fetch. A calendar
whose `changes_stream` has started polling on this account is never served a
seed, so a restart after an expired token always establishes fresh. `close`
stops all seed work and a claim that loses to it sends nothing. A single
scope's restart, or a retry of the same calendar, never speculates. The
trade: when two calendars establish fresh beside many with stored cursors, up
to four of those are listed for nothing. Choice settled by the enterprise
yardstick: reconnecting an account with dozens of shared calendars should not
take one round trip per calendar before the user's calendars resume, and a
routine token expiry must not list the whole account. Pinned by
`a_burst_of_calendar_establishments_overlaps_their_snapshots` and the
`establish_seeds` unit tests.

`changes_stream` uses WebDAV `sync-collection` when the cursor carries a
sync token, issuing the REPORT with `Depth: 0` as required by RFC 6578,
and applies returned href/etag/status entries to the snapshot
(deleting only on explicit per-entry `404`/`410`), and emits
created/updated/destroyed event changes. Each report builds a hash index of
normalized resource keys once from the snapshot, then maintains it as members
are inserted or removed. Exact href spellings take priority; equivalent URL
spellings reuse the first sorted existing native id without rewriting published
ids. New hrefs therefore require a hash lookup instead of a snapshot-wide URL
comparison scan. Keys follow `same_dav_url`, including segment-wise percent
decoding to raw bytes, host case, default ports, query identity and
trailing-slash handling.
The sorted snapshot still incurs vector shifts on insertion and removal.
A per-member status that is neither
2xx nor `404`/`410` is the server declining to report on that member (403, 507,
503): the prior entry is PRESERVED untouched rather than upserted, because an
upsert records an etag-less entry and emits a change for a resource nobody
observed - and the etag-less entry then makes the next poll report an update as
well. The member status itself comes from
`ResponseParts::member_status_code`: a response-level status wins (RFC 6578
reports a removed member as a response carrying its own `404`/`410` and no
propstat); below that, any successful propstat makes the member successful,
and only a response whose every propstat failed reports a failed code - the
first refusal that is not a 404/410, falling back to document order when every
refusal was a missing-property answer.
A propstat `404` is a per-PROPERTY miss that servers answer for any requested
property they lack, beside the `200` propstat carrying the etag; reading it as
the member status destroyed a live resource.
The collection's OWN response is removed before the entries reach the snapshot.
The REPORT requests only `getetag`, so nothing but the href distinguishes it
from a member, and left in place it becomes a snapshot entry for the collection
plus a phantom `Created`. Its status is also the RFC 6578 s3.6 truncation
marker: a `507` there says the server returned only part of the change set and
the accompanying sync-token records that partial progress. That token is a
valid continuation point: stopping after the partial response leaves the
remaining changes for the next poll. `changes_stream` drains a truncated result
to reduce that latency, re-issuing the REPORT with each returned token until
one comes back untruncated, bounded by `SYNC_TRUNCATION_ROUNDS` and stopped
early if a server claims truncation while handing back the same token. A round
cap or repeated token keeps the last valid token, so the next poll can continue.
Calendars without a sync token fall back to polling snapshot diffs. The
PROPFIND-snapshot diff (not the sync-token path) is hardened against
destroy-everything failure modes: an
empty multistatus against a populated prior snapshot suppresses the
mass-delete, and any href in `current.failed_hrefs` is preserved rather
than destroyed. The diff and failed-href guard index temporary `DavHrefKey`
equivalence keys, retaining the existing native href when a listing changes
only its URL spelling. These keys never replace ids in cursors, hydration or
inventory. The checkpoint preserves the prior entries and etags for
both no-observation shapes while retaining the prior collection token.
The shared snapshot helper returns an `Observation`; only complete observations
advance tokens. Initial snapshots with refused members carry no token, so the
next poll repeats the listing. Incremental reports with refused members retain
the last token before the refusal and stop draining, so the next poll retries
the missing ground. Equivalent member URL spellings in sync reports and full
snapshot listings match the existing entry and retain its native id for updates
and deletions.
This deliberately means a genuine delete-all is not reported on that poll or a
later poll: the empty success is indistinguishable from the transient empty
response the guard suppresses.
`inventory_stream` emits event inventory entries with ETag fingerprints for
the same cursor scope and reports full coverage of that one collection. A
listing with refused members fails the inventory before emitting entries,
coverage or a checkpoint, using the member status classification. Legacy
`CursorScope::Type(CalendarEvent)` calls remain accepted for compatibility,
target the default calendar, and report only a `caldav` provider region rather
than falsely claiming whole-type coverage.
`bytes_in` in inventory and changes batches comes from a fresh stream-local
`DavByteTally` on the client's cloned `DavDispatch`. Each net send records a
`RequestByteCounter` before DAV decodes or classifies its result; each batch
takes and clears the tally. Token reads, retries, redirect and 401 bodies,
each drained sync REPORT, and fallback listings after unsupported filtered
queries all contribute. These are fetched HTTP body octets, not decoded XML
lengths or an account-wide meter delta; concurrent streams have separate tallies.
The CalDAV cursor payload is version 2. Version 2 records the request-relative
native-id namespace; version 1 cursors are rejected so a namespace correction
cannot surface as a delete plus create during snapshot diffing. The rejection is
classified `SyncState(SchemaIncompatible)`, deriving to
`Engine(SchemaIncompatible)` rather than a scope restart: only that directive
also deletes the backfill checkpoint, and without the re-walk the objects
already backfilled would keep their pre-correction id spelling.
Folder-scoped cursors must name an equivalent collection URL in their payload;
a mismatch is rejected as scoped `SyncState(CursorInvalid)` before polling,
restarting the requested collection. An enterprise user expects that collection
to rebuild without clearing unrelated durable state. Legacy type scopes have
no collection URL to compare.
An expired token reported as 403 with `DAV:valid-sync-token`, or as 410,
becomes `SyncState(CursorInvalid)` scoped to
`ErrorScope::Cursor(CursorScope::FolderType { folder: FolderId(collection_url), ty: ObjectType::CalendarEvent })`.
The engine matches restart scopes exactly, so this must name the same collection
and object type as discovery. An enterprise user's expired calendar token must
restart that calendar rather than fail every poll under a mismatched cursor key.
The account regression exercises both expiry statuses, matches the restart to
the discovered cursor and establishes a fresh token. The shared account kernel
rebinds cursor invalidation to the exact active cursor key, preserving accepted
legacy scopes and equivalent URL spellings. The same regression exercises those
forms. Cursor entry counts are payload-bounded before allocation. Range, search, inventory, changes, and their failed-id
lanes all use resolved absolute resource URLs as native ids. Snapshot-poll
fallback refreshes a collection token with a depth-0 `sync-token` PROPFIND,
rather than repeating the calendar-home depth-1 listing.
When a successful `sync-collection` response omits its required replacement
sync token, the account emits a warning and retains the previous token. This
keeps replay-and-deduplicate behavior while exposing the server violation.

**The cursor listing is VEVENT-filtered on the server.** A calendar collection
may hold VTODO and VJOURNAL resources beside its events - RFC 4791 leaves that
to `supported-calendar-component-set`, which many servers never restrict - and
the depth-1 PROPFIND carries no component type, so a task resource used to enter
the event snapshot and be emitted as a created event change that hydrated to
nothing. `client.list_event_hrefs_filtered` is what the snapshot lanes
(`establish_initial_cursor`, `inventory_stream`, and the polling `changes_stream`
fallback) now take: a `calendar-query` REPORT carrying the bare
`comp-filter` VEVENT and no time-range, asking for `getetag` only. It is the same
`calendar_query_body` the range lane uses with both bounds absent, returns the
same `CalDavEventListing` with the same failure lane, and costs the same single
round trip the PROPFIND did.

A server that will not run the filter degrades to the unfiltered depth-1
PROPFIND, which is what these lanes did unconditionally before. The degrade is
not optional: a narrower listing is only safe when the server actually applied
the predicate, and an event silently dropped here would be reported to the
consumer as a deletion by the snapshot diff. `filter_unsupported` degrades a
`405` for exactly this lane - a store that refuses REPORT would otherwise fail
every `establish_initial_cursor` outright, which is strictly worse than carrying
the odd task resource. Both halves are pinned by
`the_cursor_listing_asks_the_server_for_vevent_resources_only` and
`the_cursor_listing_degrades_to_the_propfind_when_the_filter_is_refused`, whose
assertions read the REQUEST, so a lane that reverts to the PROPFIND fails rather
than passing on an unchanged snapshot.

**The unfilterable lanes read the content type as component evidence (caldav-F1
/ F2 / dav-F10, ruled 2026-09-07).** Two lanes cannot carry the VEVENT
`comp-filter`: the `sync-collection` REPORT, because RFC 6578 has no filter
grammar, and the depth-1 PROPFIND the cursor listing degrades to. Both ask for
`getcontenttype`, and RFC 4791 s5.2.6 lets a server answer
`text/calendar; component=vtodo` (SabreDAV and Baikal do). `parse::declared_non_vevent`
reads that parameter, in the POSITIVE only: a `component=` naming anything but
VEVENT drops the member from the degrade listing before it reaches the snapshot,
and marks the sync entry (`CalDavSyncEntry::non_vevent`) so `apply_sync_report`
treats it as absent - never inserted, and removed with a `Destroyed` if an
earlier poll let it in as a phantom. A bare `text/calendar` or a missing content
type is not evidence and admits the member exactly as before. The other shapes
were considered and not taken: a comp-filter query run after the sync report
cannot tell "not a VEVENT" from "created after the query ran", a
listing-plus-filter pair costs two round trips on every creating poll, and a
per-href classification mark in the cursor is a version-3 envelope. Pinned by
`a_declared_component_marks_non_vevent_members_on_both_unfiltered_lanes` and
`a_declared_task_is_dropped_from_the_sync_snapshot`.

Residual, now narrowed to servers that emit NO `component=` parameter: on those,
a VTODO created or modified between two token polls is still reported once as a
created/updated event change that hydrates to nothing, and then sits in the
snapshot; nothing establishes or re-walks with it, so the leak is bounded to
resources touched during a token-backed poll. The degrade lane has the matching
cost on the same servers: a transient `405` on the filtered REPORT (read by
`filter_unsupported` as "the server will not run the filter") walks the
unfiltered PROPFIND, puts the collection's tasks into the snapshot as `Created`,
and the next successful filtered REPORT reports them `Destroyed`. That flap is
the accepted price of a degrade that must not drop real events; it does not
occur where the content type labels the task.

All mail, contact, filter, blob, push subscription CRUD, and settings methods return
`AccountErrorKind::Unsupported` stamped with `Protocol::CalDav`.
`set_priority` and `set_bandwidth_cap` forward to `client.net()`, the crate's
`AccountNet` handle, so DAV traffic is scheduled and metered like every other
HTTP protocol crate's. A CalDAV leg composed into an IMAP-shaped account is
handed that account's own `AccountNet` at construction, so it shares the
account's priority, bandwidth meter and cap rather than running unmetered
beside them.

## Sync scope is per calendar collection

All three sync lanes resolve their collection from the folder scope returned by
discovery. An account with three calendars therefore has three independent
cursors, inventories, and change streams. The default calendar URL remains the
fallback for PIM calls that omit a calendar and for legacy type-scoped cursor
calls; it no longer limits discovered sync coverage. Standalone and
IMAP-composed opens consequently have no collection-limit skip entries.

The default is `Option<String>`, and it is `None` when the calendar home
enumerated no collections. It is deliberately NOT the calendar home in that
case: `list_calendars` already returns the home when the home is genuinely a
calendar collection, so an empty walk means an empty backend, and addressing the
home would send every collection-less call to a resource a spec-correct server
404s - reporting a local routing failure as a remote `NotFound`, and
contradicting the empty-home contract `calendars_list` is pinned to. A call that
names no calendar against such an account fails locally with
`Request(Malformed)` -> `ClientBug` before any I/O.

Only the doors taking an `Option<CalendarId>` reach the default at all -
`event_search`, `event_create` and the legacy type-scoped cursor calls.
`event_get`, `event_update` and `event_rsvp` derive the collection from the
resource's own URL via `bifrost_dav_core::url::parent_collection_url`, which answers
for every id that resolves absolute, so their fallback to the default is
unreachable in practice and kept only as a total match arm.

`open` delegates to `open_with_client` so the whole discovery-to-account path
can be driven against a scripted transport; `open` itself builds its client from
a `CalDavConfig` and so cannot take one. Both halves are pinned - the selection
by `an_empty_home_leaves_no_default_calendar`, and the opened account by
`an_empty_discovery_opens_an_account_with_no_default_calendar`, which is the one
that bites if the home fallback is reintroduced at the call site.

Multi-leg calendar multiget and text-search REPORTs are dispatched
concurrently, bounded to `MULTIGET_LEG_CONCURRENCY` in-flight legs. The bound
is a per-call local policy bounding one input-sized fan-out. No account-wide
DAV bound exists: no server advertises one and nothing needs one yet.
`bifrost-net::ConcurrencyLimit` is available if one is ever wanted. Dispatch
is ordered, so the
merged report and the surviving degraded error do not depend on completion
order. Watermark continuations still re-run search so each page reflects a
fresh server observation and carries that observation's failure lanes.

## The shared layer: bifrost-dav-core

The protocol-neutral half of this crate lives in `bifrost-dav-core`, a PRIVATE
shared crate on the `bifrost-sasl` precedent. Nothing published moved:
`CalDavConfig`, `CalDavCredentials`, `CalDavAccountFactory` and the `Account`
impl are exactly what they were, and consumers see no change.

What moved: `DavRequest` / `DavResponse` / `DavBody`, `settle_body`,
`url_origin`, `origin_is_secure`, the etag helpers (`response_etag`,
`normalize_http_etag`, `prepare_if_match`) and `PutCondition`, the whole
status-to-`AccountError` ladder with its constructors, and
`worse_recovery` (using `RecoveryClass::severity` for dominance).

`DavRequest`, `DavResponse`, `DavBody` and the configured dispatch base carry
`DavHref`, which keeps native spelling beside a parsed absolute HTTP(S) URL.
Relative XML hrefs need resolution first. Fluent request construction and
configured bases retain malformed input as a deferred local error. Dispatch
hands the parsed target to net and still checks the original spelling against
credential admission, including empty userinfo. Effective response hrefs retain
the parsed target supplied by net's hop policy through body settlement.
Account ids and cursor/XML serialization remain strings: enterprise users must keep the same resource
identities across this representation change. `DavHref::key` uses the existing
`DavHrefKey` rule for equivalence, including encoded path separators and query
identity, rather than changing the saved spelling to a comparison key.

`status_error` and `parse_error` stamp an `Attempt(Acknowledged)`. Every status
the ladder classifies comes from the response line or a member status in a
207. A parse failure also means the server answered. It is the same transmission
evidence `bifrost-net` stamps on the status-bearing failures it classifies
itself. On the status ladder it moves no recovery class (`derive` treats an
acknowledged attempt like an unsent one on every kind that ladder mints); its
absence read as `Unsent` in telemetry and support exports, claiming the request
never left the process. `local_error` carries no attempt and `transport_error`
an `Unsent` one. Pinned by
`a_server_answer_carries_acknowledged_transmission_evidence`, which also
asserts that an answered 503 on a non-idempotent create still retries and a 404
is still `ProviderRefused`.

Then the `current-user-principal` walk, as
`DavDispatch::discover_current_user_principal` in `discovery.rs`, described at
the top of this document. Each crate keeps only the step after the principal.

Then the whole request dispatcher, as `DavDispatch`: the `AccountNet` handle,
the credential store, the admitted-origin set, the credential gate
(`auth_headers` / `is_trusted_url` / `admit_discovered_urls`), `resolve_url`,
the hop policy used by `send_raw_request`, and the generic verbs `propfind_raw`, `report_raw`, `report_raw_response`,
`delete_resource` and `move_resource`. `CalDavClient` is now a newtype over it
plus the CalDAV-specific bodies and parsers. This was the security-sensitive
half: the credential gate, the HTTPS-downgrade refusal and the redirect walk
were all duplicated, and a divergence there is a credential leak. Origin,
redirect admission and hop-budget tests now run in dav-core for both protocols;
dialect suites retain authenticated home discovery and href projection tests.

**How `resolve_url` turns a native id into a request URL.** Three shapes, and
only the third is interesting. An href already carrying an `http://` or
`https://` scheme is returned verbatim - that is what makes a recurrence-qualified
`EventId` resolve to its master resource, and what a Multi-Status naming an
absolute href means. A ROOT-RELATIVE href (`/cal/x`) replaces the base URL's
path, per RFC 3986, which is deliberately unchanged and is what a server naming
such an href intends. A RELATIVE href (`cal/x`) lands UNDER the configured base
path.

That last case is why `join_base` restores the trailing slash `around()` trimmed
before joining: `Url::join` reads a base whose path does not end in one as
naming a RESOURCE, so `https://host/dav` + `cal/one.ics` resolved to
`https://host/cal/one.ics`, silently relocating the id out of the collection the
account lives in. Appending is also what the unparseable-base string fallback in
the same function has always done, so the two branches agree on the shape they
share. The reason lives at `DavDispatch::resolve_url` and `join_base` in
`crates/dav-core/src/dispatch.rs`; this is the contract, not a second copy of
the argument.

`DavRequest::header` is a fluent builder, so it cannot return a `Result`. A name
or value the HTTP grammar rejects is therefore RECORDED on the request
(`invalid_header`, exposed by the accessor of the same name) and raised by
`dispatch_once` as a local `Request(Malformed)` before any I/O; the header copy
into the `bifrost-net` builder, which takes `&str`, refuses a non-ASCII
`HeaderValue` the same way. Both used to be silently dropped, which put a request
on the wire MISSING a header the caller asked for - a conditional PUT demoted to
an unconditional one loses its lost-update guard without telling anyone. The
credential half of the same defect was fixed earlier, in `auth_headers`. Pinned
by `an_invalid_header_value_is_recorded_rather_than_dropped` in dav-core and, at
the wire, by `a_header_the_record_could_not_carry_fails_before_the_wire` and
`a_non_ascii_header_value_fails_before_the_wire` in bifrost-carddav, both of
which script an EMPTY transport so a regression panics on an exhausted script.

`CalDavCredentials` and dispatch's `DavCredentials` alias
`bifrost_net::credentials::HttpCredentials`. Password fields use
`bifrost_sasl::Secret`; use `password.into()` in variant literals or
`basic(username, password)`. Clones retain zeroizing storage and live bearer
sources. HTTP credentials use the same Password/OAuth2 variants with a unit OAuth
identity. `basic` and `bearer_source` construct them without inventing a SASL
authorization identity for bearer-only requests.
Net owns both credential surfaces, and DAV retains its coordinated storage
boundary and credential-origin admission.

`DavDispatch` also supports an optional `DavRequestGuard` installed before
sharing an account. The dispatcher invokes it before each hop, for the request
URL and any Destination header after redirect rebasing. CardDAV uses this hook
to refuse every method and operation inside its monotone directory set except
a DirectorySearch REPORT to an exact admitted search gateway. This includes
pre-fetch GETs and sync requests, redirected targets and rebased destinations.
Later directory markers tighten the set without widening origin trust or
search capabilities; CardDAV sync boundaries retire affected original scopes
through ScopeRevoked / DisableScope.
CalDAV installs no guard and retains its existing origin and redirect policy.

**Which requests are declared unreplayable, and why.** Create-PUT and MOVE
use Never: replay can turn their own successful commit into a 412 or 404.
Every CalDAV event PUT and scheduling reply uses Never because replay can emit
another scheduling message. CardDAV PUT uses Never for create and
IdempotentUnlessConditional otherwise. Versioned DELETE uses Never; reads
use Idempotent. A conditional update must not replay into a false caller-version
conflict. This includes self-fetched validators: a dropped update now costs a
read-back even when the first attempt did not commit. That resilience cost is
accepted. Explicit Idempotent could recover it for self-fetched validators in a
future policy, but is not selected here.

**DELETE is replayable, and a gone target is a success (dav-D1, ruled
2026-09-07).** Only unconditional DELETE is replayable. The DELETE was briefly
declared unreplayable too, because a
replayed DELETE that had landed answered 404 and the ladder reported a
successful delete as `ProviderRefused`. That traded away delete resilience: every
drop, whether the request landed or not, reached the consumer as
`Reconcile(CheckTarget)` and cost a probe. The ruling takes the other answer.
The DELETE is left replayable as HTTP says. A drop before the server saw it
replays and lands; a drop after it landed replays to a 404 that reads as done;
neither costs a probe. `DavDispatch::delete_resource` and the copy-then-delete
leg of the MOVE fallback absorb every 404 or 410 (`delete_target_already_gone`)
as their end state. The account doors (`delete_event`, `delete_vcard`) keep the
"resource never existed" signal by reading the request's attempt evidence
(`collection::DeleteOutcome`): a 404 or 410 with no earlier attempt that may
have committed (net's ledger rule, so a 401 before it proves nothing landed) is
prior absence and returns item `NotFound`, the shared absent-target policy for
`EventDelete` and `ContactDelete`; after such an attempt the target is gone and
our own delete may be why, so the door reports success. That second answer was
chosen for the enterprise user who deleted the item and expects it gone, and it
accepts one residual: an item already absent before a lost-response attempt
also reports deleted (for an event, with no cancellation sent). A consumer-level
retry is a new request with no history of the earlier one, so its 404 is
`NotFound`. Pinned by `a_dropped_delete_replays_and_a_gone_target_is_a_success`
in both crates and `a_delete_replays_and_reads_a_gone_target_as_success` in
dav-core.

Both DAV clients inspect the body of a DELETE answered with 207 Multi-Status,
including conditional deletes and relocation cleanup. A readable member
refusal supplies the error status when the attempt history confirms it.
An unreadable outcome requires `Reconcile(CheckTarget)`. This includes a
member 404 or 410 and a refusal after a possibly committed attempt. Success
requires a complete document with at least one member and a completion status
for each. Users can then distinguish a confirmed deletion from an item the
server may have left in place.

Both DAV clients inspect a PUT answered with 207 Multi-Status. A complete
document with one member and a response-level 200, 201 or 204 confirms the
write. A final member refusal supplies the error status if the attempt
history rules out an earlier commit. Multiple members, an unreadable outcome
or a refusal after a possible commit require reconciliation. Read back the
target before retrying so an uncertain create or scheduling update cannot
trigger another write blindly.

The declaration gates wire replay on transport drops and ambiguous retryable
statuses. Net also narrows classification on possible-commit failures.
`dispatch_once` stamps all wire failures of an unreplayable request as well,
because DAV itself mints oversized-body failures. The operation table alone
cannot prove MOVE or a partly completed sequence safe.

DAV selects client statuses other than 401/408/429, plus 501, through
`RequestBuilder::statuses_as_data`. Client refusals reach the DAV status ladder
with their complete bodies; 501 reaches MOVE and filter fallback immediately.
Net retains authentication recovery, timeout/rate retries and all other 5xx
retry handling. A lone 503 on an unreplayable write reconciles and cannot consume
a queued 405. A direct 412, including one after proven 401/429 refusals, remains
a conflict. Before consuming a non-success response on an unreplayable request,
DAV feeds the earlier outcomes through net's `AttemptLedger`; earlier possible
commits go through `Response::into_status_error` and reconciliation instead of
triggering a false conflict. For MOVE, create-only PUT and conditional update
PUT, this includes a terminal 405/501 after a possibly committed hop. Only a
conclusive MOVE refusal can start copy-then-delete, because the earlier
destination may already hold the item.

**Multi-step failures preserve the leaf.** Relocation returns shared
Before, MovedThenPut or CopiedThenDelete progress, and the public update attaches
a record exactly once. The plan protects committed Blocking moves/copies
without reclassifying the later error or restating an idempotency override.
RSVP likewise records the scheduling submission separately. The leaf's
classification prefix and timing survive. When the post-MOVE edit requires
reconciliation, the effective edit subject stays in the error scope
and the Updated primary retains all candidate subjects. The committed Moved step
keeps the original source and the confirmed MOVE destination. The user can
locate the moved item and check which resources received the edit.

One failure is deliberately NOT treated as reaching the server: a token source
that cannot mint a credential. `transport_error` stamps `Attempt(Unsent)`, since
no request left the process, so it derives `Retry(SameRequest)` rather than
sending the consumer probing a target nothing was ever written to. That is right
for a transient read failure and wrong for a dead credential, so `auth_headers`
does not fold every `TokenSource::current()` failure into it: a
`bifrost_net::Error::AuthLost` or `RefreshFailed` goes through
`bifrost_net::into_account_error_with_throttle_scope` with DAV's explicit
account throttle policy, the same shared translation used by the wire path, and
comes out `Authentication(ReauthorizationRequired)` or
`Authentication(RefreshTransient)`. Only the remainder keeps the `Unsent`
transport classification. Without the split a permanently revoked bearer token
became an endless retry with no reauthorization signal.

**A `Reconcile(CheckTarget)` names the candidate target.** For create-only PUT
and conditional update PUT, a completed final hop still requires reconciliation
if an earlier hop could have written to a distinct DAV resource. The error scope
names the final candidate when it may have committed. The partial-commit record
lists distinct create destinations or update subjects when several are possible.
Equivalent URL spellings count as one resource. A final refusal excludes its
target unless an earlier hop also used it.

Standalone creates keep the dispatcher's scope and use the locally minted URL
when the error has no scope. Users need the actual candidate URLs to check for
duplicates or edits to another resource before retrying.

Finally the XML decoding primitives, in `bifrost_dav_core::xml`: `local_name`,
`normalize_etag`, `resolve_href`, `push_text`, `trimmed`, plus `escape_xml` and
`append_path`. All were byte-identical.

**The 207 parser, collapsed.** The propstat state machine used to be the one
piece deliberately left behind, on the argument that unifying it was a redesign
rather than a move. The defect ledger overruled that: eight recorded drift
defects lived in those hand-mirrored lines. It is now
`bifrost_dav_core::ResponseParts<P: PropSet>`, driven by
`parse_multistatus(xml, &mut sink)` against a `MultiStatusSink`.

The parser rejects character data outside the root except literal XML
whitespace. It accepts comments and processing instructions in the epilog.
A malformed listing cannot become an authoritative sync frontier.

The three shared DAV XML readers decode predefined entities and numeric
character references into property and href values. Unknown or malformed
references fail the parse so the client cannot use a corrupted resource URL
or sync token. A DAV status or href with child elements is unreadable.
An unreadable propstat status refuses its staged properties, so an
unconfirmed value cannot advance sync or direct discovery. Readers discard
unreadable hrefs so a listing or discovery cannot target a URL taken from
partial text. A mutation member with an unreadable href requires
reconciliation. Text-only properties with child elements are treated as
missing. This applies to collection markers in propstats and to document-level
sync tokens. A client must never move its sync frontier to a text fragment
from a malformed value.

`ResponseParts<P>` owns everything that is not a property name: whether a
`<response>` is open, the `<href>`, the response-level `<status>`, which
propstats succeeded and which failed with what code, the staged-versus-committed
split, and the lane decision. It exposes three rules as methods, and those three
rules are where every one of the drift defects lived:

- `staged_mut` / `marker_mut` plus `commit_propstat` - a property is read into
  the STAGED bag and promoted only when its own propstat answered 2xx. An absent
  status is success; a status that is PRESENT and unparseable is a refusal.
  An empty `<status/>` counts as present and unreadable in either position.
- `entry_href` / `failed_href` - a response whose ONLY propstat failed is a
  failed href, not an entry; a response with NO propstat at all commits as an
  entry, because dropping a resource the server named out of both lanes makes
  the snapshot diff destroy something that exists.
- `fetched` / `failed_resource` / `missing_data_href` - the multiget lanes,
  including the collection exclusion and the worst-failed-status rule.
  `failed_resource` and `member_status_code` share one private
  `worst_failed_status` with exactly two rungs: the first refusal that is not
  404/410, else document order among the missing-property answers. It is
  deliberately NOT a numeric maximum - `404`/`410` are the only codes
  `FailedResource::is_missing_resource` reads as benign, and among real
  refusals a larger number is not a worse one, so ranking `507` over `401`
  would bury a reauthorization signal under a storage complaint. Inside the
  upper rung the server's own order stands. The rationale in full is at the
  function.
- `failed_member` - the listing lanes' failure entry, an href paired with
  `member_status_code`. Both lanes therefore produce the shared
  `FailedResource`, and both feed the one `classify_207` ladder
  (`MultiStatusOutcome::Usable` / `CompleteFailure { status }`) rather than the
  two hand-mirrored copies each crate carried.

Each crate supplies only a `PropSet` (which properties it stages and how a
successful propstat merges them) and its entry constructors. CalDAV has two:
`CalendarCollectionProps` (`<calendar/>`, the privilege markers, `displayname`,
`calendar-color`, `sync-token`) and `EventProps` (`<collection/>`, `getetag`,
`getcontenttype`, `calendar-data`). Every listing lane goes through the shared
machine: the depth-1 PROPFIND, the `calendar-multiget` / `calendar-query`
REPORT, the `sync-collection` REPORT, and calendar discovery. The depth-0 token
reads (`sync-token` here, `getctag` in CardDAV) share
`parse_collection_property_in_namespace`, and both crates' `current-user-principal` /
home-set walks share the namespace-explicit `extract_href_property_in_namespace` /
`extract_href_properties_in_namespace` variants.

`take_collection_response` stays here: it is CalDAV-specific post-processing,
dropping the collection's own response from a sync report and reading its RFC
6578 s3.6 `507` as the truncation marker.

**The polling cursor, collapsed.** The second tier went the same way, into
`bifrost_dav_core::snapshot`: `SnapshotEntry`, `encode_snapshot` /
`decode_snapshot` (the length-bounded byte codec, with the entry-count guard and
the trailing-bytes refusal), `diff_snapshots` (including the transient-empty-207
suppression and the failed-href preservation), `preserve_unobserved_entries`,
`inventory_entry`, `object_change`, and the page-cursor trio
`decode_watermark_cursor` / `encode_watermark_cursor` /
`slice_after_watermark`. `page_after_watermark` - the slicer for a lane whose
REPORT already answered with the object bodies - is GONE: every lane pages
before hydrating and builds its own `Page`, because the count it reports and
the failures it carries come from two different legs. It was never published
(this crate is private), and the two rules its tests pinned - a zero page size
is an exhausted page rather than one pointing at its own watermark, and a
watermark past every key is an empty final page - moved onto
`slice_after_watermark`, which is where they actually live. The protocol's
`Dialect` now supplies the magic bytes (`CALDAVET1` /
`CDAVCTAG1`) and payload version. `DavCollectionAccount<D>` owns envelope and
scope validation, cursor errors, snapshot construction and preservation. The
optional token remains opaque storage; protocol hooks alone interpret it as a
sync-token or ctag.

The filtered-query half lives in `bifrost_dav_core::query`: `FilteredHrefs`
(matched, or the server will not run this filter), `HrefQuery` (candidate
hrefs, the 207's refused hrefs, and the worst degraded leg, with the same
`settle` rule the multiget lanes use) and `sorted_candidate_hrefs`. Both crates
supply only the query body and the parser that turns their 207 into hrefs.

So the drift rule from the next section still applies, but to a much smaller
remainder: the query bodies, the property constants, the iCalendar projection,
the scheduling lane, and the handful of error mappings listed below.

`DavCollectionClient<D>` returns response ETags from PUT and unconditional
DELETE. CardDAV retains the validator and CalDAV's delete wrapper discards it;
sharing the mechanics does not discard information from either protocol.
Conditional deletes retain the strong caller precondition and missing-target
failure, while unconditional deletes absorb 404/410.

`Dialect::DAV` binds the shared dispatch/status policy to the account's
protocol and resource kinds. `dav_error_constructors!` binds the existing local
error entry points once; `every_error_this_crate_mints_is_stamped_caldav` checks
the resulting CalDAV stamp.

What deliberately did NOT move: `not_found_error` differs between the crates in
construction, though not in what it stamps. Both carry an `Acknowledged`
attempt, because both are read out of a server answer. CardDAV's local
`not_found_error` decorates the already-classified 404 `status_error` with an
`ErrorScope` for the contact, so the 404's response text survives; CalDAV's
`missing_event_error` is a thin wrapper over
`bifrost_dav_core::not_found_error`, which carries the id in the cause and
mints no body text, and the event scope is attached by the caller
(`event_scope`, on the projection failures as on the GET failure). That is a
real difference in what each error is built from, not drift, and flattening it
would have changed what consumers receive - so each crate keeps its own entry
point.

### Observation and refusal decisions (shared with CardDAV)

Snapshot diffing, preservation and token advancement share an internal
`Observed` decision. An empty listing against a populated snapshot is no
observation: preserve entries and the prior token. This protects an enterprise
user from losing the local collection after a transient empty response. A real
mass deletion is also suppressed on this polling lane because it is
indistinguishable on the wire.

Listing and multiget lanes both treat an unreadable refusal status as a
per-resource failure: the item is reported as not fetched, never as a
successful empty result, and its local copy is preserved.
`ResponseParts::failed_resource` returns `(href, Option<u16>)`; `None` means
the refusal's status line was unreadable, and no code is invented for it.
`classify_207` ignores such unreadable refusals when deciding a complete
failure, so a single garbage status line from a proxy cannot turn an
enterprise user's whole folder into an error; a page whose only failures are
unreadable or missing stays `Usable`, with those resources in the failed lane
(which also withholds the collection token). Failed responses cannot also
yield fetched data or enter the benign missing-data lane. Successful propstats
still admit a resource despite refused optional properties.

## Shared collection kernel

`bifrost_dav_core::collection::Dialect` carries multiget element/namespace,
data property, content type, extension, cursor magic/version, object type,
protocol identity, item and skipped-scope constructors, href resolution, parsers
and PUT replay policy. Each protocol binds one marker in `dialect.rs`.
`DavProtocol` remains the dispatch/status policy value; the trait adds the
collection syntax and account identity without a second HTTP status ladder.

`DavCollectionClient<D>` borrows the existing `DavDispatch`, including its
credential gate, meter and any per-hop directory guard. It owns the 50-resource
multiget chunks, ordered four-leg buffer, raw filtered-query classification,
whole-query filter degradation, result settlement, and conditional CRUD.
`ResourceListing`, `FetchedResource`, `MultigetReport` and `MultigetFetch` are
shared result types. The protocol parsers keep semantic local names as aliases.
`QUERY_HREF_PROPS` and the default 250-resource page size have one definition.
`ResourceListing::failure<D>` and `MultigetReport::failure<D>` share the complete
207-refusal gate; protocol clients have no local wrappers for it.

`DavCollectionAccount<D>` is a stateless kernel called by both Account impls.
It owns discovered-scope construction, routing and coverage, cursor encoding
and validation, listing-to-snapshot construction, establishment, inventory and
change-stream envelopes, resource paging, failure-lane settlement and relocation.
`CollectionSnapshot` stores collection URL, opaque token, entries and transient
failed hrefs. Complete inventory refuses partial member coverage before emitting
items or a checkpoint. Legacy type scopes cover only the selected collection;
folder scopes cover that folder. Persisted bytes and payload version 2 remain
unchanged, including magic suffixes and the folder/payload URL cross-check.

Protocol hooks supply snapshots and changes. CalDAV reads sync-token and a
VEVENT-filtered listing, with its existing unsupported-filter fallback; its
change hook drains sync-collection when a token exists. CardDAV preflights the
directory guard, reads ctag once per poll and skips listing an unchanged book.
Both hooks use the same snapshot preservation and token-advancement decision.
The kernel translates directory guard refusals into retirement of the original
personal cursor scope, retaining transmission evidence.

Relocation tries MOVE, then copies with If-None-Match before deleting the old
resource when MOVE is unsupported. Content follows a MOVE, and a cleanup deletes
the source, only over the exact body the caller read (`RelocationSource`); see
`event_update` above. A failed cleanup retains typed committed
progress and the failed leaf's recovery, hints and evidence. Resource filenames
and item scopes come from the dialect. Calendar PUTs remain Never because
replaying can send another scheduling message; vCard creates are Never and
other PUTs retain IdempotentUnlessConditional. An enterprise user must retain
both scheduling correctness and safe vCard retry behavior.

`IdleLifecycle` keeps every subscriber pending until close and releases its
close mutex before waking subscribers, allowing reentrant close calls. Common unsupported
Account methods and local error bindings are declared once in dav-core macros.
The multiget concurrency, partial HTTP/parse failure and wholly malformed-leg
assertions live in `test_support::collection` and are instantiated by both
protocol suites with their real dialects and parsers. Account tests continue to
exercise each protocol's projection, scheduling, directory and token hooks.

## Collection dialect boundary

The collection account machinery is shared through `bifrost-dav-core` as well
as the dispatcher, 207 machine and byte codec. Fixes to batching, settlement,
paging, cursor envelopes, inventory coverage and relocation belong in that
shared layer. The protocol crates keep their property sets, query builders,
discovery after the principal and payload projections. CalDAV also keeps
scheduling, recurrence-qualified ids and the RFC 6578 sync-collection drain;
CardDAV keeps its directory guard and ctag polling hook.

The two published factories and configuration types remain separate. An
enterprise user gets the same partial-failure and cursor behavior for both
protocols while their distinct scheduling and directory policies remain
explicit.

## Unsupported error construction

Replacing recurrence on a resource containing override VEVENTs carries
`UnsupportedReason::DataRepresentation`. Event relocation with a caller-supplied
version guard carries `ConditionalRelocation`, since the relocation path cannot
preserve that precondition. Existing refusal kinds and recovery remain unchanged;
recurrence-instance doors classified as malformed requests keep that classification.

Local refusal helpers use `AccountError::unsupported` through the shared error
funnel, retaining their provider, scope and diagnostic decoration.
`Account::protocol` returns `Protocol::CalDav`, including for inherited
default-method refusals.

## Push sessions

`push_lanes` is empty. Every lane passed to `push_stream` fails with
`Internal(AccountContract)` because CalDAV exposes no push lane.

`scope_lifecycle_stream` emits no events and stays pending until `close()`.
Closing wakes admitted lifecycle subscribers; new subscriptions through the
factory-returned gate terminate with `AccountClosed`. Repeated close calls succeed.

## Shared content lines and typed DAV decoding

`bifrost_dav_core::content_line` owns the 75-octet UTF-8 folding, TEXT
escaping and unescaping, RFC 6868 parameter encoding and decoding, TEXT and
parameter validation, and the shared `WriteError`. CalDAV uses caldata to
decode parameters during tokenization. URI validation and iCalendar's
nonempty raw-value checks remain local because their value grammars differ.
Unwritable controls are refused before I/O rather than stripped: the saved value must match the
enterprise user's input. Existing protocol writer tests still exercise the
shared implementation through the real writers.

The shared multistatus driver parses each present status once into a readable
HTTP status or an unreadable refusal; absence stays distinct for servers that
omit a successful propstat's status. Empty response-level statuses, including
self-closing elements, are unreadable refusals. `FailedResource.status` remains
`Option<u16>`: an unreadable refusal is reported per resource, preserves local
data and blocks token advancement, but cannot alone fail the whole page.
`CompleteFailure` carries a concrete `StatusCode`, so neither client invents a
500 for missing status evidence. Both clients keep one failure gate for listing
and multiget lanes.

`MultistatusError` distinguishes XML syntax failures from escaped-text failures,
and `SnapshotDecodeError.kind` identifies cursor structure failures without
matching diagnostic prose. Protocol boundaries retain the existing account
error and cursor recovery mappings. DAV requests take `Depth` and share the
PROPFIND, REPORT and MOVE method values; the CardDAV directory exemption
compares the typed REPORT method.

The raw-string comparison inside snapshot diffing is only a tie-break within
one DAV identity bucket. It preserves exact matches for previously published
aliases before pairing equivalent spellings, avoiding swapped ETags. It does
not decide resource identity. Response href resolution keeps RFC 3986 semantics
against the effective request URI; configured account base paths deliberately
use directory semantics instead. Adding a slash to a resource request URI would
resolve a sibling response href as a child.


## DAV validator and cursor boundaries

DAV entity-tag normalization and weak-tag recognition share one `EntityTag`
parser. `PutCondition::IfMatch` carries a privately constructed `StrongTag`;
a weak validator cannot become an If-Match header. A server offering only weak
validators still accepts version-unconditional edits: an enterprise user must be
able to save changes, with the accepted loss of HTTP lost-update protection.
Those edits carry `If-Match: *` (`PutCondition::IfExists`), so they cannot
recreate a resource deleted since it was read.
Shared account reads carry scoped `ServerVersion` values; persisted snapshots
retain entity-tag bytes. Conditional writes check protocol and object type before
admitting the validator as a precondition.

Observed snapshot preservation deduplicates by `DavHrefKey`, keeping the first
native spelling in sorted order so aliases cannot duplicate inventory entries.
An entirely unobserved previous snapshot retains its historical entries until
a real listing can reconcile them; its collection token does not advance.

The existing cursor bytes remain unchanged. The magic identifies the dialect;
its suffix is not the active schema version. The envelope version guards the
native-id namespace. The payload collection URL remains necessary for accepted
legacy type scopes, which have no URL, and folder scopes validate it before
polling. The shared optional token is storage only: CalDAV interprets it as a
sync-token and CardDAV as a ctag. Neither token is interchangeable with the
other dialect's token.

DAV failed-leg dominance delegates to `RecoveryClass::severity` in bifrost-types.

## Coordinated DAV bearer sources and URL helpers

The dispatcher admits raw bearer providers through `bifrost_net::coordinate`
and stores a `CoordinatedTokenSource`. Clones share one cache, proactive refresh,
opaque-token maximum age and failure backoff; concurrent rejected-token refreshes
reuse the replacement. Existing coordinating sources retain their policy, and
`StaticTokenSource` retains live external rotation. Credential-origin admission
still precedes token lookup, and net's total deadline bounds lookup and refresh.
This also applies to clients given an existing `AccountNet`: that handle may
belong to another composed protocol leg, so its bearer source is not the DAV
credential authority. Separate clients needing shared refresh work should pass
the same already-coordinated source.

`bifrost_dav_core::url::parent_collection_url` drops query and fragment before
removing the final resource path segment. `well_known_url` replaces the base
path with the origin-rooted `/.well-known/<service>` and clears query and
fragment; unusable bases return `None` so discovery can try the configured base.
Both helpers and their existing tests live in dav-core.

Each discovered calendar has an independent sync scope. A failed standalone
home request fails open. A multistatus home listing can open its healthy
collections while carrying refusals in `OpenedAccount::skipped_scopes`.
An enterprise user should still see accessible collections without losing
previously synced data from collections the server refused to enumerate.

## Shared entity validators

`bifrost_types::EntityTag` owns strong/weak classification and preserves the
original token bytes. `ServerVersion::ETag` wraps it with the producing
protocol and object type. `ContactCard.version` and `CalendarEvent.version`
carry the complete `ServerVersion`, ready to pass back unchanged.
HTTP caller-token validation lives on the shared entity-tag type; a token
without a weak marker still needs syntax validation before it is accepted as
an HTTP precondition. `StrongTag` has a private field.

DAV `SnapshotEntry.etag` also carries the shared type. Snapshot encoding still
writes the original string and decoding classifies that string, preserving the
persisted format. Wire XML/header adapters retain string inputs and normalize
DAV tags before account projection. `PutCondition::from_tag` consumes the
classified account validator; weak observed tags retain the existing
unconditional-save behavior, while weak caller preconditions are refused.
Users can keep saving on weak-only servers, but those saves cannot promise
lost-update protection.

### Persisted cursor decoding

Payload header validation uses `OpaqueChangeState::open` in bifrost-types.
`CursorDecodeFault::builder` owns recovery classification: wrong protocol,
unreadable layout or malformed bytes require `SchemaIncompatible`; a readable
payload under a different scope requires `CursorInvalid` with that scope.
Account identity mismatch requires schema clearing because no retained scope can
safely consume another account's token. An enterprise user expects durable state
to rebuild without blaming the provider or silently missing mail.
Payload versions use `PayloadVersion`; change and backfill outer versions use
`TraitEnvelopeVersion`. These are separate types with explicit numeric access
for storage; existing wire values are unchanged.

DAV discovery qualifies collection scopes with `ObjectType::CalendarEvent` using
`CursorScope::FolderType`. The type separates collections from IMAP mailboxes
and the other DAV dialect even when their strings match. Legacy bare folder
and type scopes remain accepted; collection-qualified cursors validate the
payload URL and report full coverage just like legacy folder cursors.

## Recurrence syntax ownership

The RECUR writer validates `EventRecurrence::parsed_rule()` using the shared
RFC 5545 grammar before emitting RRULE, reporting malformed text as a write
request fault. Valid rules beyond Graph or JMAP's supported vocabulary still
write unchanged through CalDAV. Read projection preserves the server's raw
RRULE text so malformed provider data need not erase a user's meeting.
There is no separate UNTIL range parser: `RangeWindow::admits` retains recurring
masters, including rules bounded by UNTIL, because occurrence starts do not
bound their ends and RDATE can extend a series.

## Shared credential-origin admission

`DavDispatch` stores net's `TrustedOrigins` rather than its own string allowlist.
`is_trusted_url` asks net to mint an admitted URL before credentials are selected.
Only authenticated discovery widens this per-leg set; cross-origin HTTPS homes
remain supported and an HTTPS base still refuses discovered plaintext homes.
Cloned dispatchers copy admission state so another protocol leg is not widened.
Absolute HTTP(S) native hrefs are recognized by URL parsing, including uppercase
schemes. Non-HTTP(S) scheme-like native ids, such as `mailto:one.ics`, are
relative path text beneath the configured base, never another transport. This
keeps an enterprise user's resource in the configured DAV collection. Root-relative
and other relative native hrefs retain their existing resolution rules.



The shared `AccountOperation::skips_absent_target` returns false for `EventUpdate`
and `EventDelete`. Updates and conditional deletes preserve failures, including
missing destinations: an Outlook user needs to know that an edit was not applied.
Unconditional delete conforms too: an event absent before the request is
`NotFound`, told apart from a replay's 404 by the request's attempt evidence
(see the DELETE ruling above). Updates without a strong validator send
`If-Match: *` (`PutCondition::IfExists`), so an event deleted after it was read
is reported `NotFound` (a 412 with no possibly committed earlier attempt) rather
than recreated. That guards existence only; weak-tag servers still offer no
lost-update protection. After a successful MOVE the content write is
conditioned on the destination read-back's validator, `If-Match: *` only where
that validator is weak or absent; a destination deleted elsewhere is reported
`NotFound` by the read-back itself.

Discovery credential scenarios and wire assertions live in dav-core's
`test_support::discovery`, parameterized by `DavProtocol`. Thin tests in both
clients supply their real discovery and collection-listing calls, preserving
coverage of dialect property parsing, origin admission and effective-URL href
resolution without a reverse dependency from dav-core.

## URL refusal diagnostics

Shared DAV admission and destination refusals describe only the parsed HTTP(S)
origin, or a fixed invalid-URL marker. Inventory member and directory-target
messages follow the same rule. Enterprise support needs the target origin;
userinfo passwords and provider tokens in paths, queries or fragments must not
enter diagnostic text, even at support-only visibility. Malformed redirect
Location errors in net likewise omit the raw Location value.


## DAV wire diagnostics

Shared `DavHref` Debug shows only `diagnostic_origin`, including when nested
in requests, responses or bodies. Wire Debug retains methods, statuses, header
names, body byte counts and replay policy; all header values and body contents
are omitted. This covers Authorization, Proxy-Authorization, Cookie, Set-Cookie
and credentials echoed in arbitrary extension headers or payloads. Invalid
request URLs also show only the invalid-URL marker. Native href access and
Display retain their original spelling for protocol use.

DAV status classification retains body byte counts rather than raw refusal
text, including for scoped missing-contact errors. Enterprise support needs
status and response evidence without disclosing credentials echoed by a server;
support consent alone does not make arbitrary response text safe. This policy
covers DAV's own status classification. Net transport failures retain status, header names/counts and captured body
byte counts under net's shared credential-safe diagnostics policy.

Account configuration Debug renders only the credential-free HTTP(S) origin (or
an invalid-URL marker). Factory Debug inherits this policy through its config.
Standalone token lookup failures omit foreign error prose; transient refresh and
permanent credential loss retain their typed recovery without quoting secrets.

## Dispatcher transport boundary

`DavDispatch` owns the wire-capable `AccountNet` privately inside its dispatch
module and exposes no handle accessor. Dialect clients retain only the dispatcher;
account priority and bandwidth controls forward through dedicated setters.
Every verb using that transport must therefore enter the dispatcher, including
custom requests through `send_raw_request`, which applies admission, credential
and redirect policy despite its name. Enterprise users expect the same
credential boundary on every DAV operation. A compile-fail doctest pins the
absence of the raw handle accessor: restoring it makes the example compile and
fails that test. Constructors still accept injected transports for composition
and hermetic wire scripts; injection does not expose the stored handle again.

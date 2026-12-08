# bifrost-carddav reference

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

Every request declares its `ReplayPolicy` at the call site. Creates and MOVE
are Never. Conditional updates and versioned deletes require read-back after an
ambiguous drop; unconditional deletes remain replayable with gone targets absorbed.
Net narrows possible-commit failures; DAV also stamps its own minted failures.

Current Stage 3 W2 standalone CardDAV account implementation.

## Public surface

- `CardDavCredentials` - Basic or bearer credentials. `bearer(token)`
  wraps a raw string; `bearer_source(Arc<dyn TokenSource>)` takes a
  shared rotation source. The bearer token is read via `current().await`
  per DAV request (inside the timed dispatcher), so a token rotated mid-sync is
  honored on the next request without reopen. A target 401 forces one
  `refresh_if_unchanged` with the exact rejected token and replays the owned
  request body using the returned token; a second 401 is `AuthLost`. Basic
  credentials are not refreshed. `Clone` only, hand-written
  `Debug` redacting the source; no `PartialEq`/`Eq`.
- `CardDavConfig` - base URL plus credentials (`Debug`/`Clone`, no
  `PartialEq`/`Eq`).
- `CardDavAccountFactory` - implements `AccountFactory`.

`CardDavAccountFactory::open(account_id)` discovers the CardDAV
addressbook home and directory gateways, caches the default personal address book URL, and returns an
`Arc<dyn Account>` inside an `OpenedAccount` whose skip lane is always
empty (single-principal surface). The raw DAV client and parser modules stay
crate-private; consumers use only the factory and the shared `Account`
contact primitives. Discovery tries `/.well-known/carddav` first - built from the ORIGIN of the
configured base URL via `bifrost_dav_core::url::well_known_url`, never by appending
the suffix to a configured path - and falls
back to the configured base URL both when that probe answers that it is not a
discovery endpoint and when its successful body does not identify a current-user
principal. The probe-only fallback triggers are 404, 405, a locally-refused
cross-origin redirect, a redirect the walk will not follow at all
(`Protocol(ContractViolation)`: a chain past the hop cap, or a `Location` that
will not resolve or will not decode), and a body that will not parse as DAV XML
(`Protocol(ParseFailed)`, motivated by the front end answering the origin-root
PROPFIND with `200 text/html` and its index page); 401 and 403 still fail the
open, and `ParseFailed` is deliberately NOT a trigger on the configured-base
leg, where a parse failure is a real contract violation.

The `ParseFailed` arm is deliberately not narrowed: ANY `Protocol(ParseFailed)`
from the well-known principal lookup triggers the fallback, INCLUDING malformed
or truncated DAV XML from a genuine discovery endpoint, because the predicate
cannot tell that apart from a non-DAV body - both arrive as an XML parse failure
with no headers in hand, so the distinction is unobtainable here rather than
merely unimplemented. The fallback cannot accept bad data: it performs a FRESH
principal lookup against the configured base URL, requires its result, and runs
the rest of discovery normally, reusing nothing partially parsed from the probe
and admitting no origin from it, while base-leg and post-principal failures
still propagate. The accepted cost is a lost DIAGNOSTIC - an operator is not
told that the well-known endpoint is serving truncated XML. A document that
parses but names nothing is a different failure: a configured base naming no
current-user-principal, or a principal naming no `addressbook-home-set`, is
`Protocol(MissingField)` through dav-core's `missing_field_error`, not
`ParseFailed`, and is deliberately not an arm of the fallback predicate.
`reference/caldav.md`
carries the same reasoning at length, and the twin must not drift from it.

The walk is no longer a twin at all: it is
`DavDispatch::discover_current_user_principal` in `bifrost-dav-core`
(`discovery.rs`), shared with `bifrost-caldav`, and this crate's
`discover_addressbook_home` calls it and keeps the addressbook-home and directory-gateway lookup
after the principal. `DavProtocol::well_known_service` names the well-known
suffix. Inside the walk one private `discover_principal(root)` runs the PROPFIND
and the `current-user-principal` decode together, returning
`Result<Option<String>, _>`, and both the well-known probe and the
configured-base leg call it. Keeping the decode at the call site is what let
this crate's former copy diverge - it parsed the probe body inside the
`Ok(response)` arm and lifted the failure with `?`, so a probe answer that
would not parse never reached the fallback predicate at all and failed the
open, while the same deployment answering an empty 207 fell back and worked.
One walk removes the second copy that could drift. It is pinned once, for both
dialects, by the dav-core tests `reference/caldav.md` names.

The predicate, `should_fallback_discovery` in `bifrost-dav-core` (`error.rs`),
is parameterized by `DavProtocol` and has one caller, that shared walk. It
falls back on the dialect's own `NotFound` resource kind, a malformed request,
a parse failure, a contract violation and a 405. The contract-violation arm
covers the redirect failures `send_raw_request` now classifies through
`bifrost-net`; they were `Request(Malformed)` and fell back through the
malformed-request arm, so reclassifying them without it would have silently
narrowed the predicate.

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
- `account.rs` - crate-private contact-only `Account` impl.
- `client.rs` - crate-private CardDAV client: discovery, `PROPFIND`,
  `REPORT`, `PUT`, and `DELETE`. Wire traffic rides `bifrost-net` through
  `bifrost-dav-core`'s `DavDispatch` (see `reference/caldav.md`, "The shared
  layer"), so DAV legs share the retry budget, per-host rate limiting,
  bandwidth metering and observability with every other HTTP protocol crate;
  scripted transcripts exercise DAV flows at the wire, below all of it, without
  a listener. DAV supplies credential policy to the shared net walk.
  Every request path classifies a non-2xx status before the body is parsed, so
  an error page can never decode as an authoritative empty report - except the
  `href_query_leg` filtered lane, which reads the raw response through
  `report_raw_response` because it must see a refused filter (400/405/501, or a
  403 naming a filter precondition) as a signal to degrade to a local match
  rather than to fail the call. It classifies every other non-2xx.
  A response body exceeding the buffered ceiling is classified as
  `Protocol(PartialResponse)` with `Attempt(Acknowledged)`, so a completed
  non-idempotent mutation reconciles instead of replaying blindly.
  Credential-bearing requests are limited to the configured base origin plus
  an addressbook-home or directory-gateway origin delegated by an authenticated principal on that
  origin. Resource hrefs, consumer-provided native ids, and a cross-origin
  principal href cannot extend that internal origin set. A delegated origin
  may never weaken the transport guarantee the configured base URL
  established: when the base URL is `https`, a discovered `http` home is
  refused admission, so discovery cannot become a downgrade channel for the
  account credential. A cross-origin `https` home is admitted, because a
  principal and an address book home on different hosts of one service is a
  real deployment shape. Discovery stages the home without changing trust;
  it is admitted only after the complete authenticated discovery succeeds,
  before the account is shared or a home request starts. Every hop runs in bifrost-net's shared walk with
  `DavHopPolicy`, re-minting credentials only after the target's complete origin
  has passed the admitted-origin gate. An unadmitted `Location` fails locally
  without dispatch. Methods and bodies survive 301/302/307/308; 303 is returned
  as data. The walk uses bifrost-net's `DEFAULT_MAX_HOPS`. A redirect the walk will not follow (past
  that cap, or a `Location` that will not resolve or is not valid UTF-8) is
  classified through `bifrost_net::into_account_error_with_throttle_scope`
  with DAV's explicit account throttle policy, matching how the transport
  classifies its own: `Protocol(ContractViolation)` with
  `Attempt(Acknowledged)`, not the `Request(Malformed)` it used to be. The
  refused hop to an unadmitted origin stays a local `Request(Malformed)`, now
  stamped with an `Acknowledged` attempt because the previous hop was answered;
  `reference/caldav.md` carries the detail, including the walk's first-hop
  origin refusal.
- `parse.rs` - XML response parsers for addressbook discovery,
  contact listing, multiget hydration, depth-0 `getctag`, and nested href
  properties. Addressbook/listing/multiget and href-valued discovery
  properties are staged per `propstat` and committed only for successful 2xx
  statuses or a missing status, which RFC 4918 requires but the parser
  tolerates as success. A status that is present but unparseable is NOT a
  missing one and refuses the propstat - including an empty-element
  `<status/>`, which reaches no text-reading arm and so used to look absent and
  commit properties the server had refused. An empty `<status/>` directly under
  `<response>` is unchanged.
  `parse_propfind_contacts` returns a `CardDavContactListing`: committed
  non-collection `entries` plus `failed` (non-collection resources whose only
  propstat failed within the 207, each carrying its member status), so the
  snapshot diff can preserve a transiently-failed resource instead of destroying
  it and the listing classifies through the same RFC 4918 s13 ladder the
  multiget lanes use. `failed_hrefs()` projects that lane onto the bare ids the
  diff guard and `Page::failed_ids` take. A response with NO
  propstat at all commits as an etag-less entry, matching the CalDAV twin:
  requiring a successful propstat dropped a bare
  `<response><href/></response>` out of BOTH lanes - not an entry, and not a
  failed href either - so the contact vanished from the snapshot and the diff
  emitted a `Destroyed` for a row the server still holds, with the failed-href
  preservation guard unable to reach it. Response parsers
  use element-stack parent checks so nested same-name properties do not
  overwrite response-level hrefs. Every text-bearing parser accepts both
  XML text and CDATA. Response hrefs are rebased against the URI of the request
  that produced the multistatus, yielding absolute native URLs at the decode
  boundary before the account layer can consume success or failure lanes. The
  base is the EFFECTIVE request URI: the DAV transport carries the post-redirect
  URL back on every response, because the redirect policy follows admitted-origin hops
  and RFC 4918 resolves against the URI that actually served the body.
  Element identity is the resolved XML namespace URI plus local name, so prefixes
  can vary while foreign-namespaced `status`, `addressbook`, or `href` elements
  remain separate from their DAV and CardDAV counterparts. DAV structural tags also
  accept unqualified spelling and the conventional undeclared `D` prefix used
  by some servers. An undeclared prefix other than `D` is left unresolved and
  never treated as DAV; a declared foreign namespace always remains foreign.
  Protocol readers use namespace-explicit href and collection-property
  variants; these also let an extension caller supply its own namespace without
  editing a name table. The original name-only helpers remain source-compatible.
  Resource identification does not depend on a `.vcf` suffix or a returned
  content type. Contact PROPFIND, addressbook-query, and multiget request
  `resourcetype`, and all of their
  success and failure lanes exclude responses known to be collections. The
  `collection` marker obeys the same commit-on-success rule as every other
  property: seen inside a `propstat` it is staged and promoted only if that
  block's status was 2xx, so a server echoing the requested prop skeleton
  (`<collection/>` included) back inside a 404 propstat cannot discard a
  contact whose own properties came back 200.
- `vcard.rs` - small vCard projection between DAV resources and
  `bifrost-types` contact cards. **Parse-in** uses caldata's `LineReader`
  for RFC 6350 line unfolding (deletes exactly one leading WSP, not the
  whole run), then a faithful quoted-parameter splitter (`split_content_line`)
  that handles parameter values containing `:`/`;`/`,` and keeps every TYPE
  value (caldata's public `get_param` exposes only the first). vCard 3.0
  bare-param shorthand (`EMAIL;WORK:`) is read as a bare TYPE value.
  Projection is fallible: a malformed body (unterminated quoted parameter,
  missing value, invalid UTF-8 in a folded run) returns a `VCardParseError`.
  Bulk listing/search route a single bad resource into `Page::failed_ids`;
  single-resource get/update surface it through `project_error` as
  `parse_error`: `Protocol(ParseFailed)` with an acknowledged attempt, deriving
  `ProviderContractViolation`, because the card is the server's answer to a
  GET. It was `local_error` (`Request(Malformed)` -> `ClientBug`), which blamed
  the caller for the server's data. Pinned by
  `an_unparseable_card_from_the_server_is_the_providers_fault`, twin of the
  CalDAV test of the same shape.
  **Serialize/patch** keeps the hand-rolled verbatim-preserving splice:
  preserved (unmodeled) lines are re-emitted byte for byte on their physical
  line groups - no unfold/refold - and only freshly emitted lines are folded
  (the 75-octet budget reserves the continuation space). Version is detected
  from the card's VERSION line so emitted TYPE/PREF and PHOTO forms match
  (4.0 `PREF=1` + `PHOTO:data:image/<t>;base64,...`; 3.0 `TYPE=PREF` +
  `PHOTO;ENCODING=b;TYPE=...`). vCard group prefixes (`item1.EMAIL` /
  `item1.X-ABLabel`) are carried onto rewritten EMAIL/TEL/ADR lines so an
  Apple-Contacts label stays bound. ADR po-box/extended components are
  preserved as leading entries of the ordered `street` vector rather than
  zeroed. The first non-empty TITLE in the same vCard group as the current
  ORG fills that organization's title. Ungrouped lines share the same default
  group. Additional titles and titles without a matching current ORG become
  organizations with empty names, preserving each job title when a user edits
  the contact. The writer emits those entries as TITLE lines, adding a vCard
  group when they follow a named organization with no title. ORG `;`-structure is preserved (the shared model lacks dedicated
  po-box/extended and ORG-component slots - a types change, out of scope
  here, would make these fully structural). The create path emits a minimal
  `N` (mandatory in 3.0). A present-but-empty value is still
  indistinguishable from absent (the shared limitation calcard also has).

  **The writers refuse what they cannot write; they never strip.** Every value
  the writers emit goes through one of three treatments. TEXT (FN, N, UID, EMAIL,
  TEL, ORG, TITLE, ADR components, NOTE) is escaped by `escape_text`
  behind `text_value`: CR and LF become the `\n` line break, so nothing injects a
  content line. TYPE parameter values (and the 3.0 PHOTO TYPE hint) are RFC 6868
  caret-encoded by `escape_param` behind `param_value`, which carries CR, LF and
  DQUOTE. URI values are not TEXT and have no escape form: the PHOTO URI goes out
  verbatim through `uri_value` (a comma or semicolon in a URL stays bare, as
  RFC 6350 requires), and the 4.0 inline PHOTO media type sits unescaped inside
  a `data:` URI; both refuse every ASCII control character, line breaks
  included. The reader still unescapes a PHOTO URI, so cards an older writer
  TEXT-escaped read correctly; that is lossless because a valid URI carries a
  backslash only percent-encoded. Tab is legal in TEXT and parameters. Any other ASCII control
  character (NUL included) has no escape form in TEXT or a parameter and is
  refused: `vcard_from_create` and `vcard_from_patch` return a `VCardWriteError`
  naming the field, which `write_error` in `account.rs` maps to a local
  `Request(Malformed)` before any write request. The value is omitted from the
  message. Before this a control character passed straight through, and the
  data URI media type accepted a line break that injected arbitrary content
  lines. Pinned by `writers_refuse_control_characters_and_still_encode_line_breaks`.
  Parameter values use RFC 6868 caret encoding in both directions, so a
  quote or newline in a parameter survives a write/read round trip. For
  vCard 4 preference ordinals, the lowest valid ordinal within each
  EMAIL/TEL/ADR group maps to the shared primary flag. The writer carries
  explicit primary flags through `PREF=1` in vCard 4.0 and `TYPE=PREF` in
  vCard 3.0, and uses TYPE for ordinary labels. The shared ADR writer has
  no mapping for separately supplied formatted postal text. Create and
  update refuse it before I/O with indexed `FormattedUnsupported` field
  violations. They also refuse a label consisting entirely of empty TYPE
  values or containing the reserved `PREF` token with indexed
  `LabelUnsupported` violations. Both use `UnsupportedReason::DataRepresentation`
  so a user can correct the submitted fields without losing address text
  or changing which entry is preferred.
- `capabilities.rs` - contact-only `AccountCapabilities`. Mutation
  reassertion is `MutationReassertion::NONE`: the account has no mail bulk
  doors.

## Account behavior

Supported contact primitives:

- `address_books_list` - `PROPFIND` depth 1 on the discovered
  addressbook home, filtering `resourcetype` entries that contain
  `addressbook`. The PROPFIND requests `current-user-privilege-set` and
  `can_create/update/delete_contacts` are DERIVED from it, as the CalDAV twin
  derives its event flags: a book whose answered privilege set names no write
  privilege is reported read-only, and one the server does not answer for stays
  unknown and is assumed writable. The three flags were hardcoded `true` for a
  long time, so a read-only shared book advertised writable and a consumer's
  capability gate passed a PUT the server was always going to refuse - the same
  defect class as the phantom book below, and one more measured divergence
  between the twins. A home enumerating zero addressbook collections yields an
  EMPTY list, never a fabricated placeholder. The depth-1 parse returns the
  home's own response too, so a home that is itself an addressbook collection
  is already mapped; an empty result therefore means a genuinely empty
  backend, and reporting it as empty lets a consumer reap stale books rather
  than chase a phantom whose queries a spec-correct server 404s. The phantom
  that used to be synthesised here also advertised
  `can_create_contacts: true`, so a consumer that trusted it and POSTed a
  vCard to the home URL earned a 404 or 405 it had done nothing to deserve.
  `bifrost-caldav::calendars_list` removed the identical shape for the
  identical reasons; the two drifted on this for a long time because neither
  side pinned it, and both are pinned now
  (`an_empty_home_lists_no_address_books_rather_than_a_phantom` and its
  CalDAV twin).
- `contacts_list` - `PROPFIND` depth 1 for vCard resources, local
  WATERMARK-cursor slicing of hrefs - sorted and deduplicated by `DavHrefKey`
  first, because
  the cursor is local and every page re-runs the PROPFIND, and DAV guarantees
  no multistatus ordering - then batched `addressbook-multiget`
  `REPORT` hydration for only the requested page. Host case, default ports and
  equivalent percent-encoded path spellings identify one candidate. The
  watermark comparison uses the same identity key even if the next response
  spells the href differently. Hydration and cursors retain an original href.
  This implements the enterprise expectation of one row per resource.
  **There is no request limit, and that is the trait's shape rather than a
  crate omission**: `Account::contacts_list` takes an address book and a page
  cursor and nothing else, so `CONTACT_PAGE_SIZE` (250) is fixed here. Letting
  a caller choose would be a published-signature change in `bifrost-types`.
  `contact_search`, whose request DOES carry a limit, uses the same constant
  only as its default. `next_cursor` carries the
  last href served, not a count into the collection, so a contact filed
  before it between two pages cannot displace the unserved remainder and one
  filed after it is served on a later page. An empty payload is a corrupt
  cursor, refused rather than read as a silent restart from the first
  contact; a watermark past every href is an empty final page that spends no
  multiget at all. The cursor is bound to its walk through a
  `bifrost_dav_core::walk_criteria` digest (`contacts_list`: the operation and
  the address book; `contact_search`: the address book and the query as
  sent), so a cursor from another book, another query or the other operation
  is refused with `AccountError::invalid_page_cursor`, the restart-paging
  signal, instead of continuing a different walk from a foreign href. The lane
  and page size are not bound, so a mid-walk degrade keeps the cursor. Every
  digest also binds the owning account, the absolute `current-user-principal`
  URL discovery resolved at open (`CardDavAccount::page_owner`; codec tag
  `dav-page-2:`), on the same reasoning and assumption as CalDAV's: two
  principals can share a book URL and see different members, and the user
  expects a cursor from another login to reload the list, not skip contacts.
  The page is re-sorted by `native_id` after hydration,
  since a multiget answers in whatever order it likes. Multiget REPORTs enumerate
  hrefs in the body and use `Depth: 0`; `addressbook-query` uses `Depth: 1`.
  A hydrated vCard that
  will not parse is recorded (by native uri) in `Page::failed_ids` via
  the pure `partition_hydrated_vcards` helper rather than silently
  dropped, so a consumer can tell a transient per-resource hydration
  failure apart from a real remote deletion and preserve the row. Books
  and cards carry `ContactCorpus::Main`; CardDAV has no auto-collected
  corpus. Multiget returns a `CardDavMultigetReport` with successful cards,
  per-resource failures, and `missing_data` (a 2xx response that omitted
  `address-data` - an absence, not a DAV failure). A wholly failed 207 with
  any non-404/410 failure is routed through normal status classification
  rather than returned as an empty page; partial failures feed
  `Page::failed_ids`.
  The depth-1 listing's own failed hrefs feed that lane too, including the
  empty-query `contact_search` path.

  Multiget is chunked and text search runs one REPORT per property, so each
  REPORT is classified independently. A query leg that reports the filter
  unsupported degrades the WHOLE lane to the listing rather than the one
  property: answering out of the properties a server happened to accept would
  narrow the search with no signal to the consumer. The shared
  `DavCollectionClient<D>::fetch` folds transport, HTTP, parse and complete-207
  failures into one `degraded` lane. Parsing is inside the leg result, so a
  malformed later body cannot discard earlier observations. A wholly failed
  later leg keeps earlier cards, and the
  worst recovery class encountered rides `MultigetFetch::degraded` into
  `Page::skipped_scopes` as an `ErrorScope::ContactCollection` entry, because
  `failed_ids` carries ids without any classification and would have lost the
  reauthorize/retry signal. A refusal with nothing usable anywhere is still
  an `Err`. Ids appear in exactly one lane: `one_outcome_per_id` drops from
  the failure lane anything that materialized in some leg.
- `contact_get` - a plain `GET` of the resource named by the contact id, with
  the validator read from the `ETag` response header and normalized exactly as
  the multiget `getetag` was, so snapshot comparison still compares like with
  like. A missing resource maps to `NotFound(Contact)` scoped to the id; the scope
  decorates the classified 404, so the server's response text and the
  acknowledged attempt survive.
  `contact_update` reads the current card through the same path. This was an
  `addressbook-multiget` REPORT against the collection DERIVED from the resource
  URL until the dav-bug-hunt round: that shape only works where the derivation
  matches the collection the server believes holds the card (nested collections
  and split principal namespaces break it), a `Depth: 0` multiget against a
  derived parent that is not a collection is a 404/501, and some servers reject
  absolute-URI hrefs in a multiget body. The multiget's only advantage was
  carrying the etag in a prop, which the header supplies. CalDAV's `get_event`
  had the simpler shape all along, so this was another measured divergence
  between the twins; pinned by
  `contact_get_addresses_the_resource_with_a_plain_get`, which asserts the
  method and URL against the request transcript.
- `contact_create` - creates a vCard 4.0 resource with a UUID-backed
  `.vcf` path using `PUT`. The UID is the bare UUID; the extension belongs
  only to the resource path, matching CalDAV's separation of identity and name.
  Existing UIDs, including values ending in `.vcf` created by earlier versions,
  are preserved verbatim on updates and moves. Users expect those operations
  to retain the contact's identity in other clients, so no UID migration runs.
- `contact_create_preflight` - the create's own pre-I/O preparation
  (`CardDavAccount::prepare_create`: book resolution, the directory refusal,
  the field violations, then the vCard encoder, which can refuse what the field
  checks pass) with no request; it discards the identity it mints. The DAV
  dispatcher's outbound-target admission runs only when a request is sent, so
  a preview that passes can still be refused there.
- `contact_get` and every card read report the inline photo as a
  `ContactPhotoState`: a whole vCard was read, so it is `Absent` when no PHOTO
  holds inline data (a URI-only PHOTO is `photo_url`), `Present` for the last
  decodable one, and `Unavailable` when a PHOTO could be neither a URL nor
  decoded and none could.
- `contact_update` - fetches the current resource to preserve its content and
  applies `ContactPatch`. `expected_version: Some(ServerVersion::ETag(...))`
  sends the caller's strong validator as `If-Match`, accepting the unquoted
  strong ETags returned by DAV reads. A stale validator produces
  `ConcurrencyConflict`. Weak validators and other token kinds are refused
  as `Unsupported`; they never degrade to unconditional writes. With no caller
  version the existing fresh-read strong ETag guard is retained. With a caller
  version the fresh read supplies content only.
  Versioned relocations are refused before I/O because the MOVE fallback
  cannot preserve the guard across its multiple writes. Capabilities advertise
  `MutationConcurrency::ExpectedVersion` for this update door and
  `contact_delete_if_version`. The conditional delete door validates a strong
  caller ETag before I/O, sends `If-Match` without fetching a replacement, and
  maps 412 to `ConcurrencyConflict`. It reports a missing resource as an error;
  ordinary deletes and conditional deletes with no version retain the existing
  already-gone success policy.

  **A cross-address-book move is PERFORMED**, by the same machinery and with
  the same guarantees as `bifrost-caldav::event_update`; see
  `reference/caldav.md` for the MOVE-then-fallback sequence, the `Overwrite: F`
  and credential-gated `Destination` rules, the typed partial-commit
  record on a failed cleanup leg, why a move-only patch issues no content
  write, and why edits riding a move, and the fallback's source delete, apply
  only over the exact body that was read. The contact id is the resource URL, so
  a move gives the contact a new id, and `contact_update` returns it in
  `ContactUpdated`: an Outlook user who moves a contact keeps working with it,
  rather than waiting for sync to surface a destroy plus a create. The id is
  the URL the resource was last written at (`DavCollectionAccount::relocate`):
  the effective URL of the content PUT or the fallback's copy PUT, else the
  `Destination` the answered MOVE hop carried, as rewritten across redirects.
  An in-place update returns the id the caller passed. The id addresses the
  contact; a later sync may spell its href differently, as with
  `contact_create`.

  This crate refused the relocation until dav-B11 and, unlike its CalDAV twin,
  never pinned the refusal - so the behaviour change broke no test here. Both
  halves are pinned now
  (`contact_update_moves_across_address_books_and_updates_in_place_otherwise`
  and `a_contact_move_without_server_move_support_copies_then_deletes`). That
  gap is another measured divergence between these two crates.
- `contact_delete` - deletes the DAV resource. A target already gone (404 /
  410) is a success with no validator, and the DELETE replays after a
  mid-flight drop; the ruling is in `reference/caldav.md`, "DELETE is
  replayable".
- `contact_search` / `contact_autocomplete` - non-empty searches issue
  CardDAV `addressbook-query` text-match `REPORT`s over eight common vCard
  fields, including ADR postal addresses, asking for `getetag` ONLY.

  **The filter runs on the server, and the page is sliced before anything is
  hydrated.** Requesting `address-data` there is what made this lane
  O(collection) per page. The union of the eight legs is a PREFILTER over
  candidate hrefs; `contact_matches` over the hydrated page is the authority on
  what the page finally carries. The two are not the same predicate - the local
  match reads PROJECTED fields and folds case with Rust's full Unicode rules,
  where `i;unicode-casemap` sees raw vCard properties - and the decision is to
  keep the server side wide and narrow locally, because the reverse direction
  drops matches silently. A page is therefore allowed to be short, or empty,
  while still carrying a cursor.

  **An all-refused candidate 207 is classified, not served as an empty page.**
  The listing failure lane carries each member's status, so the candidate leg
  runs `bifrost_dav_core::classify_207` exactly as the multiget report does and
  a wholly refused query reaches the consumer with its recovery class. That
  member status is `member_status_code`, so a response whose every propstat
  failed reports the first refusal that is not a 404/410, and document order
  only among the missing-property answers. A member
  refused BESIDE members that answered stays a per-id failure on `failed_ids`
  and the page is served. `reference/caldav.md` carries the reasoning; both
  sides are pinned by
  `an_all_refused_query_207_classifies_rather_than_serving_an_empty_page` and
  `a_partly_refused_query_207_still_serves_the_page`.

  **A server that will not run the filter degrades rather than failing**, by
  the shared `bifrost_dav_core::filter_unsupported` rule
  `reference/caldav.md` documents (400, 501, 405, or a 403 naming a filter
  precondition; never a bare 403, never a 401). The degrade lane is the depth-1
  listing - the same walk `contacts_list` and the empty-query lane take - and
  all three sources produce the same `HrefQuery` and run through the same
  `hydrated_contacts_page`. The key is always the resource href, which is also
  the contact's `native_id`, so a search that degrades mid-walk neither
  re-serves nor skips.

  Candidates are sorted (and deduped, since the eight legs name a resource once
  per property it matched) before slicing, so page order is stable while the
  remote result set is unchanged, and the cursor is the href of the last
  contact served. `estimated_total` is the candidate count. A `limit` of zero
  is honored as an exhausted page - no items, no continuation - rather than
  clamped up to one (which served a contact the caller asked not to receive)
  or emitted as an empty page naming its own watermark again (which loops a
  cursor-following consumer forever). The CalDAV twin pins the same rule.
  Contact search answers a zero `limit` after the cursor checks and before
  any request, so that page carries no `estimated_total` and no discovery
  failures: nothing was searched (the cross-provider rule in
  `reference/types.md`, "Paginated results").

  **An OMITTED `limit` defaults to `CONTACT_PAGE_SIZE` (250).**
  `contact_search` with `limit: None` serves at most 250 candidates and carries
  a `next_cursor` for the remainder, so a consumer that omits the field still
  walks the collection a page at a time. `bifrost-caldav`'s `events_in_range`
  and `event_search` do the same with their own `EVENT_PAGE_SIZE`; the twins
  handle both an omitted and an explicit limit alike. Every page
  reruns the remote search, so `failed_ids` reports what that page's fetch
  observed - a resource that only starts failing on page three is news on
  page three, and one failing throughout is named on every page. The lane is
  a per-page set, not a running tally. Empty search takes the same walk
  `contacts_list` does - page the depth-1 listing, multiget only that page's
  hrefs - differing only in where the page size comes from, so match-all
  behavior is preserved without re-hydrating the whole address book per page. This is the *personal* corpus only; the separate directory path below
  never enumerates these books or filters matches locally.

## Directory gateways

`CARDDAV:directory-gateway` and the `CARDDAV:directory` resourcetype marker
come from **draft-daboo-carddav-directory-gateway-02**, not RFC 6352.
The principal PROPFIND requests `directory-gateway` alongside
`addressbook-home-set`. The plural href extractor reads all successful
property values, resolving them against the effective response URL. There is
no context-root fallback. Discovery returns home plus gateway URLs without
changing trust; `open_with_client` stages admission after authenticated
discovery, then also recognizes directory-marked collections in the home
listing. A listing marker never delegates an origin: it becomes searchable only
when its origin is already trusted through the configured base or principal
discovery. Only the principal's home-set and directory-gateway properties may
extend the origin set. Principal-advertised directory exclusions are seeded
before the first home listing. An admitted home inside such a directory is not
enumerated: it contributes no personal book or default, while bounded directory
lookup remains available. This does not bypass origin refusal for an unadmitted
or downgraded home. HTTPS accounts refuse HTTP delegation, including gateways. Refused
gateways do not enable `pim_methods.directory_search`. Admitted URLs are sorted
and deduplicated by DAV URL identity, including equivalent encoded spellings.

Gateways are read-only lookup scopes, never personal address books, defaults,
or discovered sync scopes. Advertised gateway URLs and directory-marked
collections are remembered for exclusion even when origin admission refused
them. Origin trust, search gateways, capabilities, defaults and the candidate
sync-scope URLs remain open-time snapshots. Scope discovery omits candidates
that later join the monotone refusal set. The refusal set is MONOTONE: every
advertised or marked directory at open, plus every successful directory marker
observed in a later home listing. Markers can add exclusions but cannot remove
one until reopen, even if a later listing omits the marker or collection.
Tightening personal-read and write eligibility is safe live; widening credential
trust or the searchable surface requires authenticated rediscovery on reopen.
Later observations never admit origins or enable directory search.
Create destinations, update sources, relocation destinations and delete
targets inside a gateway return classified Unsupported before any request,
including the GET preceding an update. Membership compares resolved URL
ancestors by DAV identity (same origin and whole path segments), ignoring
query strings; a similarly prefixed sibling path remains writable.

`DavDispatch` invokes the `DavRequestGuard` hook before every wire hop,
checking both the request target and any Destination header after redirect
rebasing. CardDAV installs this hook when the client is constructed. It shares
the monotone directory set with the Account preflight doors. EVERY method and
operation targeting a known directory is refused by default. There is exactly
one exemption: a `DirectorySearch` REPORT whose target is exactly an admitted
search gateway from open. A GET, a gateway descendant, or a later-observed
directory is not exempt, even under the DirectorySearch operation. New
operations need no entry in a guard list to be protected. CalDAV installs no
directory guard.

This covers update pre-fetch GETs, personal reads, sync, discovery and writes,
as well as redirected targets and rebased destinations. A directory refusal
has an Unsupported cause with `ErrorScope::DirectoryGateway { url }` identifying
the refused target. A refused later hop preserves Acknowledged attempt evidence
for the preceding answered redirect; the refused hop is never sent. If the
logical write is unreplayable and an earlier redirect response may have followed
a committed request, the overall error is `Protocol(PartialResponse)` and
requires reconciliation, with the Unsupported refusal retained in its cause
chain. Replayable requests keep the Unsupported classification.

At the establishment, inventory and changes boundaries, a directory refusal is
translated to `SyncState(ScopeRevoked)` with the ORIGINAL cursor scope and
operation, deriving `Engine(DisableScope(scope))`. The collection is no longer
eligible for personal contact sync: retrying or downgrading a strategy cannot
make directory enumeration appropriate. Quarantining that scope stops the
walk without restarting the account or retrying forever. Inventory emits only
Terminated, with no personal entries, coverage or checkpoint; changes emit no
personal changes or checkpoint. Redirect evidence survives the translation,
and a redirected directory URL never replaces the original scope being
retired. The inventory/establishment snapshot preflights its collection before
requesting the home, and the per-hop guard also catches a directory learned
from that very home response before any member enumeration.

Personal `contacts_list`, `contact_get` and `contact_search` reject known
directory URLs with classified Unsupported before any request, using the same
resolved URL ancestry rule. This includes cached/default ids after a marker.
Directory results are available only through bounded `directory_search`.

`directory_search` is enabled only with an admitted gateway. A false capability
returns Unsupported before cursor validation or I/O. `directory_enumerate`
stays false: empty or whitespace-only queries return Unsupported. A supplied
cursor returns local `Request(Malformed)` because this endpoint has no paging.
An omitted limit defaults to 250; zero returns an empty complete page locally.
If an account has the capability enabled but no admitted gateways, the search
returns `Internal(InvariantViolated)` instead of panicking. Opened accounts do
not create this state; the guard makes a broken internal construction visible.

A non-empty query issues one depth-1 REPORT per gateway. RFC 6352 governs
`addressbook-query`, `text-match` and truncation: the body requests
`address-data`, has an `anyof` filter over FN, EMAIL, N and NICKNAME with
`i;unicode-casemap` / `contains`, and sets `C:limit/C:nresults` to the caller's
limit. Transport, XML escaping, effective-URL href resolution and vCard
parsing are shared with the contact lanes. Filter refusals (400/405/501, or
403 naming a filter precondition) return Unsupported; other refusals retain
normal status classification. There is no enumerate-and-match fallback and no
`contact_matches` pass.

A response-level 507 for the REPORT request-URI inside a 207 is consumed before
ordinary per-resource classification, with or without
`DAV:number-of-matches-within-limits`: rows survive and `Page::truncated` is
true, never QuotaExhausted for that collection marker. A resource-level 507
still follows ordinary classification. Local overflow beyond the global limit
also sets `truncated`. Every result has `next_cursor: None` and
`estimated_total: None`; terminal does not imply exhaustive. Unparseable cards,
missing address-data and refused resources use `failed_ids`; email-less cards
are skipped.

Directory projection is dedicated to `DirectoryCard` with provider CardDav.
The preferred non-empty email is the key (lowest valid v4 PREF, or v3 preferred
flag, with provider order breaking ties); extra non-empty emails and phones
remain in provider order. Title is the first non-empty parsed TITLE in wire
order, independently of how the personal contact projection associates titles
with organizations.
Company is the first structured ORG component;
department joins later non-empty components with `; `. Escaped semicolons stay
inside their original component. The personal `ContactOrganization.name`
projection still joins components into its single string field, and its writer
still cannot distinguish a literal semicolon from a structural separator.
That existing personal-contact representation is unchanged by this directory
path, which retains the original components separately.

Gateway fan-out uses ordered buffering with at most four REPORTs in flight per
call. Merge order is lexical gateway URL, then response order; first wins.
Deduplication uses only the primary email after trimming and Rust Unicode
lowercasing; aliases do not deduplicate distinct rows. The limit is global.
One failed gateway produces a `SkippedScope` naming
`ErrorScope::DirectoryGateway { url }` while other successful gateways remain
usable (even an empty successful gateway counts). If all gateways fail, the
worst recovery error is returned. Skipped scopes and failed ids independently
signal missing observations; `truncated` specifically signals a result limit.


CardDAV maps ADR postal addresses through the shared `ContactAddress`
model and inline PHOTO data through shared `ContactPhoto`, accepting both
the vCard 3.0 `PHOTO;ENCODING=b` form and the vCard 4.0 `PHOTO:data:` URI
form on read and emitting the form matching the card's version on write.
When several inline PHOTO values appear, the last decodable one wins.
Malformed values are ignored so a contact keeps its usable picture.
A patch to `photo` replaces or clears the inline representation, while a
patch to `photo_url` replaces or clears the URI representation. Untouched
PHOTO lines retain their original parameters and folding, so editing one
representation preserves the other.

Cursor support is contact-only. `discover_cursor_scopes` returns one
`CursorScope::FolderType { folder: FolderId(collection_href), ty: ObjectType::Contact }` per discovered address book,
and NOTHING when the home holds no collections - an empty walk is an empty
backend, and a fabricated home scope would point every cursor and inventory
request at a 404. Scope discovery uses cached collection URLs and sends no
request, so its `bytes_in` is zero.

`discover_topology` reports one namespace in the `carddav` family with
key `configured`, scoped to the engine account. That binding identifies the
configured CardDAV lane across opens, independent of the resolved home URL.
The provider declares the family authoritative because it knows its configured
lane. An enumerated empty home is complete. Refused resource types and
unusable collection hrefs leave the namespace incomplete. An advertised
directory used as the home is also incomplete because personal enumeration is
skipped. Partial discovery still lists known collection scopes under their
absolute DAV hrefs. Additional advertised homes outside the selected
home leave the lane incomplete.

A live poll certifies a checkpoint-bearing `CaughtUp` after a fresh matching
collection ctag or a complete href listing and diff. Refusals and empty
listings that the live diff treats as unobserved yield no frontier. The certificate covers continuation from the installed cursor.
Consumer rebaseline enumerates the installed cursor's collection URL, including
for legacy type scopes. One complete listing supplies the full-scope inventory
and the href/etag baseline for the replacement change cursor. The inventory
page carries no checkpoint. Only complete `Done` hands back the replacement
cursor, so the next live poll can report a deletion of an href first seen
during repair. A member refusal terminates the repair. The replacement
starts without a ctag so the first live poll compares hrefs even if its tag
matches the one sampled before the repair listing.

`establish_initial_cursor`
builds a hybrid cursor from the address book URL, the collection
`getctag` when present, and a sorted href/etag snapshot. `changes_stream`
first runs a **ctag short-circuit**: a cheap depth-0 `getctag` PROPFIND
(`client.collection_ctag`) resolves the collection's current tag, and when
that matches the prior cursor's it emits an empty batch and carries the
cursor forward, skipping the full depth-1 PROPFIND + diff. Otherwise it
polls the current snapshot and diffs hrefs/etags. Full WebDAV
`sync-collection` parity with CalDAV is a named follow-up.

Establishments overlap through the shared establishment seeds
(`bifrost_dav_core::establish_seeds`; the rules are in `reference/caldav.md`,
"Establishment seeds"): once a second distinct address book establishes
within 60 s of open, the next address books' snapshots are fetched ahead,
bounded to four unclaimed. A seed is read earlier than its establishment, so
the establishment rechecks the monotone directory guard before answering
`Ready`: a directory marker observed since the seed's read still refuses the
book, as a direct fetch would.

The poll resolves the ctag **at most once**, and hands the value it already
has to the snapshot as `CtagSource::Known` rather than letting the snapshot
re-derive it. `contact_snapshot` takes a `CtagSource` for exactly this
reason: `Collection` reads the selected collection at depth 0, while `Known`
spends no request. Cursor establishment and inventory use `Collection`, so
their ctag request scales with the selected address book rather than the size
of its home. That request asks for both `getctag` and `resourcetype`; a
CardDAV directory marker is observed by the monotone directory guard before
the following contact listing is sent. The depth-1 home walk remains in
`address_books_list`, where enumerating every address book is the requested
operation.
Re-deriving it from the home made a changed-ctag poll cost three round trips
where two suffice, and that third request grows with the number of address
books rather than staying one collection wide. CalDAV now reads the collection
token with depth 0 during establishment and inventory as well. Both account
types keep token discovery scoped to the collection; CardDAV separately uses
its depth-1 home response when it needs to enumerate address books.
`poll_snapshot_never_relists_the_address_book_home` pins it against the
request transcript.

The depth-0 request is issued whether or not the prior cursor carried a
ctag. Reading the selected collection directly can seed a missing ctag even
when that collection does not appear in the depth-1 home listing. When the
server omits the tag, the snapshot keeps `None` and falls through to the full
listing and diff. The PROPFIND-snapshot diff is hardened against
destroy-everything failure modes: an empty multistatus against a populated
prior snapshot suppresses the mass-delete (treated as "no observation"),
and any href in `current.failed_hrefs` is preserved rather than destroyed.
The snapshot diff and failed-href guard index temporary `DavHrefKey`
equivalence keys, retaining an existing native href when a listing changes only
its URL spelling. The keys never replace ids in cursors, hydration or inventory.
Path segments in those keys are compared as decoded bytes. Encoded valid UTF-8
matches its literal spelling, while distinct invalid UTF-8 octets remain
distinct resources.
The checkpoint preserves the prior entries and etags for both no-observation
shapes while retaining the prior ctag. The shared snapshot helper returns an
`Observation`; only complete observations advance tokens. Initial snapshots
with refused members carry no ctag, so subsequent polls repeat the listing
rather than short-circuiting. An incomplete poll retains its prior ctag and
retries while the remote ctag differs.
This deliberately means a genuine delete-all is not reported on that poll or a
later empty poll, since the empty observation remains ambiguous.
`inventory_stream` emits contact inventory entries with ETag fingerprints for
the same collection scope and reports full coverage of that address book. A
listing with refused members fails the inventory before emitting entries,
coverage or a checkpoint, using the member status classification.
`bytes_in` in inventory and changes batches comes from a fresh stream-local
`DavByteTally` on the client's cloned `DavDispatch`. Each net send records a
`RequestByteCounter` before DAV decodes or classifies its result; each batch
takes and clears the tally. This includes the depth-0 collection metadata and
contact listing in inventory, the `getctag` response even for an unchanged
poll, any subsequent listing, and retry, redirect and 401 bodies. These are
fetched HTTP body octets, not decoded XML lengths or an account-wide meter
delta; concurrent streams have
separate tallies. Cloned clients share the live directory guard, so observing a
directory marker in one stream still tightens access for every client view.
Legacy `CursorScope::Type(Contact)` calls remain accepted for compatibility,
target the default address book, and report only a `carddav` provider region.
The CardDAV cursor payload is version 2. Version 2 records the request-relative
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
Cursor entry counts are checked against the remaining payload before
allocation. Multiget response hrefs are rebased onto the same resolved
absolute native-id namespace the snapshot, inventory, and changes lanes
use, `failed_ids` included, so a path-only href from the server cannot
give one contact two ids.

All mail, filter, blob, push subscription CRUD, calendar, and settings methods return
`AccountErrorKind::Unsupported` stamped with `Protocol::CardDav`.
`push_lanes` is empty. Every lane passed to `push_stream` fails with
`Internal(AccountContract)` because this account has no push lane.
`scope_lifecycle_stream` emits no events and stays pending until `close()`.
Closing wakes admitted lifecycle subscribers; new subscriptions through the
factory-returned gate terminate with `AccountClosed`. Repeated close calls succeed.
`set_priority` and `set_bandwidth_cap` forward to `client.net()`, the crate's
`AccountNet` handle, so DAV traffic is scheduled and metered like every other
HTTP protocol crate's. A CardDAV leg composed into an IMAP-shaped account is
handed that account's own `AccountNet` at construction, so it shares the
account's priority, bandwidth meter and cap rather than running unmetered
beside them.

## Sync scope is per address book

All three sync lanes resolve their collection from the folder scope returned by
discovery. An account with three address books therefore has three independent
cursors, inventories, and change streams. The default address book URL remains
the fallback for PIM calls that omit an address book and for legacy type-scoped
cursor calls; it no longer limits discovered sync coverage. Standalone and
IMAP-composed opens consequently have no collection-limit skip entries.

The default is `Option<String>`, and it is `None` when the addressbook home
enumerated no collections. It is deliberately NOT the addressbook home in that
case, for the reasons `reference/caldav.md` gives for its twin: an empty walk
means an empty backend, and addressing the home would send every
collection-less call to a resource a spec-correct server 404s. A call that names
no address book against such an account fails locally with `Request(Malformed)`
-> `ClientBug` before any I/O.

Only the doors taking an `Option<AddressBookId>` reach the default at all -
`contacts_list`, `contact_create` and `contact_search`. `contact_get` and
`contact_update` derive the collection from the resource's own URL via
`bifrost_dav_core::url::parent_collection_url`, which answers for every id that
resolves absolute, so their fallback to the default is unreachable in practice
and kept only as a total match arm.

`open` delegates to `open_with_client` so the whole discovery-to-account path
can be driven against a scripted transport. Both halves are pinned -
`an_empty_home_leaves_no_default_address_book` and
`an_empty_discovery_opens_an_account_with_no_default_address_book`, the latter
being the one that bites if the home fallback is reintroduced at the call site.

Multi-leg addressbook multiget and the eight property-specific text-search
REPORTs are dispatched concurrently, bounded to `MULTIGET_LEG_CONCURRENCY`
in-flight legs and dispatched in order. This is a per-call local policy for
one input-sized fan-out. No account-wide DAV bound exists because no server
advertises one and nothing needs one yet; bifrost-net's `ConcurrencyLimit`
is available if one is ever wanted. Watermark continuations still re-run search
so each page reflects a fresh server observation and carries that observation's
failure lanes.

## The shared layer: bifrost-dav-core

The protocol-neutral half of this crate lives in `bifrost-dav-core`, a private
shared crate. Nothing published moved. See `reference/caldav.md` for the full
inventory of what was extracted (including the shared "Observation and refusal
decisions": empty-listing preservation and unreadable-refusal handling) and the shared collection kernel. `CardDavDialect::DAV` binds dispatch/status
classification to `DavProtocol::CardDav`, pinned by
`every_error_this_crate_mints_is_stamped_carddav`.

`CardDavClient` is a newtype over the shared `DavDispatch`, which owns the HTTP
client, credentials, the admitted-origin credential gate, the per-hop net
policy and the generic WebDAV verbs. Native-id resolution is
shared too: `DavDispatch::resolve_url` returns an absolute HTTP(S) href verbatim, lets a
root-relative href replace the base path per RFC 3986, and resolves a relative
href UNDER the configured base path rather than beside it. `reference/caldav.md`,
"How `resolve_url` turns a native id into a request URL", carries the rule and
the trailing-slash reason it depends on.
`CardDavCredentials` and dispatch's `DavCredentials` alias
`bifrost_net::credentials::HttpCredentials`. Password fields use
`bifrost_sasl::Secret`; use `password.into()` in variant literals or
`basic(username, password)`. Clones retain zeroizing storage and live bearer
sources. HTTP credentials use the same Password/OAuth2 variants with a unit OAuth
identity. `basic` and `bearer_source` construct them without inventing a SASL
authorization identity for bearer-only requests.
Net owns both credential surfaces, and DAV retains its coordinated storage
boundary and credential-origin admission.

Shared DAV request/response/body records and the configured base use `DavHref`, retaining
the native spelling and a parsed target together. Only absolute HTTP(S) targets
can dispatch, and net receives that parsed target after credential admission.
`DavHref::key` shares `DavHrefKey` equivalence; native ids and cursor/XML strings
retain their original spelling so an enterprise user's contacts keep their
identity across the representation change. CalDAV's shared-layer reference
describes the transport boundary.

Replay policy uses the shared net resolver through DAV. Reads use Idempotent,
create-PUT and MOVE use Never, and other vCard PUTs use
IdempotentUnlessConditional. Versioned DELETE is Never; unconditional DELETE
uses IdempotentUnlessConditional and absorbs gone targets. Conditional updates
must read back after ambiguity rather than replay into a false caller-version
conflict. Self-fetched validators pay the same accepted read-back cost.
Net narrows possible-commit failures and `dispatch_once` also stamps DAV-minted
failures. Ambiguous retryable statuses (including 503) stop before another
write; the proven refusals of `bifrost_net::is_proven_refusal` (401, 429, 405,
501) are not ambiguous. DAV selects client refusals and 501 as data, and checks
earlier outcomes with net's ledger before consuming an unreplayable failure.
A terminal 412 after a proven 401/429 refusal is a conflict. An earlier possible
commit requires reconciliation for MOVE, create-only PUT and conditional update
PUT when the final hop returns 405/501. A final success also requires
reconciliation if an earlier hop may have written to a distinct target. The
scope identifies the effective candidate when that hop may have committed.
Standalone creates use the minted URL if the dispatcher has no scope. Read
back the candidates before retrying to check for duplicate contacts or edits
to another contact. See [CalDAV's shared write rules](caldav.md#the-shared-layer-bifrost-dav-core).

Relocation returns Before, MovedThenPut or CopiedThenDelete progress.
Committed Moved/Copied steps are Blocking and name their source and destination.
If the post-MOVE edit needs reconciliation, the Updated primary retains all
candidate subjects alongside the committed MOVE.
The unchanged leaf supplies Application::from_leaf, recovery, hints and evidence.
Retryable leaves project CheckTarget and ObserveOnly without dedupe; terminal
and auth/permission leaves preserve their class and historical effects.
Pinned by the create, conditional update, unconditional update, versioned delete,
gone-target delete and relocate transcript tests in `client.rs`.

The 207 parser and the polling cursor were both collapsed into that shared crate
too; `reference/caldav.md`, "The 207 parser, collapsed" and "The polling cursor,
collapsed", is the description. What this crate supplies is two `PropSet`
implementations - `AddressBookProps` (`<addressbook/>`, `<directory/>`, the privilege markers,
`displayname`, `getctag`) and `ContactProps` (`<collection/>`, `getetag`,
`getcontenttype`, `address-data`) - plus its entry constructors. Every listing
lane runs through `bifrost_dav_core::parse_multistatus`: address-book discovery,
the depth-1 contact PROPFIND, and the `addressbook-multiget` /
`addressbook-query` REPORT. The depth-0 `getctag` read uses the same 207 driver and accepts a tag
from the selected collection's response. The snapshot codec, diff,
inventory projection and watermark slicer (`slice_after_watermark`) are the
shared ones. `CardDavDialect` supplies the `CDAVCTAG1` magic and payload version;
`DavCollectionAccount<D>` owns cursor validation and errors. `CardDavFailedResource` and `MultigetOutcome` are now aliases of
the shared `FailedResource` / `MultiStatusOutcome`, and both member lanes
classify through the one `classify_207`.

The collapse closed one drift on this side: `<addressbook/>` was accepted as a
resourcetype marker no matter where in the prop bag it appeared, where the
CalDAV twin had always required its `<calendar/>` marker to sit inside a
`<resourcetype>`. An `<addressbook/>` named inside `<D:owner>` or a server
extension therefore minted a phantom address book. Both sides now guard, pinned
by `addressbook_element_outside_resourcetype_does_not_mark_a_collection`.

`not_found_error` still decorates the classified 404 with an `ErrorScope`
naming the contact and keeps redacted response body-size evidence. CalDAV's no-VEVENT case builds
its own missing-event cause. Shared PUT and unconditional DELETE return response
ETags, so CardDAV retains the validator while CalDAV's delete wrapper discards
it. Conditional deletes retain caller preconditions and missing-target errors.

## Collection dialect boundary

The dispatcher, 207 parser, collection batching and partial-result aggregation,
conditional CRUD, cursor envelopes, inventory/change streams, paging, lifecycle
and relocation are shared with CalDAV through `DavCollectionClient<D>` and
`DavCollectionAccount<D>`. Fixes to these mechanics belong in dav-core.
CardDAV supplies `CardDavDialect`, vCard projection, query syntax, discovery
properties, the monotone directory guard and the ctag polling hook. CalDAV
supplies its iCalendar projection, scheduling and sync-collection drain.
Common mail/compose/settings refusals are generated once by
`dav_unsupported_account_methods!`; domain-specific unsupported methods remain
beside their supported counterparts in each crate.

The shared hydration path pages resource hrefs before fetching. It merges
listing, transport and projection failures, removes materialized hrefs from the
failure lane and preserves classified skipped-scope errors. Dialect projections
supply contact native ids or expanded event ids for final item ordering. Cursor
bytes and public factory behavior remain unchanged.

## Related providers

The IMAP account composes `bifrost-carddav` when configured with
`ImapAccountConfig::with_carddav(CardDavConfig)`. JMAP, Google
People, and Graph expose their own native contact primitives through
their Account impls. Calendar DAV support is separate in
`bifrost-caldav`; this crate remains contact-only.

## Unsupported error construction

Contact relocation with a caller-supplied version guard carries
`UnsupportedReason::ConditionalRelocation`: the relocation path cannot preserve
that precondition. It retains the existing Unsupported(ContactUpdate) refusal.

Local refusal helpers use `AccountError::unsupported` through the shared error
funnel, retaining their provider, scope and diagnostic decoration.
`Account::protocol` returns `Protocol::CardDav`, including for inherited
default-method refusals.

## Shared content lines and typed DAV decoding

`bifrost_dav_core::content_line` owns the 75-octet UTF-8 folding, TEXT
escaping and unescaping, RFC 6868 parameter encoding and decoding, TEXT and
parameter validation, and the shared `WriteError`. Both projections call these
functions directly. URI validation and iCalendar's nonempty raw-value checks
remain local because their value grammars differ. Unwritable controls are
refused before I/O rather than stripped: the saved value must match the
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

Each discovered address book has an independent sync scope. A failed standalone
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

DAV discovery qualifies collection scopes with `ObjectType::Contact` using
`CursorScope::FolderType`. The type separates collections from IMAP mailboxes
and the other DAV dialect even when their strings match. Legacy bare folder
and type scopes remain accepted; collection-qualified cursors validate the
payload URL and report full coverage just like legacy folder cursors.

Non-HTTP(S) scheme-like native ids passed to `DavDispatch::resolve_url` are
relative path text beneath the configured base, matching CalDAV. Users expect
such resources to stay in the configured DAV collection, not select another
transport. HTTP(S) scheme recognition is case-insensitive.



The shared `AccountOperation::skips_absent_target` returns false for `ContactUpdate`
and `ContactDelete`. Updates and conditional deletes preserve failures, including
missing destinations: an Outlook user needs to know that an edit was not applied.
Unconditional delete conforms too: a contact absent before the request is
`NotFound`, while a 404 after an earlier attempt that may have committed is
reported deleted (the DELETE ruling in `reference/caldav.md`, shared through
`collection::DeleteOutcome`). Updates without a strong validator send
`If-Match: *` (`PutCondition::IfExists`), so a contact deleted after it was read
is reported `NotFound` rather than recreated. A precondition makes the PUT
unreplayable under `IdempotentUnlessConditional`, so a weak-tag update dropped
mid-flight reconciles like a strong-tag one instead of replaying; an explicit
`PutCondition::None` write keeps its replay.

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

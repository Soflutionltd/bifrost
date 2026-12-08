# Reading DAV Multi-Status and content lines

This page covers how dav-core reads a Multi-Status (207) body into per-member
outcomes and decides whether the body as a whole is usable, plus the shared
XML decoding primitives and the iCalendar and vCard content-line encoder. What
a usable listing means for a sync snapshot is on
[collection.md](collection.md#observation-decisions); what a 207 proves for
PUT, DELETE and MOVE is on [writes.md](writes.md).

## The parser

`bifrost_dav_core::ResponseParts<P: PropSet>`, driven by
`parse_multistatus(xml, &mut sink)` against a `MultiStatusSink`, is the one
propstat state machine. It replaced two hand-mirrored copies whose drift
produced eight recorded defects. Each dialect supplies only a `PropSet`
(which properties it stages and how a successful propstat merges them) and
its entry constructors. Every listing lane goes through it: depth-1 PROPFIND,
the multiget and query REPORTs, CalDAV's `sync-collection`, and collection
discovery. The depth-0 token reads (`sync-token`, `getctag`) share
`parse_collection_property_in_namespace`, and the principal and home-set walks
share `extract_href_property_in_namespace` and
`extract_href_properties_in_namespace`. Single-valued discovery properties
use the first href; plural ones return every href.

`ResponseParts<P>` owns everything that is not a property name: whether a
`<response>` is open, its `<href>`, its response-level `<status>`, which
propstats succeeded and which failed with what code, the staged-versus-
committed split, and the lane decision. Its rules:

- **Commit on success** (`staged_mut`, `marker_mut`, `commit_propstat`): a
  property is read into a staged bag and promoted only when its own propstat
  answered 2xx. An absent status is success, as servers omit it although RFC
  4918 requires it; a status that is present but unreadable, including an
  empty `<status/>`, is a refusal. This makes a multi-propstat response
  order-independent: a value inside a refused block is never adopted, and a
  trailing refused block never retracts what a successful one supplied. The
  `collection` marker follows the same rule, so a server echoing the prop
  skeleton inside a 404 propstat cannot discard a resource whose own
  properties came back 200. A successful propstat admits a resource despite
  refused optional properties.
- **Lane** (`entry_href`, `failed_href`): a response whose only propstat
  failed is a failed href, not an entry. A response with no propstat at all
  commits as an etag-less entry, because dropping a named resource out of
  both lanes makes the snapshot diff destroy something that exists.
- **Multiget lanes** (`fetched`, `failed_resource`, `missing_data_href`),
  including the collection exclusion and the worst-failed-status rule below.
  A failed response cannot also yield fetched data or enter the benign
  missing-data lane.
- **Listing failures** (`failed_member`): an href paired with
  `member_status_code`. Listing and multiget lanes therefore both produce
  the shared `FailedResource` and both feed `classify_207`.

Element-stack parent checks keep nested same-name properties from
overwriting response-level hrefs or propstat status. Every text-bearing
reader accepts XML text and CDATA. Resource identification depends on
neither a file suffix nor a returned content type: listing, query and
multiget requests ask for `resourcetype` and exclude collection responses.

### Member status precedence

`member_status_code` decides a member's status. A response-level status wins
(RFC 6578 reports a removed member as a response with its own 404 or 410 and
no propstat); an empty or self-closing response-level status is an
unreadable refusal. Below that, any successful propstat makes the member
successful, and only a response whose every propstat failed reports a failed
code. A propstat 404 is a per-property miss that servers send for any
requested property they lack, so reading it as the member status would destroy
a live resource.

The failed code comes from `worst_failed_status`, shared with
`failed_resource`, with two rungs: the first refusal that is not 404 or 410,
else document order among the missing-property answers. It is not a numeric
maximum: 404 and 410 are the only codes `FailedResource::is_missing_resource`
reads as benign, and among real refusals a larger number is not worse, so
ranking 507 over 401 would bury a reauthorization signal. Document order
alone let a 404 propstat ahead of a 403 report a wholly refused collection as
missing, which classified `Usable` and let the diff destroy everything.

### Whole-body classification

`classify_207` returns `MultiStatusOutcome::Usable` or `CompleteFailure {
status }`. Per RFC 4918 section 13 a 207 may describe success, partial
success or complete failure. It is a complete failure when no resource
yielded usable data and at least one carries a readable failure other than
404 or 410 (a resource deleted between listing and fetch is benign). A 2xx
response that omits the data property is an absence on the missing-data lane,
not a server failure.

`ResourceListing::failure<D>` and `MultigetReport::failure<D>` route a
complete failure through `status_error`, so an all-401 body reauthorizes and
an all-503 body retries instead of returning an empty page a consumer would
record as a completed walk. A listing with any committed entry never reaches
the gate: a member refused beside members that answered stays a per-id
failure and the page is served.

An unreadable refusal is reported per resource: `FailedResource.status` is
`Option<u16>`, and `None` means the status line was unreadable, with no code
invented. `classify_207` ignores unreadable refusals when deciding a complete
failure, so one garbage status line from a proxy cannot turn a whole folder
into an error; such a resource still sits in the failed lane, keeps its local
copy and withholds the collection token. `CompleteFailure` carries a concrete
`StatusCode`, so neither client invents a 500.

### Href resolution

Response hrefs are rebased against the effective request URI, the
post-redirect URL the transport returns with every response, because RFC
4918 resolves against the URI that served the body. This yields absolute
native URLs at the decode boundary, before the account layer reads success or
failure lanes, so a path-only href cannot give one resource two ids.
`resolve_href` is the one funnel; it normalizes a raw `#` to `%23`, since
`Url::join` would otherwise keep it as a fragment no request carries.

## XML decoding

Element identity is the resolved namespace URI plus local name, so a prefix
can change freely while a vendor element named `status`, `href`, `calendar`
or `addressbook` in its own namespace cannot impersonate the protocol one.
DAV structural tags also accept unqualified spelling and the conventional
undeclared `D` prefix; any other undeclared prefix stays unresolved and a
declared foreign namespace stays foreign. Protocol readers use the
namespace-explicit variants, which also let an extension caller supply its
namespace; the name-only helpers remain.

The parser's strictness rules:

- Character data outside the root is rejected except literal whitespace;
  comments and processing instructions in the epilog are accepted. A
  malformed listing cannot become an authoritative sync frontier.
- Predefined entities and numeric character references are decoded into
  property and href values; unknown or malformed references fail the parse.
- A status or href with child elements is unreadable. Readers discard
  unreadable hrefs, so no listing or discovery targets a URL taken from
  partial text; a mutation member with one requires reconciliation.
- Text-only properties with child elements, including collection markers in
  propstats and document-level sync tokens, are treated as missing, so a sync
  frontier never moves to a fragment of a malformed value.

`MultistatusError` separates XML syntax failures from escaped-text failures.
The primitives in `bifrost_dav_core::xml` are `local_name`,
`normalize_etag`, `resolve_href`, `push_text`, `trimmed`, `escape_xml` and
`append_path`.

## Content lines

`bifrost_dav_core::content_line` owns the 75-octet UTF-8 folding, TEXT
escaping and unescaping, RFC 6868 parameter encoding and decoding, TEXT and
parameter validation, and the shared `WriteError`. The writers refuse what
they cannot write and never strip: a saved value must match what the
enterprise user typed, and stripping writes something the caller did not ask
for. TEXT carries CR and LF as the `\n` line break and tab as is, and refuses
any other ASCII control (no escape form exists). Parameter values carry CR,
LF and DQUOTE through caret encoding and refuse other controls. RFC 6868
defines no backslash escape, so a backslash is written and read verbatim. A
refusal is a `WriteError` naming the field, mapped to a local
`Request(Malformed)` before any write; the value is not echoed.

Value types with other grammars (iCalendar's raw values, vCard URIs) are
validated in the dialect crates; see
[caldav/icalendar.md](../caldav/icalendar.md#value-encoding) and
[carddav.md](../carddav.md#vcard-projection).

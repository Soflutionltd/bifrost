# bifrost-graph module layout and test seam

This page maps the Graph crate's modules to their jobs and describes the
`GraphClient` wire-level test seam. The contracts each module implements live
on the subsystem pages listed in [the index](../graph.md).

## Account modules

The Account layer lives under `crates/graph/src/account/`:

- `mod.rs`: `GraphAccount`, `GraphAccountFactory`, `PushConfig`, the
  `impl Account` surface.
- `mailbox_router.rs`: `MailboxRouter`, primary and shared client selection,
  mailbox budget declarations, metered views and the per-mailbox Trash cache.
- `public_folders.rs`: `PublicFolders`, discovery policy, routing and
  metadata, discovery completeness, missing-route classification and bounded
  item shapes. Routing and metadata publish together under one discovery
  write lock.
- `public_write.rs`: public mail flag updates, guarded category edits,
  permanent deletion and moves with a public folder on either side over EWS,
  with one verdict per submitted item.
- `translate.rs`: `translateExchangeIds` wire types, the per-answer verdict,
  and the owner-scoped call (`/me` or `/users/{key}`) shared by EWS push and
  mixed public-folder moves.
- `etag_index.rs`: the bounded `EtagIndex`, its observation transitions, and
  `EtagLock`, the synchronous lock the account shares it behind.
- `capabilities.rs`: `build_capabilities` per `PushConfig`.
- `cursor.rs`: `GraphCursorKind`, `GraphCursorPayload`, `GraphPageMarker`,
  envelope encode and decode, collection kinds.
- `scope.rs`: `GraphScope`, the single scope admission and collection
  interpretation.
- `scopes.rs`: scope, membership and lifecycle discovery events,
  `CursorIndex`, `FolderTree`.
- `foreign.rs`: the durable id codecs (see
  [sync.md "Durable id codecs"](sync.md#durable-id-codecs)).
- `delta.rs`: the shared REST delta driver: bounded page traversal, link
  admission before projection, the id-less verdict, lane projections, mail
  etag updates, cursor encoding and terminal sequencing.
- `inventory.rs` and `changes.rs`: inventory and changes admission and
  projection over the shared driver; `changes.rs` also checks the calendar
  horizon.
- `get.rs`: `$batch` hydration with per-projection `$select` lists.
- `batch.rs`: shared `$batch` envelope submission, the replay-policy meet,
  response conversion, the 20-leg limit and `AbsentMeans`. All four batch
  front ends use it. Numeric statuses stay per-answer evidence until
  classification, so one malformed status cannot discard valid siblings.
  Chunk progress stays with each operation owner: hiding several write chunks
  behind one transport `Result` would lose earlier commits on a later failure.
- `batch_routing.rs`: `partition_routable`, the per-item split every `$batch`
  chunk builder runs before sending (see
  [sync.md "Batch answer correlation"](sync.md#batch-answer-correlation)), and
  `resolve_answers`.
- `push/`: the push surface, split by arm: `dispatch.rs` (the two `Account`
  doors and the outcome ledger), `common.rs` (endpoint, refusals, handle
  codec), `webhook.rs`, `registry.rs` (`WebhookStore`, `WebhookRegistry`),
  `renewal.rs`, `ews.rs`, and `tests/` split along the same seams. See
  [push.md](push.md).
- `push_stream.rs`: lane declarations and session dispatch by push mode.
- `push_tasks.rs`: `PushTasks` and `close_account`.
- `ews_stream.rs`: EWS streaming sessions and `EwsRegistry`, generic over the
  crate-private `EwsExecute` transport seam.
- `public_folder.rs`: public-folder poll, inventory and changes streams, EWS
  item projectors, hierarchy discovery.
- `autodiscover.rs`: account routing projections over the crate-root
  `src/autodiscover.rs` protocol owner.
- `mutate.rs`: bulk flag, move and destroy over `$batch`, and
  `plan_message_write`.
- `pim/`: mail PIM primitives by topic: `messages.rs`, `send.rs`,
  `drafts.rs`, `search.rs`, `containers.rs`, `identities.rs`, `threads.rs`,
  `hydrate.rs`, `common.rs`, and `tests/` grouped by production owner.
- `filters.rs`: Inbox `messageRules` (see
  [mail-writes.md "Inbox rules"](mail-writes.md#inbox-rules)).
- `blob.rs`, `cloud.rs`: attachment bytes and OneDrive hosting.
- `calendar.rs`, `calendar/` (`wire.rs`, `time_zone.rs`, `recurrence.rs`),
  `calendar_public.rs`, `contacts.rs`, `contacts/public.rs`, `groups.rs`,
  `reactions.rs`.
- `graph_error.rs` and `graph_error/`: classification and its tests.
- `flags.rs`, `wire_item.rs`, `created.rs`.

## Crate-root modules

Beside `account/`:

- `paging.rs`: `PageWalk` and the caller page-cursor envelope.
- `etag.rs`: the `GraphETag` validator.
- `types.rs`: wire DTOs. `CONTACT_SYNC_SELECT` holds sync identity fields,
  while `account/contacts.rs::CONTACT_READ_SELECT` holds typed contact detail
  fields; the difference is intentional. Rule `GraphRecipient` /
  `GraphEmailAddress` require an address, while calendar
  `CalendarRecipient` / `CalendarEmailAddress` keep optional fields: one
  shared requiredness would either reject sparse calendar reads or weaken
  rule decoding.
- `ews/`: `client.rs` (`EwsClient::execute(body, &EwsHeaders)`), `ops.rs`
  (operations and pure body builders), `parse.rs`, `calendar.rs`,
  `contacts.rs`, `mod.rs` (`EwsError`, `SoapFaultCode`, `EwsHeaders`), and
  `streaming.rs` (Subscribe, GetStreamingEvents and Unsubscribe bodies,
  notification parsing, byte framing). All XML text runs use
  `ews/xml_helpers.rs::push_text`.
- `autodiscover.rs`: SOAP and POX encoding, decoding, redirect walking and
  the Outlook-authenticated calls on `GraphClient`.

## The GraphClient wire seam

Every REST helper, raw MIME import included, funnels through one private
`execute_wire`, which adapts `bifrost_net::Response` into a Graph-local wire
response. The funnel serializes JSON bodies itself (same bytes, content type
and `EncodeBody` failure as `RequestBuilder::json`) so it stays non-generic
and the MIME body can share it. It sends `Content-Type` only with a body:
`application/json` for JSON writes, `text/plain` for MIME import.

Tests script responses at the wire, not at the funnel. `script_rest` and
`script_aux` install a `bifrost_net::test_support::ScriptedDispatch` and bind
an `AccountNet` to it, so a scripted status goes through the production retry
loop, rate-limit permit, redirect walk and bandwidth meter. Only request
recording stays local (`record_wire`, `record_aux`), because the Graph record
is richer than `RequestSnapshot`: the JSON body arrives parsed and `If-Match`
and `Prefer` are lifted out of the header bag. A Graph-local copy of net's
status contract would disagree with the transport: net answers a transient
401 with a forced refresh and reissue before any `AuthLost`.

When you write a test:

- REST and aux share one dispatcher, because production shares one wire. A
  test scripting both lists responses in wire order, and that order is an
  assertion.
- The default policy is `RetryPolicy::disabled()`, so one scripted response
  answers one request. `script_rest_with_retries` opts into the production
  policy; `wire_attempts()` reports the transport's own request count.
- An exhausted script panics inside net's dispatcher rather than reaching
  the network.
- Test support lives in `client/test_support.rs` and compiles only under
  `cfg(test)`.

### Which client sent a request

The script is shared with every client derived from the one a test holds
(`for_shared_mailbox`, `with_outlook_base`), so the seam alone cannot say
which client issued a request. On delta paths the URL does not tell either:
`initial_delta_url` builds its `/users/{mailbox}` prefix from `GraphScope`
independently of the sending client, and a server link is whatever Graph
minted. Per-message write URLs are built from the selected client's prefix,
so there the URL is the routing evidence.

Where the distinction matters, root the shared client in its own
`GraphClient` (`new_for_tests_with_shared_clients`) and arm the primary with
an empty script, so a fallback panics instead of passing. Where an
account-wide request legitimately goes to the primary (any `$batch` POST,
since `/$batch` is account-global), arm the primary with exactly that
response and assert owner routing from the subrequest URLs in the batch body.

### Download and aux funnels

Two smaller funnels share the REST dispatcher:

- **`GraphClient::download_stream`**: blob and raw RFC 822 bytes. Tests
  script `ScriptedDownload::Chunks`, `PartialChunks` (a 206 with the
  `Content-Range` it answers, checked against the real request by net's
  ranged-read contract), `FailedStatus` (how a 405 and every 4xx arrive) or
  `ChunksThenError` (a mid-body `Error::Network`). The record has the URL and
  the caller's `ByteRange`.
- **`GraphClient::execute_aux`**: the OneDrive chunk PUTs and session cancel,
  and the Autodiscover POST. These are `Unmetered`. The record keeps the
  header list verbatim plus whether a bearer was attached, decided by the
  `AuxTarget` variant (see
  [account.md "Which URLs may carry the bearer"](account.md#which-urls-may-carry-the-bearer)).

EWS keeps its own `EwsExecute` trait seam, which answers at the EWS funnel,
above the transport. A test therefore cannot observe transport retries on
SOAP posts. `EwsClient::execute` does post through `AccountNet` and could be
scripted at the wire; the trait double is kept because it works.

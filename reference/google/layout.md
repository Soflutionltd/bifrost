# Module layout

This page maps `crates/google/src/` so you can find the module that owns a
rule. The public surface is `bifrost_google::account::{GoogleAccountFactory,
PubSubConfig}`; everything else is crate-private behind `Account` and
`AccountFactory`. The contracts themselves live on the subsystem pages listed
in [the index](../google.md).

## Wire layer

The wire layer has one module per Google API, each with its own typed view
over one shared transport:

| Module | Owns |
|---|---|
| `transport.rs` | Account attachment, the send funnel every buffered request leaves through, byte tallying, surface selection, shared configuration |
| `gmail/api.rs` | `GmailApi`, the Gmail wire wrapper (`GmailClient` is a crate-local import alias) |
| `gmail/types.rs` | Gmail responses, including inventory list pages and `CreateAnswer` |
| `gmail/endpoint.rs` | `GmailEndpoint`: method quota costs, data-concurrency admission, payload-door classification |
| `gmail/quota.rs` | Project holds and their deadline policy |
| `calendar/`, `people/`, `drive/` | `CalendarApi`, `PeopleApi`, `DriveApi`, their wire types and URL encoders |
| `quota.rs` | The `ApiSurface` enum and its crate-local import door |
| `client.rs`, `types.rs` | Crate-local import doors, with no implementations of their own |
| `error.rs` | Crate-level `Error`, `PageRefusal` |

Every dynamic label, thread, message, attachment, draft, filter, send-as and
page-token component passes through the matching `bifrost_net::url` path or
query encoder before the URL is assembled. The Drive hosting path applies the
path rule to returned file ids. The Calendar encoders are described under
[calendar-contacts.md "Calendar list and search"](calendar-contacts.md#calendar-list-and-search).

## Account layer

The account layer under `crates/google/src/account/` maps the wire layer onto
the `Account` trait:

| Module | Owns |
|---|---|
| `mod.rs` | `GoogleAccount`, `GoogleAccountFactory`, `impl Account` |
| `capabilities.rs` | `gmail_capabilities()` and the Gmail batch limits |
| `mailbox.rs` | `MailboxAddress`, the mailbox identity key |
| `cursor.rs` | `GmailChangeState`, envelope encode and decode, the cursor-bridge absence proof |
| `scopes.rs` | Topology, membership discovery, the label vocabulary cache, the lifecycle stream |
| `inventory.rs` | Inventory walk, `get_stream` hydration, `repair_inventory` |
| `changes.rs` | The history-id change stream |
| `push.rs` | `PubSubConfig`, the `PubSubControl` watch actor, the `MailboxWatch` registry |
| `mutation.rs` | `bulk_set_flags`, `bulk_move`, `bulk_move_from`, `bulk_destroy` |
| `flags.rs` | Label-to-flag canonicalization, reverse `LabelPatch` translation, the relocation rule, the flag judge |
| `pim.rs` and `pim/` | Mail primitive dispatch; `labels_single.rs`, `compose.rs`, `hydrate.rs`, `search.rs`, `settings.rs` and shared fixtures in `test_support.rs` |
| `query.rs` | The Gmail query encoder shared by search and stored filters |
| `filters.rs` | Gmail filter list, create and delete, and typed-rule mapping |
| `blobs.rs` | `open_blob`, `open_blob_range`, `open_raw_rfc822`, attachment discovery |
| `contacts.rs` | People contacts, groups, other contacts, directory search |
| `calendar.rs`, `calendar/recurrence.rs` | Google Calendar reads, writes and the `recurrence[]` reader |
| `created.rs` | `created`, the shared rule for an acknowledged create without an id |
| `page_cursor.rs` | The caller-owned page cursor envelope and `PageOwner` |
| `cloud.rs` | `host_attachment`, the Drive resumable upload |
| `error.rs` | The translation boundary from `crate::Error` to `AccountError` |

Account modules keep domain mapping and multi-step sequencing; the wire
modules keep wire representation.

# Account layer: open, registry and shared accounts

This page covers the `bifrost_types::Account` implementation under
`crates/jmap/src/sync/` (gated on `sync`): its modules, how the factory opens
an account, the registry of per-account slots and their state caches, byte
accounting, close, the advertised capabilities, shared mail accounts and the
owner-qualified id namespace every consumer-facing id uses.

## Modules

The sync tree depends on `bifrost-types`, not `bifrost-sync`. It wraps the
JMAP client (`Client` plus capability-scoped `Account` handles) and maps each
`Account` method onto one or more JMAP calls:

```text
crates/jmap/src/sync/
  mod.rs              public re-exports (factory, builder, credentials,
                      ReconnectPolicy)
  account.rs          JmapAccount and impl Account, open-time seeds
  factory.rs          JmapAccountFactory, builder, JmapCredentials
  capabilities.rs     AccountCapabilities, ObjectLimits, batch policy
  registry.rs         slots, family selection, owner routing, push topology
  foreign.rs          JmapRef / Owner and the consumer id codec
  state.rs            cursor envelope
  state_cache.rs      slot-owned Email StateCell observations
  state_walk.rs       ChangesWalk / InventoryWalk guards and contexts
  discover.rs         cursor scopes, memberships, scope lifecycle
  inventory.rs        per-scope inventory
  changes.rs          per-scope change streams
  rebaseline.rs       consumer rebaseline repair
  hydrate.rs          get_stream projection
  single_get.rs       correlated one-id reads
  push.rs             WebSocket push lane and subscriptions
  mutation.rs         bulk_set_flags / bulk_move / bulk_destroy
  mail_set.rs         shared Email/set executor and per-id classifier
  blob.rs             open_blob / open_blob_range / open_raw_rfc822
  pim.rs              mail-door facade over pim/
  pim/                mail doors: mail_mutation, submission, staged_send,
                      scheduled, held_send, filed_send, drafts,
                      draft_update, draft_edit, body, search,
                      search_verify, containers, message, settings
  pim_route.rs        contact and calendar owner routing
  pim_disabled.rs     stand-ins for a PIM family compiled out
  contacts.rs         AddressBook / ContactCard doors
  calendar_ops.rs     Calendar / CalendarEvent doors and orchestration
  calendar_mapping.rs pure JSCalendar conversion, time and recurrence
  page_cursor.rs      caller-owned page cursors
  filters.rs          SieveScript filter doors
  error.rs            AccountError translation
```

## Factory and open

`JmapAccountFactory` has a `JmapAccountFactoryBuilder` config: URL,
`JmapCredentials` (see [transport.md](transport.md#credentials)), an optional
`Net` via `with_net`, timeout, `accept_invalid_certs` and `ReconnectPolicy`.
`with_net` is on both the factory and builder and supplies the HTTP transport
for every open; without it, HTTP attaches to
`Net::shared_for_tls(accept_invalid_certs)`.

`AccountFactory::open(account_id)` connects a `Client`, passing the engine
account id into the `bifrost-net` attachment so metering, priority, caps and
trace use the real key on reopen. Open then runs in this order:

1. Resolve the primary Mail account and the optional Submission,
   VacationResponse, Quota, Sieve, Contacts and Calendars handles through
   `resolve_optional_families`.
2. `capabilities::validate_session`: the core block's state and mandatory
   limits, and the required mail block. This runs before any probe, so an
   open destined to be refused spends no probes on a server known to be
   non-conformant.
3. `validate_and_seed`: the initial `Email/get` and `Mailbox/get` (with
   names) state probes, batched into one request for the primary and one per
   shared account (see [Shared mail accounts](#shared-mail-accounts)).
4. `capabilities::build`, which calls `validate_session` itself so the
   refusal does not depend on the caller, adds the `PimSupport` gates that
   depend on which shares seeded, and produces `AccountCapabilities` and
   `ObjectLimits`.
5. Build the push state, hand the account its own shutdown
   `CancellationToken`, and return `OpenedAccount`: the handle plus the
   shared-account skip lane.

The open probe batch is conditional on the session's own numbers.
`maxCallsInRequest` and `maxSizeRequest` are hard limits (RFC 8620 section 2)
enforced by refusing the whole request, and the commonly quoted 16 calls is
only a recommended minimum. `batched_open_probes` sends the two-call batch
only when the call count allows it and `send_methods_within` finds it inside
`maxSizeRequest`; otherwise the probes go out one request each.

### Optional families at open

A family's enable flag is not `primaryAccounts` membership alone.
`resolve_optional_families` reads each family's block state and, on
`Malformed`, drops the `primary_account` handle it resolved, warning with the
URI and family name. Dropping the handle rather than clearing a flag is the
point: the derived flag is `handle.is_some()` and every family door reads the
same `Option`, so a live handle can never sit behind a `false` capability.
`Absent` is not gated here: a session naming a primary account for a URI it
omits from `capabilities` is a different question, and answering it here would
drop families off servers that work.

`sync` enables neither `contacts` nor `calendars`. With a PIM feature off, the
Account layer still builds: `contacts.rs`, `calendar_ops.rs` and
`calendar_mapping.rs` are compiled out, the factory resolves no primary and no
shares for that family, and every door of the family answers
`Unsupported(CapabilityUnavailable)` before I/O (`pim_disabled.rs` stands in).

## Registry and slots

`JmapAccount` owns the `Client`, an `Arc<Registry>`, the built capabilities,
the push state, subscription and shutdown state, and the primary mailbox
lifecycle topology. `Registry` owns the primary Mail `Slot` and a lexically
ordered account table keyed by typed JMAP account ids. Each slot owns its
capability-scoped `Account<C>` handle, validated core limits, seeded
cursor scopes, Submission support and one typed Email `StateCell`.

- Mail slots and each optional family's slots have their own capability type.
  Families are installed sequentially, and handles for one account share one
  observation cell, including two optional families on an account serving no
  Mail. No Mail handle is manufactured for an optional-only account.
- `Registry::families` is the session's selection of each capability's
  primary account. These slots may select different account ids; moving them
  into Mail slots would misrepresent contacts-only accounts.
- A Submission account can differ from the Mail primary. Send and draft
  workflows check a Mail view of that Submission account before Email
  operations, and a separate Submission account with Mail gets an
  owner-qualified object route sharing the Submission slot's state cache, so
  an Outlook user can open the sent message in the sending account. An
  enterprise Outlook user expects a draft and its submission to stay in one
  mailbox namespace.
- Only successfully seeded shared mail slots enter shared discovery, send-as
  routing and push topology. An optional-only primary adds no shared scope or
  owner membership.

Mutation, draft, submission and changes doors take the selected slot, not a
handle plus a separate cache and key. Metering forks the protocol handle while
keeping that slot's state cell. The account-keyed state-map helpers exist only
in hermetic fixtures.

`core/session.rs` owns the core-limit interpretation, and
`sync/capabilities.rs` owns the local set batch ceiling and the batching wait
(values in [Advertised capabilities](#advertised-capabilities)). Advertisement and both bulk mutation streams use the same
set-size function, and hydration the same wait. Bare protocol handles outside
the registry keep `Session::object_limits`. Required mail-family validation
stays in the account layer: bare core protocol requests need no Mail account.

### Email state cache

Each slot's `StateCell` is the observed Email state used as the `ifInState`
hint for mutations. It is not the engine's change cursor, which advances from
the checkpoint in each batch.

- **Compare-and-swap.** An expected state advances only an entry holding that
  state; it cannot initialize an absent or explicitly empty entry, which only
  an advance with no expected state may do. Unknown and unavailable
  observations supply no guard, and the absent and probed-empty forms both
  supply none.
- **Probes.** A probe publishes with compare-and-replace under the cache
  lock, from the value captured before the probe, and returns the winning
  state under the same lock, so an older in-flight probe cannot hide a
  concurrent edit. The network probe holds no lock. An empty probed state is
  `Protocol(MissingField)` before publication; empty seeds supply no guard,
  and empty changes observations cannot replace a usable state.
- **Set and import observations** need a present, nonempty `oldState` and
  `newState`, and advance only when the cache equals the response's
  `oldState`, never a pre-call snapshot. Create or import and the implicit
  post-submit set are observed separately in wire order, so a concurrent
  change between them cannot be laundered into a later guard: an Outlook user
  expects that unobserved edit to cause a conflict. Missing endpoints leave
  the cache unchanged.
- **Changes walks** advance from their requested `sinceState`, and advance
  the cache before yielding the batch. The cache can then be ahead of the
  durable checkpoint if the stream drops between those steps; replay from the
  older cursor requests the same page, and a stale mutation precondition is
  refused and refreshed.

There is no general Mailbox observation cache. Scope lifecycle alone owns the
primary Mailbox position and announced names (see
[sync.md](sync.md#mailbox-lifecycle-stream)); delta polling and local
`Mailbox/set` cannot consume its window.

### Session divergence

At the sync boundary, a method response whose `sessionState` differs marks
the client stale and advances a watch generation. The always-driven scope
lifecycle stream selects on that generation and ends promptly with
`SyncState(CapabilityChanged)`, so the engine reopens the whole account. An
in-place refresh is not enough: the `JmapAccount` has already frozen limits,
capability flags, primary and shared routing, and push topology from the old
session. The watch wakes the lifecycle poll pause at once, so stale URLs are
not used for another poll interval. The flag latches for the life of a
client, and a fresh client clears it.

## Byte accounting

`Client` has an optional `ByteTally`. `Client::metered()` /
`Account::metered()` return a handle over the same transport and session state
that reports inbound bytes into a fresh accumulator, which each sync stream
takes at construction and each emitted batch takes from.
`metered_into(&tally)` reports into an existing accumulator when one batch
crosses differently scoped handles. The tally lives outside `ClientInner`:
forking the inner would fork the session-state mutex, and two clients with
independent session state is a correctness bug.

The blob and raw-message facades read the incremental download door (see
[transport.md](transport.md#downloads)) with the 512 MiB ceiling. Each
transport chunk becomes one batch, and one prior chunk is held while polling
its successor so the final batch can have `PageBoundary::Final`. A raw read's
`Email/get` bytes are charged to its first chunk batch, or to its empty final
batch. A body error ends the stream without `Done`, so consumers discard any
prefix; a failed tail stays out of batch accounting. Guarded bulk work meters
eligibility reads, the set and any conflict retry, and each verdict batch
takes the bytes accumulated since the previous one.

## Priority and bandwidth caps

The `Account` priority and bandwidth cap setters delegate through
`ReqwestTransport` to `bifrost-net::AccountNet`, the budget HTTP and the
WebSocket share.

## Close and reopen

The shared closing contract is on the [index](../jmap.md#closing-an-account).
The first polled `close()` starts teardown in a spawned task behind a shared
completion; later callers await the same result, dropping a close future
before its first poll starts nothing, and dropping one after does not cancel
shutdown. Close cancels the shutdown token, which ends any push session (it
observes the token at every await) and in-flight streams, and disables push
under the bounded transaction described on [push.md](push.md#close). The
`closed` flag makes a repeated close a no-op; other provider methods do not
read it, because the outer factory-returned gate refuses new work. Reopen is
engine-delegated: the engine calls `JmapAccountFactory::open` again.
Cancellation safety relies on the shared token plus `tokio::select!`; no
`Account` method holds non-cancel-safe state across an await.

## Advertised capabilities

`capabilities::build` reads the core and websocket capability states and
constructs `AccountCapabilities`:

| Field | Value |
|---|---|
| `cursor_freshness` | `ServerIssued` |
| `blob_range` | `No` |
| `blob_digest_pre_download` | `false` |
| `push` | `InProcess` when the websocket block is Present with `supportsPush: true`, else `None` |
| `mutation.concurrency` | `ExpectedVersion`: mail flags, move and destroy, supported contact and event updates, deletes and RSVP |
| `mutation.replay_safety` | `None`: no idempotency key reaches the account or the wire |
| `mutation.reassertion` | `set_flags` and `destroy` (see [mail.md](mail.md#flag-observation-and-reassertion)) |
| `batching_policy` | `max_items` = `maxObjectsInSet` clamped to `[1, 500]`, `max_wait` 100 ms, `flush_on_input_close` |
| `rate_limit_class` | `Generous` |
| `quota_signal` | `None` (quota via `quota_get`) |
| `requires_uidvalidity_recheck` | `false` |
| history and delta token expiry | `None` |
| `discovers_foreign_namespaces_on_rediscovery` | `true` |
| `filter_rule_shape` | `Scripts` with a primary Sieve account (every filter flag true), else `None` |
| `inventory_partitioning` | `Full` (see [sync.md](sync.md#email-inventory)) |

`discovers_foreign_namespaces_on_rediscovery` is unconditional because shared
scopes are discovered from the session only at open, there is no shared
scope-lifecycle stream, and no session signal can prove a server will never
grant a share.

`pim_methods` advertises mailbox membership add and remove, keyword and
read-state mutation, `set_importance`, attachment upload (see
[transport.md](transport.md#session-state-and-templates)), the draft lifecycle, search, mailbox CRUD, identity list and
update (Submission), vacation get and set (VacationResponse), quota get
(Quota), and thread and message hydration. Gmail labels and Graph categories
and extended properties are false. Contact and calendar doors are advertised
when the family has a primary or any share.

`scheduled_send` is true iff the selected Submission account's
`accountCapabilities` block is Present, parses, and advertises
`maxDelayedSend > 0` (kept in `PimSupport.max_delayed_send` for boundary
validation). `SubmissionCapabilities` is not `#[serde(default)]`, so a block
omitting the mandatory RFC 8621 section 1.3.2 `maxDelayedSend` is Malformed,
and the family gate takes the whole submission family off with a named
warning. A well-formed `maxDelayedSend: 0` keeps the family with only
`scheduled_send` false.

`send_as` is enabled by the seeded shared slots that record Submission
support, so a revoked share never produces an advertised but unreachable send
path. A session whose primary lacks Submission while a seeded shared account
has it reports `send_message == false` with `send_as == true`:
`send_message` describes the ordinary path (`send_as: None`) only.

`conveniences`: `starred = Keyword`; `replied`, `forwarded` and `mdn_sent`
via keyword; extended-property routes false. `set_starred`, `mark_replied`,
`mark_forwarded` and `mark_mdn_sent` map to `$flagged`, `$answered`,
`$forwarded` and `$MDNSent`. `set_importance` is two-valued: `High` sets
`$important`, anything else clears it, and reads map `$important` onto
`Message.importance`.

`Account::protocol` returns `Protocol::Jmap`, including for inherited
default-method refusals.

## Shared mail accounts

JMAP discovers shared and delegate accounts from the session. At open,
`foreign_mail_account_ids` selects session accounts with `isPersonal: false`
advertising `urn:ietf:params:jmap:mail`, excluding the primary. Each is probed
through a capability-checked `client.account::<capability::Mail>(accountId)`
handle and installed as a slot only after seeding succeeds.

- **Concurrency.** The accounts are probed concurrently at
  `api_request_concurrency` width, then sorted by accountId before
  installation, so independent shares overlap rather than add up while
  topology and skip order stay deterministic. Exceeding the server's limit would earn a
  request-level `limit` error and turn a healthy share into a skipped scope.
- **Seeding.** `seed_foreign_account` runs the primary's two probes, and
  `foreign_seed_slot` installs the observed Email state and seeds exactly one
  `CursorScope::Folder(encode_foreign_account(accountId))`. One scope per
  account, never per mailbox: `Email/changes` is account-wide, so per-mailbox
  cursors would each replay the identical change set and a push would fan
  out to every one.
- **Skips.** A probe failure (a revoked grant, terminal `NoPermission`, or an
  exhausted transient retry) skips that account and records a `SkippedScope`
  naming it, with the classified error, on `OpenedAccount::skipped_scopes`.
  Open neither fails (initial attach does not retry, so failing would block
  the user's own mail on a delegate outage) nor skips silently; the recovery
  class tells the consumer whether a reopen can heal it.
- A share granted after open is absent until reopen. Open costs round trips
  in proportion to the shared accounts.

The shared accountId is in the `Folder` scope's `FolderId` (`foreign.rs`,
U+001F separator; the account-level scope leaves the mailbox part empty, which
no RFC 8620 id can produce). `Type(_)` scopes cannot have an account, since
`Type(Email)` is identical across accounts and would collide in the engine
index. `Registry::scope` resolves a Folder scope to its slot, which supplies
the handle, state cell and owner tag; primary scopes resolve to the primary
slot. Discovery reads seeded scopes and owner memberships from the slots:
Email, then Mailbox, then shared accounts in lexical order, with one
`Owner(accountId)` tag per shared account.

Shared mailbox lifecycle is not polled; `scope_lifecycle` polls only the
primary. A shared mailbox created after open needs no cursor, since the
account scope covers its mail and its qualified membership appears at
hydration; only its container row waits for the next `containers_list`.

### Owner email of a shared account

Owner-email resolution is a two-level RFC 9670 gate (`owner_email_plans`): no
session `urn:ietf:params:jmap:principals` capability means no plans, and per
account the `...:principals:owner` capability supplies the principal id.
`Principal/get` is authoritative. `fetch_principal_email` returns a three-way
`PrincipalEmail`, and `owner_email_from_lookup` permits the account-name
fallback only on `Absent`; on `Unavailable` the owner email stays unset, so a
transport blip cannot replace real ownership with a label.
`account_name_as_address` parses the name and accepts only a bare addr-spec
with a dotted domain; display-name forms are refused, because a wrong owner is
worse than none.

## Owner-qualified ids

Every consumer-facing JMAP id names its account: `accountId` + U+001F + the
native id (`foreign.rs`: `JmapRef`, `encode_object` / `encode_foreign`), the
primary account's ids included. This covers Email, thread, blob and mailbox
ids, mailbox memberships, draft handles, receipt and Sent-copy ids,
scheduled-send handles, identity and Sieve filter ids, contact, address book,
calendar and event ids, and page cursors. A JMAP id is unique only inside one
account, and which account is primary can change between opens, so an id
meaning "the primary" could name another object whose version a later write
would accept. An enterprise Outlook user whose stored id is stale expects "not
found" and a refresh, never another message, contact, signature or rule
edited in its place.

`JmapRef::parse` yields `Owner::Account(accountId)`, or `Owner::Legacy` for
an id with no separator, which routes nowhere. Routing resolves the declared
owner against this session:

- **Object routing** (`Registry::route`, `route_account`) reaches the primary
  and every other session account serving Mail
  (`Registry::insert_reachable`: seeded shares, a share whose probe failed, a
  separate Submission account, a personal account demoted from primary). The
  PIM families do the same with their primary, shares and
  `PimShares::insert_other`.
- **Sync discovery** is narrower: cursor scopes, owner memberships, push,
  send-as and listings read only the seeded shares (`Registry::shared`).
- `Slot::wire` delegates to `JmapRef::wire`, the only stripping rule: strip
  when the id names exactly the routed account.

An id with no usable route (its account is not in the session with the needed
capability, or it is legacy) is answered locally at every door with a scoped
`NotFound` and `AbsenceEvidence::Local` (`error::no_route`), and is never sent
to any account. A disabled family still answers
`Unsupported(CapabilityUnavailable)` first. Scope inventory and changes end
with `ScopeRevoked`. Cross-account operand checks compare declared owners
regardless of registration, and an operand naming no account (a destination,
parent or `In` container) is refused by name as not found.

The consumer migration to qualified ids is that the consumer drops its stored
JMAP ids and checkpoints on upgrading. Unqualified mail cursors are refused at
the `changes_stream` door (see [sync.md](sync.md#cursor-envelope)); contacts
and calendars re-key on the next listing.

The decoder keeps first-separator decoding, including an empty owner and
additional separators in the mailbox suffix: such consumer ids may already be
persisted, and refusing them could orphan stored containers. New server
observations cannot mint them, since native ids refuse the separator (see
[protocol.md](protocol.md#ids-and-state-tokens)). Per-id answer ledgers keep
echoed submitted identities, and single-operation partial-commit records
re-qualify native ids with the routed slot's account.

# bifrost-types reference

`bifrost-types` is the protocol-neutral contract crate shared by every
account implementation and by `bifrost-sync`. It contains no transport and
no engine: protocol crates implement `Account` and `AccountFactory`, and
consumers program against the types in this crate. The shared structured
error contract is in `reference/error-model.md`; this page lists the
subsystem pages under `reference/types/` and the source layout.

## Pages

Each page owns its contracts; the others link to it:

- [account.md](types/account.md): protocol identity, the object-safe async
  surface, work class and trace context, the closed-account wrapper, trait
  lanes, conveniences, capabilities, push sessions and account composition.
- [sync-vocabulary.md](types/sync-vocabulary.md): cursor and membership
  scopes, change cursors, the `SyncEvent` stream, inventory ranges and
  completeness, validated windows and the storage codecs that own persisted
  tags.
- [mutation.md](types/mutation.md): flag identity, outcome envelopes,
  caller and read-minted versions, entity validators, acknowledged creates
  and updates, absent subjects, partial write effects and request refusals.
- [mail.md](types/mail.md): page cursors and envelopes, container
  provenance, hydrated messages and blobs, send and cancel receipts, and
  draft edits.
- [calendar.md](types/calendar.md): event times, the range window and row
  guard, recurrence rules, edits and occurrence keys, and calendar rights.

## File map

The account, sync and mutation modules in `crates/types/src/` are:

```text
lib.rs              public module and re-export surface
account.rs          Account, AccountFactory, OpenedAccount, hooks
conveniences.rs     AccountConveniences and shared hook defaults
capabilities.rs     declarative feature and dispatch shapes
account_compose.rs  routing, discovery fan-in, capability projection
cursor.rs           cursor scope, membership scope, cursor state
cursor/topology.rs  coverage, container identity, lifecycle, removals
events.rs           SyncEvent, Batch, Checkpoint, push hints
push.rs             lanes, sessions, stop, gate, pacing and lease
coverage.rs         inventory coverage domains, reports, obligations
repair.rs           inventory repair requests and terminal outcomes
wire/               versioned storage codecs and byte primitives
mutation.rs         mutation targets, flags, labels, fingerprints
error/              structured error, recovery, batch, warning model
ids.rs              typed identifiers
```

The content modules are:

```text
hydration.rs        projections and hydrated object vocabulary
blob.rs             blob handles, byte ranges, range support
container.rs        containers, labels, roles, provenance, ContainerList
compose.rs          send and draft request vocabulary
search.rs           message search requests and results
page.rs             Page envelope and SkippedScope skip lane
filter.rs           server-filter model
settings.rs         identities, vacation, quota
contact.rs          contacts and address books
directory.rs        directory search and groups
calendar.rs         calendars and events
cloud.rs            hosted attachment vocabulary
```

`work_class.rs`, `trace_context.rs`, `created.rs` and `updated.rs` hold the
types their names say; `crates/types-macros` generates the closing and
classed account wrappers.

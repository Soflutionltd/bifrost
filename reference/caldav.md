# bifrost-caldav reference

`bifrost-caldav` is the standalone CalDAV calendar account: a factory that
discovers a principal's calendars and an `Account` impl exposing the shared
calendar primitives, plus cursor-based sync of each calendar collection. It
sits on `bifrost-dav-core`, which owns the dispatcher, credentials, the 207
reader, write outcomes and the collection kernel; read
[dav-core.md](dav-core.md) for those. This page lists the CalDAV pages and
holds the public surface.

## Pages

Each page covers one subsystem:

- [caldav/account.md](caldav/account.md): discovery after the principal,
  calendars, range and search paging, event doors, scheduling replies, and
  sync (the VEVENT filter, `sync-collection` drain, polling).
- [caldav/icalendar.md](caldav/icalendar.md): iCalendar projection, event ids
  and VEVENT selection, the per-resource zone context, the create and patch
  writers, and recurrence.

## Public surface

The published items:

- `CalDavCredentials`: `bifrost_net`'s `HttpCredentials`; see
  [dav-core/dispatch.md](dav-core/dispatch.md#credentials).
- `CalDavConfig`: base URL plus credentials (`Debug` and `Clone`, no
  equality). `Debug` renders only the origin.
- `CalDavAccountFactory`: implements `AccountFactory`.

The raw DAV client, XML parser and iCalendar projection are crate-private;
consumers use the factory and the shared `Account` calendar primitives. The
`OpenedAccount` skip lane is described in
[dav-core/collection.md](dav-core/collection.md#sync-scopes-and-cursors).

## Module layout

The crate's modules:

- `lib.rs`: config, credentials, factory.
- `account.rs`: the calendar-only `Account` impl.
- `client.rs`: `CalDavClient`, a newtype over `DavDispatch` with CalDAV
  bodies: discovery, PROPFIND, REPORT, GET, PUT, DELETE, MOVE and the schedule
  outbox POST.
- `parse.rs`: the `PropSet`s `CalendarCollectionProps` (`<calendar/>`,
  privilege markers, `displayname`, `calendar-color`, `sync-token`) and
  `EventProps` (`<collection/>`, `getetag`, `getcontenttype`,
  `calendar-data`), plus `take_collection_response` and
  `declared_non_vevent`.
- `ical.rs` and `ical/`: projection and writers
  ([caldav/icalendar.md](caldav/icalendar.md)).
- `dialect.rs`: the `Dialect` binding (`CALDAVET1` cursor magic).
- `capabilities.rs`: calendar-only `AccountCapabilities`.

## Composition

An IMAP-shaped account composes a CalDAV leg when configured, handing it its
own `AccountNet`, and delegates the calendar doors (`event_search` included)
unchanged, so it inherits every rule on these pages.

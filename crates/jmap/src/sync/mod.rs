//! `bifrost-types::Account` implementation for `bifrost-jmap`.
//!
//! The implementation is intentionally engine-facing only: this crate
//! depends on `bifrost-types`, not on `bifrost-sync`. JMAP change
//! cursors are encoded as protocol-tagged opaque bytes and every stream
//! emits checkpoints at server state boundaries.

mod account;
mod blob;
#[cfg(feature = "calendars")]
mod calendar_mapping;
#[cfg(feature = "calendars")]
mod calendar_ops;
mod capabilities;
#[cfg(test)]
mod capability_contract_tests;
#[cfg(test)]
mod capability_true_direction_tests;
mod changes;
#[cfg(feature = "contacts")]
mod contacts;
mod discover;
mod error;
mod factory;
mod filters;
mod foreign;
mod hydrate;
mod inventory;
mod mail_set;
mod mutation;
mod page_cursor;
mod pim;
#[cfg(not(all(feature = "contacts", feature = "calendars")))]
mod pim_disabled;
#[cfg(not(feature = "calendars"))]
use pim_disabled::calendar_ops;
#[cfg(not(feature = "contacts"))]
use pim_disabled::contacts;
mod pim_route;
mod push;
mod registry;
#[cfg(any(feature = "contacts", feature = "calendars"))]
mod single_get;
mod state;
mod state_cache;
mod state_walk;

// pub: engine registration surface consumed by bifrost-sync users.
pub use factory::{JmapAccountFactory, JmapAccountFactoryBuilder, JmapCredentials};
// pub: account-open configuration for JMAP WebSocket reconnect behavior.
pub use push::ReconnectPolicy;

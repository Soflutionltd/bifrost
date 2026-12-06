//! Push subscription surface: the mode-dispatching `push_subscribe` /
//! `push_unsubscribe` doors, the Graph `/subscriptions` webhook arm with its
//! renewal sessions, and the EWS streaming arm's id translation and
//! registration.
//!
//! Split by arm; `common` holds only what both arms and the dispatcher share.

mod common;
mod dispatch;
mod ews;
mod registry;
pub(crate) use registry::{WebhookRegistry, WebhookStore};
pub(crate) mod renewal;
mod webhook;

#[cfg(test)]
mod tests;

pub(crate) use common::PushEndpoint;
pub(crate) use dispatch::{push_subscribe, push_unsubscribe};
pub(crate) use ews::{EwsSubscriptionScope, EwsSubscriptionState};
#[cfg(test)]
pub(crate) use webhook::retire_all_graph_subscriptions;
pub(crate) use webhook::retire_walk;

pub(crate) fn set_scope_withdrawn(
    account: &super::GraphAccount,
    scope: &bifrost_types::CursorScope,
    withdrawn: bool,
) {
    if account.shutdown.is_cancelled() {
        return;
    }
    match &account.push_config {
        super::PushConfig::Webhook(_) => webhook::set_scope_withdrawn(account, scope, withdrawn),
        super::PushConfig::EwsStreaming => account.ews.set_scope_withdrawn(scope, withdrawn),
        super::PushConfig::None => {}
    }
}

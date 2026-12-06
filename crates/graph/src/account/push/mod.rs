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

/// Run a push session stream under its lane lease, releasing the lease
/// BEFORE the session's terminal item is yielded.
///
/// A consumer may keep an ended stream (never polling it again) while it
/// opens the replacement session; a lease held across the terminal yield
/// made that replacement fail "already driven" until the old stream was
/// dropped. On the terminal item (`Failed` or `Ended`; `UnitFailed` is not
/// terminal) the inner stream is dropped first, so whatever it guards
/// (an EWS session's live subscription guard, its Subscribe handoff ends) is
/// disposed of before a replacement can claim the lane, then the lease, and
/// only then is the item yielded. A stream dropped mid-flight drops them in
/// the same order (the inner stream is declared after the lease).
pub(crate) fn leased_session(
    lease: bifrost_types::LaneLease,
    protocol: bifrost_types::Protocol,
    inner: impl FnOnce() -> bifrost_types::AccountStream<bifrost_types::PushSessionEvent>
    + Send
    + 'static,
) -> bifrost_types::AccountStream<bifrost_types::PushSessionEvent> {
    use bifrost_types::PushSessionEvent as E;
    use futures::StreamExt;
    Box::pin(async_stream::stream! {
        let Some(lease) = lease.try_claim() else {
            yield E::Failed(bifrost_types::push_lane_contract_error(protocol, bifrost_types::PushLane(0), "already driven"));
            return;
        };
        let mut inner = inner();
        while let Some(event) = inner.next().await {
            if matches!(event, E::Failed(_) | E::Ended(_)) {
                drop(inner);
                drop(lease);
                yield event;
                return;
            }
            yield event;
        }
    })
}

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

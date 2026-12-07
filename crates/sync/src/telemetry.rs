//! Engine spans and (with the `metrics` feature) engine counters.
//!
//! Every attached account gets one root span, `bifrost.sync.account`, made
//! at attach with no parent (never a child of the consumer's attach call: the
//! work it covers runs for as long as the account stays attached). It carries
//! the consumer's `account_id` and an `attachment` number unique within the
//! process, so a detach and re-attach of the same id read as two attachments.
//! It survives in-place reopen: a reopen changes the provider handle, not the
//! attachment. Every worker the attachment spawns runs under a
//! `bifrost.sync.worker` child naming its role, and provider and
//! `bifrost-net` work those workers poll nests under it, which is how a
//! `bifrost.net.request` event comes to name its account.
//!
//! The fields are local diagnostics: span ancestry carries `account_id` (and
//! the per-scope fields below it) onto every descendant event, `bifrost-net`'s
//! included. An exporter that must honour the diagnostics consent tiers
//! redacts them at its export boundary.
//!
//! Metric names and labels are documented in `reference/sync.md`; no metric
//! carries the account id, so series stay bounded as accounts come and go.

use std::sync::atomic::{AtomicU64, Ordering};

use bifrost_types::AccountId;

static ATTACHMENTS: AtomicU64 = AtomicU64::new(0);

/// The root span of one attachment of `account_id`.
pub(crate) fn account_span(account_id: &AccountId) -> tracing::Span {
    let attachment = ATTACHMENTS
        .fetch_add(1, Ordering::Relaxed)
        .saturating_add(1);
    tracing::info_span!(
        target: "bifrost.sync.account",
        parent: None,
        "bifrost.sync.account",
        account_id = %account_id.0,
        attachment,
    )
}

/// The span of one long-lived worker of an attachment. `role` is the
/// engine's worker role, named by its `Debug` form.
pub(crate) fn worker_span(account: &tracing::Span, role: impl std::fmt::Debug) -> tracing::Span {
    tracing::info_span!(
        target: "bifrost.sync.worker",
        parent: account,
        "bifrost.sync.worker",
        role = ?role,
    )
}

/// Run `future` as `role`'s worker under the attachment span `account`.
pub(crate) fn worker<F: std::future::Future>(
    account: &tracing::Span,
    role: impl std::fmt::Debug,
    future: F,
) -> tracing::instrument::Instrumented<F> {
    use tracing::Instrument as _;
    future.instrument(worker_span(account, role))
}

/// A consumer push reached the sink.
pub(crate) fn push_intake(outcome: &crate::SinkPush) {
    let outcome = match outcome {
        crate::SinkPush::Accepted => "accepted",
        crate::SinkPush::Refused(_) => "refused",
        crate::SinkPush::NotAttached => "not_attached",
    };
    tracing::trace!(target: "bifrost.sync.push", outcome, "push intake");
    #[cfg(feature = "metrics")]
    metrics::counter!("bifrost_sync_push_intake_total", "outcome" => outcome).increment(1);
}

/// Distinct push hints were coarsened into a full reconcile.
pub(crate) fn push_coarsened() {
    #[cfg(feature = "metrics")]
    metrics::counter!("bifrost_sync_push_dropped_total").increment(1);
}

/// A reopen of the account's provider handle finished.
pub(crate) fn reopened(outcome: &'static str) {
    #[cfg(feature = "metrics")]
    metrics::counter!("bifrost_sync_reopens_total", "outcome" => outcome).increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = outcome;
}

/// A failed provider stream was dispatched through recovery, once per
/// failure, labelled by the error's recovery class.
pub(crate) fn stream_failure(recovery: &'static str) {
    #[cfg(feature = "metrics")]
    metrics::counter!("bifrost_sync_stream_failures_total", "recovery" => recovery).increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = recovery;
}

/// The final per-target outcome of a mutation.
pub(crate) fn mutation_outcome(outcome: &'static str) {
    #[cfg(feature = "metrics")]
    metrics::counter!("bifrost_sync_mutation_outcomes_total", "outcome" => outcome).increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = outcome;
}

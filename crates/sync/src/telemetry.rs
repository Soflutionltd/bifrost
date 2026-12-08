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
//! Metric names and labels are documented in `reference/sync/observability.md`; no metric
//! carries the account id, so series stay bounded as accounts come and go.

use std::sync::atomic::{AtomicU64, Ordering};

use bifrost_types::AccountId;

static ATTACHMENTS: AtomicU64 = AtomicU64::new(0);

/// Allocate an attachment number together with its root span.
pub(crate) fn account_span(account_id: &AccountId) -> (u64, tracing::Span) {
    let attachment = ATTACHMENTS
        .fetch_add(1, Ordering::Relaxed)
        .saturating_add(1);
    let span = tracing::info_span!(
        target: "bifrost.sync.account",
        parent: None,
        "bifrost.sync.account",
        account_id = %account_id.0,
        attachment,
    );
    (attachment, span)
}

/// A push provider leg can outlive the consumer wait.
pub(crate) fn push_operation_span(
    account: &tracing::Span,
    cause: &tracing::Span,
    operation: &'static str,
) -> tracing::Span {
    let make_span = || {
        tracing::info_span!(
            target: "bifrost.sync.push",
            parent: account,
            "bifrost.sync.push.operation",
            operation,
            outcome = tracing::field::Empty,
        )
    };
    // An answer can be dropped outside the subscriber that observed the ask.
    let span = cause
        .with_subscriber(|(_, dispatch)| tracing::dispatcher::with_default(dispatch, make_span))
        .or_else(|| {
            account.with_subscriber(|(_, dispatch)| {
                tracing::dispatcher::with_default(dispatch, make_span)
            })
        })
        .unwrap_or_else(make_span);
    span.follows_from(cause);
    span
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
        crate::SinkPush::Superseded => "superseded",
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

/// One logical publication reached at least one numbered receiver.
pub(crate) fn publication(kind: &'static str, token: bool) {
    #[cfg(feature = "metrics")]
    metrics::counter!(
        "bifrost_sync_publications_total",
        "kind" => kind,
        "token" => if token { "present" } else { "absent" },
    )
    .increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = (kind, token);
}

/// A fresh backfill commit vouched for `pages` more backfill data pages of
/// the numbered stream than any earlier commit of this attachment. A zero
/// delta records nothing.
pub(crate) fn backfill_pages_acknowledged(pages: u64) {
    #[cfg(feature = "metrics")]
    if pages > 0 {
        metrics::counter!("bifrost_sync_backfill_pages_acknowledged_total").increment(pages);
    }
    #[cfg(not(feature = "metrics"))]
    let _ = pages;
}

/// The writer decided whether a consumer acknowledgement advanced a checkpoint.
pub(crate) fn checkpoint_decision(outcome: &'static str) {
    #[cfg(feature = "metrics")]
    metrics::counter!("bifrost_sync_checkpoint_decisions_total", "outcome" => outcome).increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = outcome;
}

#[cfg(all(test, feature = "metrics"))]
mod tests {
    use super::*;
    use crate::{InvalidationSink as _, SinkPush, WatchEvent};
    use bifrost_types::{CursorScope, FolderId, HintPayload, MembershipScope};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use metrics_util::{CompositeKey, MetricKind};

    #[test]
    #[expect(
        clippy::mutable_key_type,
        reason = "metrics 0.25 Key caches its hash in a cell; the map is only compared"
    )]
    fn engine_telemetry_counters_record_only_bounded_labels() {
        let recorder = DebuggingRecorder::new();
        metrics::with_local_recorder(&recorder, || {
            push_intake(&crate::SinkPush::Accepted);
            push_intake(&crate::SinkPush::Accepted);
            push_intake(&crate::SinkPush::Refused(crate::WatchEvent::Disconnected));
            let sink = crate::push::InvalidationSinkInner::new();
            assert!(matches!(
                sink.push(AccountId("metric-test".into()), WatchEvent::Disconnected),
                SinkPush::NotAttached
            ));
            let ingress = sink.new_ingress(1);
            ingress.invalidate(&HintPayload::SpecificCursorScope(CursorScope::Account));
            ingress.invalidate(&HintPayload::SpecificMembership(MembershipScope::Folder(
                FolderId("second-hint".into()),
            )));
            stream_failure("retry");
            reopened("installed");
            reopened("not_installed");
            mutation_outcome("applied");
        });

        let actual: std::collections::HashMap<_, _> = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, _, _, value)| (key, value))
            .collect();
        type Counter = (&'static str, &'static [(&'static str, &'static str)], u64);
        let series: &[Counter] = &[
            ("push_intake", &[("outcome", "accepted")], 2),
            ("push_intake", &[("outcome", "refused")], 1),
            ("push_intake", &[("outcome", "not_attached")], 1),
            ("push_dropped", &[], 1),
            ("stream_failures", &[("recovery", "retry")], 1),
            ("reopens", &[("outcome", "installed")], 1),
            ("reopens", &[("outcome", "not_installed")], 1),
            ("mutation_outcomes", &[("outcome", "applied")], 1),
        ];
        let expected = series
            .iter()
            .map(|(name, labels, count)| {
                let key = metrics::Key::from_parts(format!("bifrost_sync_{name}_total"), *labels);
                (
                    CompositeKey::new(MetricKind::Counter, key),
                    DebugValue::Counter(*count),
                )
            })
            .collect();
        assert_eq!(actual, expected);
    }
}

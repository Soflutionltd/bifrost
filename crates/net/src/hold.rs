//! Shared provider holds, retained by the transport until they expire.
//!
//! The hold values themselves (`HoldDeadline`, `HoldKind`, `Held`) live in
//! `bifrost-net-core`, because the transport error reports them; this module
//! owns the Net-scoped registry that keeps them.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;
use tokio::time::Instant;

pub use bifrost_net_core::hold::{Held, HoldDeadline, HoldKind};

pub(crate) struct HoldRegistry {
    entries: Mutex<HashMap<crate::HoldKey, Held>>,
    /// Bumped after every `record` that leaves a live hold, so a request
    /// parked in claim or rate admission learns of a hold published on its
    /// key without waiting to be admitted (`HoldWatch`). One registry-wide
    /// signal rather than one per key: publications are rare (a provider
    /// throttle or quota answer), and a waiter woken for another key only
    /// re-reads its own entry and parks again, keeping its queue place.
    published: watch::Sender<u64>,
}

impl Default for HoldRegistry {
    fn default() -> Self {
        Self {
            entries: Mutex::default(),
            published: watch::Sender::new(0),
        }
    }
}

/// A key in a Net-owned registry. Dropping handles cannot erase a hold.
/// Handles look up the key on every access, so pruning expired entries cannot
/// fork an old handle away from a newly opened one.
///
/// This store decides whether a wire request may dispatch. The engine's
/// throttle bucket (scheduling of engine work) and its push-ask admission
/// (who may next ask for a subscription) can hold the same instant but enforce
/// other decisions, which is why they are not merged into it; see
/// `bifrost_sync::throttle::ThrottleBucket`.
#[derive(Clone)]
pub struct SharedHold {
    registry: Arc<HoldRegistry>,
    key: crate::HoldKey,
}

impl SharedHold {
    pub(crate) fn new(registry: Arc<HoldRegistry>, key: crate::HoldKey) -> Self {
        Self { registry, key }
    }

    #[must_use]
    pub fn key(&self) -> &str {
        self.key.as_str()
    }

    /// Keep the later deadline with its kind; quota wins an exact tie.
    pub fn record(&self, deadline: HoldDeadline, kind: HoldKind) {
        let now = Instant::now();
        {
            let mut entries = self
                .registry
                .entries
                .lock()
                .expect("hold registry poisoned");
            entries.retain(|_, held| held.deadline.instant > now);
            if deadline.instant <= now {
                return;
            }
            let candidate = Held::new(deadline, kind);
            entries
                .entry(self.key.clone())
                .and_modify(|held| {
                    if deadline.instant > held.deadline.instant
                        || (deadline.instant == held.deadline.instant
                            && kind == HoldKind::QuotaExhausted)
                    {
                        *held = candidate;
                    }
                })
                .or_insert(candidate);
        }
        // Published after the entry is committed and outside its lock, so a
        // woken waiter's `current()` sees it.
        self.registry
            .published
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    #[must_use]
    pub fn current(&self) -> Option<Held> {
        let now = Instant::now();
        let mut entries = self
            .registry
            .entries
            .lock()
            .expect("hold registry poisoned");
        entries.retain(|_, held| held.deadline.instant > now);
        entries.get(&self.key).copied()
    }

    /// Watch this key for a hold. Subscribed before the caller's own
    /// `current()` check, so a hold recorded between that check and the
    /// wait is never missed.
    pub(crate) fn watch(&self) -> HoldWatch {
        HoldWatch {
            published: self.registry.published.subscribe(),
            hold: self.clone(),
        }
    }
}

/// A subscription to one key's hold (`SharedHold::watch`).
pub(crate) struct HoldWatch {
    published: watch::Receiver<u64>,
    hold: SharedHold,
}

impl HoldWatch {
    /// Resolves with the key's live hold: at once if one is current,
    /// otherwise on the first publication that leaves one. A publication
    /// for another key, or a hold that expired before it was looked at,
    /// keeps waiting. Cancellation-safe.
    pub(crate) async fn held(&mut self) -> Held {
        loop {
            if let Some(held) = self.hold.current() {
                return held;
            }
            if self.published.changed().await.is_err() {
                // The sender lives in the registry this watch keeps alive,
                // so this never happens; never resolve rather than spin.
                std::future::pending::<()>().await;
            }
        }
    }

    /// Run an admission wait unless this key is held first. The hold is
    /// polled first, and the admission future is owned here, so a hold
    /// that wins drops it (its queue place and any partial grant with it).
    pub(crate) async fn unless_held<F: std::future::Future>(
        watch: Option<&mut Self>,
        admission: F,
    ) -> Result<F::Output, Held> {
        let Some(watch) = watch else {
            return Ok(admission.await);
        };
        tokio::select! {
            biased;
            held = watch.held() => Err(held),
            admitted = admission => Ok(admitted),
        }
    }
}

/// The hold settings a gated download applies
/// (`AccountNet::download_stream_gated`). Narrow on purpose: a download
/// keeps its own `Range`, status and claim rules, so a caller can add a hold
/// gate and a header-time error observer and nothing else.
#[derive(Clone, Default)]
pub struct DownloadGate {
    /// Refuse (or, with `absorb_short_holds`, sleep through) this key's hold.
    pub hold_key: Option<crate::HoldKey>,
    /// See `RequestBuilder::absorb_short_holds`; ignored without `hold_key`.
    pub absorb_short_holds: bool,
    /// See `RequestBuilder::observe_error_status`.
    pub on_error_status: Option<ErrorStatusObserver>,
}

/// A header-time error observer (`RequestBuilder::observe_error_status`).
pub type ErrorStatusObserver = Arc<dyn Fn(&crate::FinalResponse) + Send + Sync>;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{Canned, ScriptedDispatch, canned, scripted_net};
    use crate::{
        AccountId, AccountSpec, ConcurrencyLimit, Error, NetConfig, RateLimit, RetryPolicy,
    };
    use bifrost_types::{AccountOperation, Cause, Protocol, Provider, TransmissionState};
    use futures::FutureExt;
    use reqwest::StatusCode;
    use std::time::{Duration, SystemTime};

    fn deadline(seconds: u64) -> HoldDeadline {
        let wall = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        HoldDeadline::new(wall + Duration::from_secs(seconds), wall, Instant::now())
    }

    fn account(net: &crate::Net) -> crate::AccountNet {
        net.attach_account(AccountId("holds".into()), AccountSpec::new(None))
    }

    #[tokio::test(start_paused = true)]
    async fn hold_registry_survives_all_handles_and_reopen() {
        let script = ScriptedDispatch::new([]);
        let net = scripted_net(&script, NetConfig::default());
        let gate = net.shared_hold("project");
        let end = deadline(60);
        gate.record(end, HoldKind::QuotaExhausted);
        drop(gate);
        let first = account(&net);
        drop(first);
        let reopened = account(&net);
        let error = reopened
            .get("https://hold.test")
            .without_bearer_auth()
            .hold_gate("project")
            .send()
            .await
            .err()
            .expect("held request fails");
        assert!(
            matches!(error, Error::LocalHold { held, evidence, .. } if held.deadline == end && evidence.attempts().is_empty())
        );
        assert!(script.requests().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn hold_kind_follows_the_winning_deadline_and_quota_wins_ties() {
        let script = ScriptedDispatch::new([]);
        let net = scripted_net(&script, NetConfig::default());
        let gate = net.shared_hold("merge");
        let long = deadline(100);
        gate.record(long, HoldKind::QuotaExhausted);
        gate.record(deadline(10), HoldKind::RateLimited);
        assert_eq!(
            gate.current(),
            Some(Held::new(long, HoldKind::QuotaExhausted))
        );
        gate.record(long, HoldKind::RateLimited);
        assert_eq!(gate.current().unwrap().kind, HoldKind::QuotaExhausted);
        let later = deadline(200);
        gate.record(later, HoldKind::RateLimited);
        assert_eq!(
            gate.current(),
            Some(Held::new(later, HoldKind::RateLimited))
        );
        gate.record(later, HoldKind::QuotaExhausted);
        assert_eq!(gate.current().unwrap().kind, HoldKind::QuotaExhausted);
    }

    /// An absorbing gate sleeps a short hold and dispatches after it, refuses
    /// a hold longer than `max_absorbed_wait` without dispatching, and counts
    /// every hold it has slept against that one allowance, so successive
    /// extensions cannot keep it asleep past it.
    #[tokio::test(start_paused = true)]
    async fn an_absorbing_gate_sleeps_short_holds_and_refuses_long_ones() {
        let script = ScriptedDispatch::new([canned(StatusCode::OK, b"")]);
        let net = scripted_net(&script, NetConfig::default());
        let account = account(&net);
        let gate = net.shared_hold("absorb");
        let send = || {
            account
                .get("https://hold.test")
                .without_bearer_auth()
                .hold_gate("absorb")
                .absorb_short_holds()
                .send()
        };

        gate.record(deadline(3), HoldKind::RateLimited);
        let start = Instant::now();
        send().await.expect("dispatched after the short hold");
        assert!(start.elapsed() >= Duration::from_secs(3));
        assert_eq!(script.requests().len(), 1);

        gate.record(deadline(60), HoldKind::RateLimited);
        assert!(matches!(send().await, Err(Error::LocalHold { .. })));
        assert_eq!(script.requests().len(), 1);
        tokio::time::advance(Duration::from_secs(60)).await;

        // Each hold alone is short, but a second one past what is left of
        // the allowance refuses.
        let renewing = gate.clone();
        let extender = tokio::spawn(async move {
            // Mid-sleep: the hold now ends at 6 s, 3 s past the wake-up,
            // and only 2 s of the allowance remain.
            tokio::time::sleep(Duration::from_secs(2)).await;
            renewing.record(deadline(4), HoldKind::RateLimited);
        });
        gate.record(deadline(3), HoldKind::RateLimited);
        assert!(matches!(send().await, Err(Error::LocalHold { .. })));
        extender.await.unwrap();
        assert_eq!(script.requests().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn hold_expiry_reuses_old_and_new_handles_without_forking() {
        let script = ScriptedDispatch::new([]);
        let net = scripted_net(&script, NetConfig::default());
        let old = net.shared_hold("expiry");
        old.record(deadline(1), HoldKind::QuotaExhausted);
        tokio::time::advance(Duration::from_secs(1)).await;
        let new = net.shared_hold("expiry");
        assert!(new.current().is_none());
        old.record(deadline(10), HoldKind::RateLimited);
        assert_eq!(old.current(), new.current());
        assert!(new.current().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn hold_refusals_never_extend_the_deadline_and_report_remaining_time() {
        let script = ScriptedDispatch::new([]);
        let net = scripted_net(&script, NetConfig::default());
        let account = account(&net);
        let gate = net.shared_hold("repeat");
        let end = deadline(60);
        gate.record(end, HoldKind::RateLimited);
        for elapsed in [0, 10, 10] {
            tokio::time::advance(Duration::from_secs(elapsed)).await;
            let error = account
                .get("https://hold.test")
                .without_bearer_auth()
                .hold_gate("repeat")
                .send()
                .await
                .err()
                .expect("held request fails");
            let error = crate::into_account_error_with_throttle_scope(
                error,
                crate::NetErrorContext {
                    operation: AccountOperation::SyncInventory,
                    provider: Some(Provider::Gmail),
                    protocol: Protocol::Gmail,
                    scope: None,
                },
                Some(bifrost_types::ThrottleScope::Account),
            );
            let Cause::Server(bifrost_types::ServerCause::RateLimited { retry_hint, .. }) =
                error.chain().outermost()
            else {
                panic!("rate cause")
            };
            // The enforced deadline itself, never extended by a refusal,
            // so its remaining time shrinks as the clock advances.
            assert_eq!(
                *retry_hint,
                Some(bifrost_types::RetryHint::Until(end.instant))
            );
            assert_eq!(
                retry_hint.map(|hint| hint.min_delay(std::time::SystemTime::now())),
                Some(end.remaining())
            );
            assert!(error.chain().iter().any(|cause| matches!(cause, Cause::Attempt(attempt) if attempt.transmission_state == TransmissionState::Unsent)));
            assert_eq!(gate.current().unwrap().deadline, end);
        }
        assert!(script.requests().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn hold_recorded_during_concurrency_admission_prevents_dispatch() {
        let script = ScriptedDispatch::new([Canned::Pending]);
        let net = scripted_net(&script, NetConfig::default());
        let account = account(&net);
        let limit = ConcurrencyLimit::new(1);
        let mut first = Box::pin(
            account
                .get("https://hold.test")
                .without_bearer_auth()
                .concurrency_limit(limit.clone())
                .send(),
        );
        assert!(first.as_mut().now_or_never().is_none());
        assert_eq!(script.requests().len(), 1);
        let mut queued = Box::pin(
            account
                .get("https://hold.test")
                .without_bearer_auth()
                .concurrency_limit(limit)
                .hold_gate("parked")
                .send(),
        );
        assert!(queued.as_mut().now_or_never().is_none());
        net.shared_hold("parked")
            .record(deadline(60), HoldKind::QuotaExhausted);
        drop(first);
        assert!(matches!(queued.await, Err(Error::LocalHold { .. })));
        assert_eq!(script.requests().len(), 1);
    }

    /// A hold already known is decided before the request queues for a
    /// claim: it refuses at once against a limit another request fills.
    #[tokio::test(start_paused = true)]
    async fn a_known_hold_refuses_without_queueing_for_a_claim() {
        let script = ScriptedDispatch::new([Canned::Pending]);
        let net = scripted_net(&script, NetConfig::default());
        let account = account(&net);
        let limit = ConcurrencyLimit::new(1);
        let mut first = std::pin::pin!(
            account
                .get("https://hold.test")
                .without_bearer_auth()
                .concurrency_limit(limit.clone())
                .send()
        );
        assert!(first.as_mut().now_or_never().is_none());
        net.shared_hold("parked")
            .record(deadline(60), HoldKind::QuotaExhausted);
        let refused = account
            .get("https://hold.test")
            .without_bearer_auth()
            .concurrency_limit(limit)
            .hold_gate("parked")
            .absorb_short_holds()
            .send()
            .now_or_never();
        assert!(
            matches!(refused, Some(Err(Error::LocalHold { .. }))),
            "the known hold refused before the claim queue"
        );
        assert_eq!(script.requests().len(), 1);
    }

    /// An absorbing gate sleeps a short known hold holding no claim, so a
    /// sibling on the same limit runs during the sleep.
    #[tokio::test(start_paused = true)]
    async fn an_absorbed_hold_sleeps_without_holding_capacity() {
        let script = ScriptedDispatch::new([
            canned(StatusCode::OK, b"sibling"),
            canned(StatusCode::OK, b"absorbed"),
        ]);
        let net = scripted_net(&script, NetConfig::default());
        let account = account(&net);
        let limit = ConcurrencyLimit::new(1);
        net.shared_hold("short")
            .record(deadline(3), HoldKind::RateLimited);
        let mut absorbing = Box::pin(
            account
                .get("https://hold.test/absorbed")
                .without_bearer_auth()
                .concurrency_limit(limit.clone())
                .hold_gate("short")
                .absorb_short_holds()
                .send(),
        );
        assert!(absorbing.as_mut().now_or_never().is_none());
        let sibling = account
            .get("https://hold.test/sibling")
            .without_bearer_auth()
            .concurrency_limit(limit)
            .send()
            .now_or_never()
            .expect("the sibling is not queued behind the sleeping request")
            .expect("sibling succeeds");
        assert_eq!(sibling.body, bytes::Bytes::from_static(b"sibling"));
        let absorbed = absorbing.await.expect("dispatched after the hold");
        assert_eq!(absorbed.body, bytes::Bytes::from_static(b"absorbed"));
    }

    /// A short hold recorded while an absorbing request queued for its
    /// claim is slept, with the claim released, rather than refused.
    #[tokio::test(start_paused = true)]
    async fn an_absorbing_gate_sleeps_a_hold_recorded_while_it_queued() {
        let script = ScriptedDispatch::new([Canned::Pending, canned(StatusCode::OK, b"absorbed")]);
        let net = scripted_net(&script, NetConfig::default());
        let account = account(&net);
        let limit = ConcurrencyLimit::new(1);
        let mut first = Box::pin(
            account
                .get("https://hold.test")
                .without_bearer_auth()
                .concurrency_limit(limit.clone())
                .send(),
        );
        assert!(first.as_mut().now_or_never().is_none());
        let queued = tokio::spawn({
            let account = account.clone();
            async move {
                account
                    .get("https://hold.test/absorbed")
                    .without_bearer_auth()
                    .concurrency_limit(limit)
                    .hold_gate("late")
                    .absorb_short_holds()
                    .send()
                    .await
            }
        });
        tokio::task::yield_now().await;
        net.shared_hold("late")
            .record(deadline(3), HoldKind::RateLimited);
        drop(first);
        let start = Instant::now();
        let absorbed = queued.await.unwrap().expect("dispatched after the hold");
        assert!(start.elapsed() >= Duration::from_secs(3));
        assert_eq!(absorbed.body, bytes::Bytes::from_static(b"absorbed"));
        assert_eq!(script.requests().len(), 2);
    }

    /// A hold published while a request is parked in rate admission ends
    /// the wait at once, before any refill could admit it, and releases its
    /// claim, so a sibling on the same limit is not blocked behind it. A
    /// publication on another key leaves it parked.
    #[tokio::test(start_paused = true)]
    async fn hold_recorded_during_rate_admission_prevents_dispatch() {
        let script = ScriptedDispatch::new([
            canned(StatusCode::OK, b""),
            canned(StatusCode::OK, b"sibling"),
        ]);
        let net = scripted_net(&script, NetConfig::default());
        let mut spec = AccountSpec::new(None);
        spec.hosts = vec![RateLimit::new("hold.test", 1.0, 1, 1)];
        let account = net.attach_account(AccountId("rate".into()), spec);
        let limit = ConcurrencyLimit::new(1);
        account
            .get("https://hold.test")
            .without_bearer_auth()
            .send()
            .await
            .unwrap();
        let mut queued = std::pin::pin!(
            account
                .get("https://hold.test")
                .without_bearer_auth()
                .concurrency_limit(limit.clone())
                .hold_gate("rate")
                .send()
        );
        assert!(queued.as_mut().now_or_never().is_none());
        net.shared_hold("elsewhere")
            .record(deadline(60), HoldKind::RateLimited);
        assert!(queued.as_mut().now_or_never().is_none());
        net.shared_hold("rate")
            .record(deadline(60), HoldKind::RateLimited);
        assert!(matches!(
            queued.as_mut().now_or_never(),
            Some(Err(Error::LocalHold { .. }))
        ));
        assert_eq!(script.requests().len(), 1);
        // The claim went with the wait: an ungated sibling takes the limit
        // and the token the held request never debited.
        // Polled only after one refill period, so it completes on its first
        // poll if, and only if, the claim and the token are free.
        tokio::time::advance(Duration::from_secs(1)).await;
        let sibling = account
            .get("https://hold.test/sibling")
            .without_bearer_auth()
            .concurrency_limit(limit)
            .send()
            .now_or_never()
            .expect("the sibling is not queued behind the held request")
            .expect("sibling succeeds");
        assert_eq!(sibling.body, bytes::Bytes::from_static(b"sibling"));
    }

    /// A hold published while a request queues for a claim ends that wait
    /// at once, with the claim's holder still running.
    #[tokio::test(start_paused = true)]
    async fn hold_recorded_during_a_claim_wait_refuses_without_the_claim() {
        let script = ScriptedDispatch::new([Canned::Pending]);
        let net = scripted_net(&script, NetConfig::default());
        let account = account(&net);
        let limit = ConcurrencyLimit::new(1);
        let mut first = std::pin::pin!(
            account
                .get("https://hold.test")
                .without_bearer_auth()
                .concurrency_limit(limit.clone())
                .send()
        );
        assert!(first.as_mut().now_or_never().is_none());
        let mut queued = std::pin::pin!(
            account
                .get("https://hold.test")
                .without_bearer_auth()
                .concurrency_limit(limit)
                .hold_gate("claim")
                .send()
        );
        assert!(queued.as_mut().now_or_never().is_none());
        net.shared_hold("claim")
            .record(deadline(60), HoldKind::QuotaExhausted);
        assert!(matches!(
            queued.as_mut().now_or_never(),
            Some(Err(Error::LocalHold { .. }))
        ));
        assert!(first.as_mut().now_or_never().is_none());
        assert_eq!(script.requests().len(), 1);
    }

    async fn retry_is_refused(status: StatusCode) {
        let script = ScriptedDispatch::new([canned(status, b"provider quota")]);
        let net = scripted_net(&script, NetConfig::default());
        let account = account(&net);
        let gate = net.shared_hold("retry");
        let end = deadline(60);
        let mut policy = RetryPolicy::default();
        policy.statuses.push(status);
        policy.max_backoff = Duration::ZERO;
        let error = account
            .get("https://hold.test")
            .without_bearer_auth()
            .retry(policy)
            .hold_gate("retry")
            .observe_errors(move |response| {
                assert_eq!(response.status, status);
                assert_eq!(response.body.as_ref(), b"provider quota");
                gate.record(end, HoldKind::QuotaExhausted);
            })
            .send()
            .await
            .err()
            .expect("held request fails");
        let Error::LocalHold { evidence, held, .. } = &error else {
            panic!("local refusal: {error:?}")
        };
        assert_eq!(held.deadline, end);
        assert_eq!(evidence.attempts().len(), 1);
        assert!(
            matches!(&evidence.attempts()[0], Error::Status { code, body, .. } if *code == status && body.as_ref() == b"provider quota")
        );
        let error = crate::into_account_error_with_throttle_scope(
            error,
            crate::NetErrorContext {
                operation: AccountOperation::Send,
                provider: Some(Provider::Gmail),
                protocol: Protocol::Gmail,
                scope: None,
            },
            Some(bifrost_types::ThrottleScope::Account),
        );
        let states: Vec<_> = error
            .chain()
            .iter()
            .filter_map(|cause| match cause {
                Cause::Attempt(a) => Some(a.transmission_state),
                _ => None,
            })
            .collect();
        assert!(!states.is_empty());
        assert!(
            states
                .iter()
                .all(|state| *state == TransmissionState::Acknowledged)
        );
        assert_eq!(script.requests().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn hold_hook_refuses_internal_retry_after_429() {
        retry_is_refused(StatusCode::TOO_MANY_REQUESTS).await;
    }

    #[tokio::test(start_paused = true)]
    async fn hold_hook_refuses_internal_retry_after_403() {
        retry_is_refused(StatusCode::FORBIDDEN).await;
    }

    #[tokio::test(start_paused = true)]
    async fn hold_hook_observes_capped_error_prefix_only() {
        let script = ScriptedDispatch::new([
            Canned::Response {
                status: StatusCode::BAD_REQUEST,
                headers: Default::default(),
                body: bytes::Bytes::from(vec![b'x'; crate::STATUS_BODY_CAP + 100]),
            },
            canned(StatusCode::TEMPORARY_REDIRECT, b"redirect body"),
            canned(StatusCode::OK, b"success"),
        ]);
        let net = scripted_net(&script, NetConfig::default());
        let account = account(&net);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        for expected in [400, 307, 200] {
            let calls = Arc::clone(&calls);
            let result = account
                .get("https://hold.test")
                .without_bearer_auth()
                .observe_errors(move |response| {
                    calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    assert_eq!(response.status.as_u16(), 400);
                    assert!(
                        response
                            .body
                            .starts_with(&vec![b'x'; crate::STATUS_BODY_CAP])
                    );
                    assert!(response.body.ends_with(b" ... (truncated)"));
                })
                .send()
                .await;
            if expected == 400 {
                assert!(result.is_err());
            } else {
                let response = result.unwrap();
                assert_eq!(
                    response.body.as_ref(),
                    if expected == 307 {
                        b"redirect body".as_slice()
                    } else {
                        b"success".as_slice()
                    }
                );
            }
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    }
    #[tokio::test(start_paused = true)]
    async fn hold_recorded_during_token_refresh_prevents_dispatch() {
        struct ParkedToken(Mutex<Option<tokio::sync::oneshot::Receiver<crate::AccessToken>>>);
        impl crate::TokenSource for ParkedToken {
            fn current(&self) -> crate::AccountFuture<Result<crate::AccessToken, Error>> {
                let receiver = self.0.lock().unwrap().take().expect("one token lookup");
                Box::pin(async move { Ok(receiver.await.expect("token supplied")) })
            }
            fn refresh(&self) -> crate::AccountFuture<Result<crate::AccessToken, Error>> {
                self.current()
            }
        }
        let script = ScriptedDispatch::new([]);
        let net = scripted_net(&script, NetConfig::default());
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let source = Arc::new(ParkedToken(Mutex::new(Some(receiver))));
        let account = net.attach_account(AccountId("token".into()), AccountSpec::new(Some(source)));
        let mut request = Box::pin(account.get("https://hold.test").hold_gate("token").send());
        assert!(request.as_mut().now_or_never().is_none());
        net.shared_hold("token")
            .record(deadline(60), HoldKind::QuotaExhausted);
        sender.send(crate::AccessToken::new("fresh", None)).unwrap();
        assert!(matches!(request.await, Err(Error::LocalHold { .. })));
        assert!(script.requests().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn hold_between_attempts_preserves_inflight_outcome_and_reconciliation() {
        struct HoldingDispatch {
            script: Arc<ScriptedDispatch>,
            gate: Arc<Mutex<Option<SharedHold>>>,
        }
        impl crate::request::Dispatch for HoldingDispatch {
            fn send(
                &self,
                request: reqwest::RequestBuilder,
            ) -> crate::AccountFuture<Result<reqwest::Response, Error>> {
                let result = crate::request::Dispatch::send(&*self.script, request);
                let gate = Arc::clone(&self.gate);
                Box::pin(async move {
                    let result = result.await;
                    gate.lock()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .record(deadline(60), HoldKind::RateLimited);
                    result
                })
            }
            fn dial(
                &self,
                host: String,
                port: u16,
            ) -> crate::AccountFuture<std::io::Result<crate::proxy::TunnelStream>> {
                crate::request::Dispatch::dial(&*self.script, host, port)
            }
        }
        let script = ScriptedDispatch::new([Canned::Error(Error::Network {
            message: "earlier inflight reset".into(),
            transmission_state: TransmissionState::InFlight,
            source: None,
        })]);
        let gate = Arc::new(Mutex::new(None));
        let net = crate::Net::new_with_dispatch(
            NetConfig::default(),
            Arc::new(HoldingDispatch {
                script: Arc::clone(&script),
                gate: Arc::clone(&gate),
            }),
        )
        .unwrap();
        *gate.lock().unwrap() = Some(net.shared_hold("between"));
        let policy = RetryPolicy {
            max_backoff: Duration::ZERO,
            ..RetryPolicy::default()
        };
        let error = account(&net)
            .post("https://hold.test")
            .idempotent(true)
            .without_bearer_auth()
            .retry(policy)
            .hold_gate("between")
            .send()
            .await
            .err()
            .expect("retry refused");
        let Error::LocalHold { evidence, .. } = &error else {
            panic!("local refusal")
        };
        assert!(
            matches!(evidence.attempts(), [Error::Network { transmission_state: TransmissionState::InFlight, message, .. }] if message == "earlier inflight reset")
        );
        let error = crate::into_account_error_with_throttle_scope(
            error,
            crate::NetErrorContext {
                operation: AccountOperation::Send,
                provider: Some(Provider::Gmail),
                protocol: Protocol::Gmail,
                scope: None,
            },
            Some(bifrost_types::ThrottleScope::Account),
        );
        // The request is idempotent, so the earlier in-flight attempt was
        // explicitly replayable and is not commit evidence (reference/net/errors.md,
        // "Attempt ledger and refusal"): the hold is a retry, not a reconcile. The in-flight
        // attempt stays in the cause chain as evidence.
        assert!(
            matches!(error.recovery(), bifrost_types::RecoveryClass::Retry(_)),
            "{:?}",
            error.recovery()
        );
        assert!(error.chain().iter().any(|cause| matches!(cause, Cause::Attempt(a) if a.transmission_state == TransmissionState::InFlight)));
        assert!(
            error
                .chain()
                .iter()
                .any(|cause| matches!(cause, Cause::Transport(_)))
        );
        assert_eq!(script.requests().len(), 1);
    }
    #[tokio::test(start_paused = true)]
    async fn hold_hook_observes_error_even_when_body_deadline_expires() {
        let script = ScriptedDispatch::new([Canned::StreamThenStall {
            status: StatusCode::FORBIDDEN,
            headers: Default::default(),
            chunks: vec![bytes::Bytes::from_static(b"prefix")],
        }]);
        let net = scripted_net(&script, NetConfig::default());
        let observed = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&observed);
        let error = account(&net)
            .get("https://hold.test")
            .without_bearer_auth()
            .timeout(Duration::from_secs(1))
            .observe_errors(move |response| sink.lock().unwrap().push(response.clone()))
            .send()
            .await
            .err()
            .expect("body deadline expires");
        // A stalled 403 body keeps the received status (with a timeout
        // marker on the captured prefix) instead of collapsing to Timeout.
        assert!(matches!(
            error.terminal(),
            Error::Status { code, body, .. }
                if *code == StatusCode::FORBIDDEN
                    && body.as_ref() == b"prefix ... (body read timed out)"
        ));
        let observed = observed.lock().unwrap();
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].status, StatusCode::FORBIDDEN);
        assert_eq!(
            observed[0].body.as_ref(),
            b"prefix ... (body read timed out)"
        );
    }
    async fn review_r1_committed_attempt(status: StatusCode, operation: AccountOperation) {
        struct CommitDispatch {
            script: Arc<ScriptedDispatch>,
            gate: Arc<Mutex<Option<SharedHold>>>,
        }
        impl crate::request::Dispatch for CommitDispatch {
            fn send(
                &self,
                request: reqwest::RequestBuilder,
            ) -> crate::AccountFuture<Result<reqwest::Response, Error>> {
                let result = crate::request::Dispatch::send(&*self.script, request);
                let gate = Arc::clone(&self.gate);
                Box::pin(async move {
                    let response = result.await;
                    gate.lock()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .record(deadline(60), HoldKind::QuotaExhausted);
                    response
                })
            }
            fn dial(
                &self,
                host: String,
                port: u16,
            ) -> crate::AccountFuture<std::io::Result<crate::proxy::TunnelStream>> {
                crate::request::Dispatch::dial(&*self.script, host, port)
            }
        }
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(reqwest::header::LOCATION, "/result".parse().unwrap());
        let script = ScriptedDispatch::new([Canned::Response {
            status,
            headers,
            body: bytes::Bytes::from_static(b"mutation outcome"),
        }]);
        let gate = Arc::new(Mutex::new(None));
        let net = crate::Net::new_with_dispatch(
            NetConfig::default(),
            Arc::new(CommitDispatch {
                script: Arc::clone(&script),
                gate: Arc::clone(&gate),
            }),
        )
        .unwrap();
        *gate.lock().unwrap() = Some(net.shared_hold("committed"));
        let mut policy = RetryPolicy {
            max_backoff: Duration::ZERO,
            ..RetryPolicy::default()
        };
        policy.statuses.push(status);
        let error = account(&net)
            .post("https://hold.test/commit")
            .without_bearer_auth()
            .hold_gate("committed")
            .retry(policy)
            .send()
            .await
            .err()
            .expect("the committed mutation must not succeed through a replacement attempt");
        if status == StatusCode::FORBIDDEN {
            assert!(
                matches!(&error, Error::AttemptHistory { evidence, .. } if evidence.verdict() == crate::CommitEvidence::MayHaveCommitted && evidence.attempts().is_empty())
            );
            assert!(matches!(
                error.terminal(),
                Error::RetryBudgetExhausted { .. }
            ));
            assert!(net.shared_hold("committed").current().is_some());
        } else {
            assert!(
                matches!(&error, Error::LocalHold { evidence, .. } if evidence.attempts().len() == 1)
            );
        }
        let error = crate::into_account_error_with_throttle_scope(
            error,
            crate::NetErrorContext {
                operation,
                provider: Some(Provider::Gmail),
                protocol: Protocol::Gmail,
                scope: None,
            },
            Some(bifrost_types::ThrottleScope::Account),
        );
        assert!(
            matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(advice) if advice.reason == if status == StatusCode::FORBIDDEN { bifrost_types::ReconcileReason::PartialCompletionSignal } else { bifrost_types::ReconcileReason::ThrottledMidFlight }),
            "must reconcile the original mutation: {:?}",
            error.recovery()
        );
        if status == StatusCode::FORBIDDEN {
            assert!(
                matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(advice) if advice.guidance.actions == [bifrost_types::ReconcileAction::CheckTarget, bifrost_types::ReconcileAction::DedupeByClientId]),
                "{:?}",
                error.recovery()
            );
        }
        assert!(
            matches!(error.chain().iter().find(|cause| matches!(cause, Cause::Attempt(_))), Some(Cause::Attempt(attempt)) if attempt.transmission_state == TransmissionState::InFlight)
        );
        assert_eq!(script.requests().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn review_r1_post_303_then_hold_reconciles() {
        review_r1_committed_attempt(StatusCode::SEE_OTHER, AccountOperation::Send).await;
    }
    #[tokio::test(start_paused = true)]
    async fn review_r1_post_307_then_hold_reconciles() {
        review_r1_committed_attempt(StatusCode::TEMPORARY_REDIRECT, AccountOperation::Send).await;
    }
    #[tokio::test(start_paused = true)]
    async fn review_r1_nonreplayable_post_stops_before_a_retry_hold() {
        review_r1_committed_attempt(StatusCode::FORBIDDEN, AccountOperation::Send).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_hold_after_a_possible_commit_reconciles_under_an_idempotent_operation() {
        review_r1_committed_attempt(StatusCode::SEE_OTHER, AccountOperation::SetIsRead).await;
    }

    async fn review_r1_streaming(status: StatusCode, disable_redirects: bool) {
        use futures::StreamExt;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("x-response-evidence", "headers-ready".parse().unwrap());
        let script = ScriptedDispatch::new([Canned::StreamThenStall {
            status,
            headers,
            chunks: vec![bytes::Bytes::from_static(b"prefix")],
        }]);
        let net = scripted_net(&script, NetConfig::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let sink = Arc::clone(&calls);
        let mut request = account(&net)
            .get("https://hold.test/stream")
            .without_bearer_auth()
            .observe_errors(move |_| {
                sink.fetch_add(1, Ordering::Relaxed);
            });
        if disable_redirects {
            request = request.follow_redirects(crate::FollowRedirects::Disabled);
        }
        let mut response = tokio::time::timeout(Duration::from_secs(1), request.send_streaming())
            .await
            .expect("headers must arrive without draining the stalled body")
            .expect("streaming headers");
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()["x-response-evidence"], "headers-ready");
        assert_eq!(response.bytes_in.bytes_in(), 0);
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(
            response.body.next().await.unwrap().unwrap().as_ref(),
            b"prefix"
        );
        assert_eq!(response.bytes_in.bytes_in(), 6);
        assert!(
            response.body.next().now_or_never().is_none(),
            "body remains stalled after the prefix"
        );
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn review_r1_success_streaming_headers_precede_stalled_body() {
        review_r1_streaming(StatusCode::OK, false).await;
    }
    #[tokio::test(start_paused = true)]
    async fn review_r1_disabled_redirect_streaming_headers_precede_stalled_body() {
        review_r1_streaming(StatusCode::TEMPORARY_REDIRECT, true).await;
    }
    #[tokio::test(start_paused = true)]
    async fn review_r1_passthrough_streaming_headers_precede_stalled_body() {
        review_r1_streaming(StatusCode::TEMPORARY_REDIRECT, false).await;
    }
    fn final_review_reconciles(error: Error) {
        let error = crate::into_account_error_with_throttle_scope(
            error,
            crate::NetErrorContext {
                operation: AccountOperation::Send,
                provider: Some(Provider::Gmail),
                protocol: Protocol::Gmail,
                scope: None,
            },
            Some(bifrost_types::ThrottleScope::Account),
        );
        assert!(
            matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(_)),
            "possibly committed mutation must reconcile: {:?}",
            error.recovery()
        );
        assert!(
            matches!(error.chain().iter().find(|c| matches!(c, Cause::Attempt(_))),
            Some(Cause::Attempt(a)) if a.transmission_state == TransmissionState::InFlight)
        );
        assert!(
            error.chain().iter().any(|c| matches!(c, Cause::Attempt(a)
            if a.transmission_state == TransmissionState::Acknowledged)),
            "keep response evidence"
        );
    }

    async fn final_review_token_deadline(status: StatusCode) {
        struct Token(std::sync::atomic::AtomicUsize);
        impl crate::TokenSource for Token {
            fn current(&self) -> crate::AccountFuture<Result<crate::AccessToken, Error>> {
                let first = self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
                Box::pin(async move {
                    if !first {
                        futures::future::pending::<()>().await;
                    }
                    Ok(crate::AccessToken::new("token", None))
                })
            }
            fn refresh(&self) -> crate::AccountFuture<Result<crate::AccessToken, Error>> {
                self.current()
            }
        }
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("location", "/result".parse().unwrap());
        let script = ScriptedDispatch::new([Canned::Response {
            status,
            headers,
            body: bytes::Bytes::from_static(b"committed"),
        }]);
        let net = scripted_net(&script, NetConfig::default());
        let mut spec = AccountSpec::new(Some(Arc::new(Token(
            std::sync::atomic::AtomicUsize::new(0),
        ))));
        spec.token_max_age = Duration::ZERO;
        let account = net.attach_account(AccountId("token-deadline".into()), spec);
        let error = account
            .post("https://hold.test/commit")
            .timeout(Duration::from_secs(1))
            .send()
            .await
            .err()
            .expect("replacement token timed out");
        if status == StatusCode::UNAUTHORIZED {
            let error = crate::into_account_error_with_throttle_scope(
                error,
                crate::NetErrorContext {
                    operation: AccountOperation::Send,
                    provider: Some(Provider::Gmail),
                    protocol: Protocol::Gmail,
                    scope: None,
                },
                Some(bifrost_types::ThrottleScope::Account),
            );
            assert!(
                matches!(
                    error.recovery(),
                    bifrost_types::RecoveryClass::Retry(advice)
                        if advice.disposition == bifrost_types::RetryDisposition::SameRequest
                ),
                "a rejected POST followed by a refresh timeout remains retryable: {:?}",
                error.recovery()
            );
            assert!(error.chain().iter().any(|cause| matches!(
                cause,
                Cause::Auth(bifrost_types::AuthCause::ReauthorizationRequired { .. })
            )));
            assert!(!error.chain().iter().any(|cause| matches!(
                cause,
                Cause::Attempt(attempt)
                    if attempt.transmission_state == TransmissionState::Acknowledged
            )));
        } else {
            final_review_reconciles(error);
        }
        assert_eq!(script.requests().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn final_review_post_redirect_token_deadline_reconciles() {
        final_review_token_deadline(StatusCode::SEE_OTHER).await;
    }

    #[tokio::test(start_paused = true)]
    async fn final_review_post_auth_refresh_deadline_retries() {
        final_review_token_deadline(StatusCode::UNAUTHORIZED).await;
    }

    #[tokio::test(start_paused = true)]
    async fn final_review_retry_after_past_deadline_is_a_proven_refusal_and_retries() {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("retry-after", "60".parse().unwrap());
        let script = ScriptedDispatch::new([Canned::Response {
            status: StatusCode::TOO_MANY_REQUESTS,
            headers,
            body: bytes::Bytes::from_static(b"quota"),
        }]);
        let net = scripted_net(&script, NetConfig::default());
        let error = account(&net)
            .post("https://hold.test/commit")
            .without_bearer_auth()
            .timeout(Duration::from_secs(1))
            .send()
            .await
            .err()
            .expect("retry wait timed out");
        // A 429 is a proven refusal (`is_proven_refusal`): the quota gate
        // rejected the write before doing any work, so an enterprise user
        // expects a retry after the wait, not a reconcile of a write that
        // never happened.
        let error = crate::into_account_error_with_throttle_scope(
            error,
            crate::NetErrorContext {
                operation: AccountOperation::Send,
                provider: Some(Provider::Gmail),
                protocol: Protocol::Gmail,
                scope: None,
            },
            Some(bifrost_types::ThrottleScope::Account),
        );
        assert!(
            matches!(error.recovery(), bifrost_types::RecoveryClass::Retry(_)),
            "a refused quota write retries: {:?}",
            error.recovery()
        );
        assert_eq!(script.requests().len(), 1);
    }
    fn final_review_redirect(location: &str) -> Canned {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("location", location.parse().unwrap());
        Canned::Response {
            status: StatusCode::SEE_OTHER,
            headers,
            body: bytes::Bytes::from_static(b"committed"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn final_review_every_replacement_exit_keeps_commit_evidence() {
        let outcomes = [
            Canned::Error(Error::Cancelled),
            Canned::Error(Error::AuthLost {
                transmission_state: None,
                final_response: None,
                claims: None,
            }),
            Canned::Error(Error::Network {
                message: "replacement connect failed".into(),
                transmission_state: TransmissionState::Unsent,
                source: None,
            }),
            Canned::Error(Error::Tls {
                message: "replacement TLS failed".into(),
                transmission_state: TransmissionState::Unsent,
            }),
            Canned::Pending,
            canned(StatusCode::UNAUTHORIZED, b"replacement refused"),
            canned(StatusCode::TOO_MANY_REQUESTS, b"replacement quota"),
            Canned::StreamThenStall {
                status: StatusCode::OK,
                headers: Default::default(),
                chunks: vec![bytes::Bytes::from_static(b"partial")],
            },
            Canned::StreamThenStall {
                status: StatusCode::FORBIDDEN,
                headers: Default::default(),
                chunks: vec![bytes::Bytes::from_static(b"partial")],
            },
        ];
        for outcome in outcomes {
            let script = ScriptedDispatch::new([final_review_redirect("/result"), outcome]);
            let net = scripted_net(&script, NetConfig::default());
            let error = account(&net)
                .post("https://hold.test/commit")
                .without_bearer_auth()
                .retry(RetryPolicy::disabled())
                .timeout(Duration::from_secs(1))
                .send()
                .await
                .err()
                .expect("replacement failed");
            final_review_reconciles(error);
            assert_eq!(script.requests().len(), 2);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn final_review_redirect_processing_keeps_commit_evidence() {
        for (location, guard, max_hops) in [
            ("http://[broken", true, 10),
            ("/result", false, 10),
            ("/result", true, 0),
        ] {
            let script = ScriptedDispatch::new([final_review_redirect(location)]);
            let net = scripted_net(&script, NetConfig::default());
            let error = account(&net)
                .post("https://hold.test/commit")
                .without_bearer_auth()
                .redirect_guard(move |_, _| guard)
                .follow_redirects(crate::FollowRedirects::Enabled(
                    crate::RedirectPolicy::with_hops(max_hops),
                ))
                .send()
                .await
                .err()
                .expect("redirect processing refused");
            final_review_reconciles(error);
            assert_eq!(script.requests().len(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn final_review_replacement_rate_deadline_reconciles() {
        let script = ScriptedDispatch::new([
            canned(StatusCode::OK, b"prime"),
            final_review_redirect("https://rate.test/result"),
        ]);
        let net = scripted_net(&script, NetConfig::default());
        let mut spec = AccountSpec::new(None);
        spec.hosts = vec![RateLimit::new("rate.test", 0.01, 1, 1)];
        let account = net.attach_account(AccountId("rate-deadline".into()), spec);
        account
            .get("https://rate.test/prime")
            .without_bearer_auth()
            .send()
            .await
            .unwrap();
        let error = account
            .post("https://hold.test/commit")
            .without_bearer_auth()
            .timeout(Duration::from_secs(1))
            .send()
            .await
            .err()
            .expect("replacement rate timeout");
        final_review_reconciles(error);
        assert_eq!(script.requests().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn final_review_streaming_body_keeps_commit_evidence() {
        use futures::StreamExt;
        let script = ScriptedDispatch::new([
            final_review_redirect("/result"),
            Canned::StreamThenStall {
                status: StatusCode::OK,
                headers: Default::default(),
                chunks: vec![bytes::Bytes::from_static(b"partial")],
            },
        ]);
        let net = scripted_net(&script, NetConfig::default());
        let mut response = account(&net)
            .post("https://hold.test/commit")
            .without_bearer_auth()
            .timeout(Duration::from_secs(1))
            .send_streaming()
            .await
            .unwrap();
        assert_eq!(
            response.body.next().await.unwrap().unwrap().as_ref(),
            b"partial"
        );
        final_review_reconciles(response.body.next().await.unwrap().unwrap_err());
    }

    #[tokio::test(start_paused = true)]
    async fn final_review_buffer_ceiling_keeps_commit_evidence() {
        let script = ScriptedDispatch::new([
            final_review_redirect("/result"),
            canned(StatusCode::OK, b"oversize"),
        ]);
        let net = scripted_net(&script, NetConfig::default());
        let mut spec = AccountSpec::new(None);
        spec.max_buffered_response = Some(1);
        let account = net.attach_account(AccountId("ceiling".into()), spec);
        let error = account
            .post("https://hold.test/commit")
            .without_bearer_auth()
            .send()
            .await
            .err()
            .expect("body exceeds ceiling");
        final_review_reconciles(error);
    }
    #[tokio::test(start_paused = true)]
    async fn final_review_unsent_history_keeps_auth_classification() {
        let script = ScriptedDispatch::new([
            Canned::Error(Error::Network {
                message: "no dispatch".into(),
                transmission_state: TransmissionState::Unsent,
                source: None,
            }),
            Canned::Error(Error::AuthLost {
                transmission_state: None,
                final_response: None,
                claims: None,
            }),
        ]);
        let net = scripted_net(&script, NetConfig::default());
        let error = account(&net)
            .post("https://hold.test/commit")
            .without_bearer_auth()
            .retry(RetryPolicy {
                max_backoff: Duration::ZERO,
                ..RetryPolicy::default()
            })
            .send()
            .await
            .err()
            .expect("auth failure");
        assert!(matches!(&error, Error::AttemptHistory { evidence, .. }
            if evidence.verdict() != crate::CommitEvidence::MayHaveCommitted && matches!(evidence.attempts(), [Error::Network { transmission_state: TransmissionState::Unsent, .. }])));
        let classified = crate::into_account_error_with_throttle_scope(
            error,
            crate::NetErrorContext {
                operation: AccountOperation::Send,
                provider: None,
                protocol: Protocol::Gmail,
                scope: None,
            },
            None,
        );
        assert!(matches!(
            classified.kind(),
            bifrost_types::AccountErrorKind::Authentication(_)
        ));
        assert!(!matches!(
            classified.recovery(),
            bifrost_types::RecoveryClass::Reconcile(_)
        ));
    }
}

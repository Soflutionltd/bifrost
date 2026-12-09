//! SMTP submission transport owned by an IMAP account.
//!
//! When an `ImapAccountConfig` carries a `SmtpSubmissionConfig`, the
//! factory builds one of these and stores it on the account. The send
//! path (`compose::send_message` / `compose::draft_send`) drives it to submit
//! RFC 5322 bytes over `bifrost-smtp`, authenticating with the same
//! credentials the IMAP login uses (or an explicit override), so a
//! consumer reaches `send` through the uniform `Account` surface with no
//! IMAP-plus-SMTP composition leaking up.
//!
//! Address conversion is owned by the SMTP facade: the send path stays in
//! `bifrost_types::Address` space, and the checked
//! `Address -> bifrost_smtp::Address` reverse-path / recipient
//! conversion (bare addr-specs, no display name) happens only at
//! `bifrost_smtp::submission::Submission::submit`.

#[cfg(test)]
use std::sync::Arc;
use std::time::Duration;

use bifrost_mime::SubmissionEnvelope;
#[cfg(test)]
use bifrost_net_core::TokenSource;
use bifrost_smtp::transport::smtp::PoolConfig;
use bifrost_smtp::transport::smtp::authentication::Credentials as SmtpCredentials;
use bifrost_types::RecipientNotAccepted;
#[cfg(test)]
use bifrost_types::RecipientOutcome;
use bifrost_types::error::AccountError;

use crate::types::Credentials;

pub use bifrost_smtp::submission::{SubmissionCredentials, SubmissionTls};
/// Submission transport configuration, independent of the IMAP dial
/// config because submission host/port differ from IMAP host/port.
#[non_exhaustive]
#[derive(Clone)]
pub struct SmtpSubmissionConfig {
    /// Submission host (e.g. "smtp.example.com").
    pub host: String,
    /// TLS mode for submission.
    pub tls: SubmissionTls,
    /// Override the mode-default port when set.
    pub port: Option<u16>,
    /// Per-command timeout for the submission transport.
    pub timeout: Option<Duration>,
    /// Override the SMTP credentials. `None` reuses the IMAP account
    /// credentials (same username + password, or same identity + A1
    /// token source).
    pub credentials: Option<SubmissionCredentials>,
    /// Pool sizing for the submission transport.
    pub pool: Option<PoolConfig>,
    /// Default From address, used when a `SendRequest` omits `from` and
    /// as the MAIL FROM reverse path default.
    pub default_from: bifrost_types::Address,
    /// Append sent messages to the Sent folder unless the caller says
    /// otherwise via `SendRequest::save_to_sent`.
    pub save_to_sent_default: bool,
    /// Overall budget for getting a send submitted, measured from the call
    /// (`send_message`, `send_raw_message` or `draft_send`) to SMTP's final
    /// answer. See [`SmtpSubmissionConfig::with_submission_deadline`].
    pub submission_deadline: Option<Duration>,
    /// Overall budget for filing the Sent copy, measured from SMTP
    /// acceptance. See [`SmtpSubmissionConfig::with_sent_filing_deadline`].
    pub sent_filing_deadline: Option<Duration>,
    /// Caller-built TLS connector for the submission transport, set with
    /// [`SmtpSubmissionConfig::with_tls_connector`].
    pub(crate) tls_connector: Option<native_tls::TlsConnector>,
}

impl SmtpSubmissionConfig {
    /// Construct a submission config that reuses the IMAP credentials.
    pub fn new(
        host: impl Into<String>,
        tls: SubmissionTls,
        default_from: bifrost_types::Address,
    ) -> Self {
        Self {
            host: host.into(),
            tls,
            port: None,
            timeout: None,
            credentials: None,
            pool: None,
            default_from,
            save_to_sent_default: true,
            submission_deadline: None,
            sent_filing_deadline: None,
            tls_connector: None,
        }
    }

    /// Bound the whole submission phase of each send, from the call to
    /// SMTP's final answer: draft retrieval for `draft_send`, SMTP pool
    /// admission, dialing, TLS, authentication, bandwidth admission, every
    /// command and the body upload. The per-command `timeout` still applies
    /// inside it; each wait ends at whichever comes first.
    ///
    /// An expiry keeps the phase's evidence instead of discarding it, the way
    /// an outer `tokio::time::timeout` on `send_message` would. Before the
    /// message went out it is a retryable unsent timeout. Once the body was
    /// sent and the final reply is missing, it is the uncertain submission
    /// error with its `Reconcile` advice. A caller holding a hard deadline
    /// on a send sets this and `with_sent_filing_deadline` so that their
    /// sum fits it, instead of racing the call.
    #[must_use]
    pub fn with_submission_deadline(mut self, deadline: Duration) -> Self {
        self.submission_deadline = Some(deadline);
        self
    }

    /// Bound Sent-copy filing after SMTP accepted the message: the Sent
    /// folder refresh, IMAP pool checkout and the APPEND itself (whose
    /// command timeout is shortened to what is left). The send has already
    /// succeeded, so an expiry never turns into an error: the receipt
    /// reports `SentCopy::NotFiled` with `SentCopyNotFiled::DeadlineExpired`
    /// when no APPEND went out, or `SentCopy::Uncertain` when one may have
    /// been filed.
    #[must_use]
    pub fn with_sent_filing_deadline(mut self, deadline: Duration) -> Self {
        self.sent_filing_deadline = Some(deadline);
        self
    }

    /// Use a caller-built `native_tls::TlsConnector` for the submission
    /// TLS handshake, mirroring `ImapConfig::with_tls_connector`. This is
    /// how a consumer trusts an extra root certificate (a development
    /// relay's self-signed certificate, a corporate CA) without disabling
    /// verification: the connector's own policy is the whole policy, and
    /// the configured host still names the peer for SNI and hostname
    /// checks. It applies to `SubmissionTls::Implicit` and
    /// `SubmissionTls::StartTls` (STARTTLS stays required); with
    /// `SubmissionTls::None` there is no handshake and it is unused.
    #[must_use]
    pub fn with_tls_connector(mut self, connector: native_tls::TlsConnector) -> Self {
        self.tls_connector = Some(connector);
        self
    }

    /// Override the port (defaults follow the TLS mode: 465 / 587 / 587).
    #[must_use]
    pub fn with_port(mut self, port: u16) -> Self {
        self.port = Some(port);
        self
    }

    /// Set the per-command submission timeout.
    #[must_use]
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Use explicit submission credentials instead of reusing the IMAP
    /// login.
    #[must_use]
    pub fn with_credentials(mut self, credentials: SubmissionCredentials) -> Self {
        self.credentials = Some(credentials);
        self
    }

    /// Tune the submission connection pool.
    #[must_use]
    pub fn with_pool(mut self, pool: PoolConfig) -> Self {
        self.pool = Some(pool);
        self
    }

    /// Set whether sends append to the Sent folder by default.
    #[must_use]
    pub fn with_save_to_sent_default(mut self, save: bool) -> Self {
        self.save_to_sent_default = save;
        self
    }
}

/// Thin crate-internal wrapper around the SMTP transport plus the
/// resolved default From / save-to-sent policy, so the send path can
/// default `from` and the MAIL FROM reverse path.
pub(crate) struct SubmissionTransport {
    transport: bifrost_smtp::submission::Submission,
    pub(crate) budget: bifrost_net_core::BandwidthBudget,
    default_from: bifrost_types::Address,
    save_to_sent_default: bool,
    submission_deadline: Option<Duration>,
    sent_filing_deadline: Option<Duration>,
}

impl SubmissionTransport {
    /// The submission phase's deadline for a send that began at `started`.
    pub(crate) fn submission_deadline_from(
        &self,
        started: tokio::time::Instant,
    ) -> Option<tokio::time::Instant> {
        self.submission_deadline.map(|budget| started + budget)
    }

    /// The Sent-filing deadline, starting now (at SMTP acceptance).
    pub(crate) fn sent_filing_deadline(&self) -> Option<tokio::time::Instant> {
        self.sent_filing_deadline
            .map(|budget| tokio::time::Instant::now() + budget)
    }

    pub(crate) async fn shutdown(&self) {
        self.transport.shutdown().await;
    }

    pub(crate) fn default_from(&self) -> &bifrost_types::Address {
        &self.default_from
    }

    pub(crate) fn save_to_sent_default(&self) -> bool {
        self.save_to_sent_default
    }

    /// Build the submission transport from the config, deriving SMTP
    /// credentials from the IMAP login when the config does not override
    /// them.
    pub(crate) fn build(
        cfg: &SmtpSubmissionConfig,
        imap_credentials: &Credentials,
        meter: Option<bifrost_net_core::MeterSinkHandle>,
        bandwidth_budget: bifrost_net_core::BandwidthBudget,
    ) -> Result<Self, crate::Error> {
        Self::build_with_connector(
            cfg,
            imap_credentials,
            meter,
            bandwidth_budget,
            #[cfg(test)]
            None,
        )
    }

    pub(super) fn build_with_connector(
        cfg: &SmtpSubmissionConfig,
        imap_credentials: &Credentials,
        meter: Option<bifrost_net_core::MeterSinkHandle>,
        bandwidth_budget: bifrost_net_core::BandwidthBudget,
        #[cfg(test)] connector: Option<bifrost_smtp::transport::smtp::ScriptedConnector>,
    ) -> Result<Self, crate::Error> {
        let credentials = resolve_credentials(cfg, imap_credentials);
        let port = cfg.port.unwrap_or_else(|| {
            cfg.tls
                .port_for(bifrost_net_core::credentials::TlsService::Submission)
        });

        // A builder error here is a local submission-config fault (bad TLS
        // SNI / host), not a wire failure: surface it as InvalidInput so the
        // account boundary classifies it as a client-side request error.
        // Keep this conversion: relay/starttls_relay only construct local TLS
        // parameters, and cannot produce a network or handshake failure.
        let smtp_config_err = |e: bifrost_smtp::transport::smtp::Error| {
            crate::Error::LocalRefusal(crate::error::LocalRefusal::InvalidInput(
                e.to_string().into(),
            ))
        };
        let mut builder = bifrost_smtp::submission::SubmissionConfig::new(&cfg.host, cfg.tls)
            .map_err(smtp_config_err)?
            .transport;

        // Submission and IMAP share one account budget in each direction.
        builder = builder
            .port(port)
            .credentials(credentials)
            .bandwidth_metering(meter, Some(bandwidth_budget.clone()));
        if let Some(timeout) = cfg.timeout {
            builder = builder.timeout(Some(timeout));
        }
        if let Some(pool) = &cfg.pool {
            builder = builder.pool_config(pool.clone());
        }
        if let Some(tls) = custom_tls(cfg) {
            builder = builder.tls(tls);
        }

        #[cfg(test)]
        if let Some(connector) = connector {
            builder = builder.scripted_connector(connector);
        }
        Ok(Self {
            transport: bifrost_smtp::submission::Submission::from(
                bifrost_smtp::submission::SubmissionConfig { transport: builder },
            ),
            budget: bandwidth_budget,
            default_from: cfg.default_from.clone(),
            save_to_sent_default: cfg.save_to_sent_default,
            submission_deadline: cfg.submission_deadline,
            sent_filing_deadline: cfg.sent_filing_deadline,
        })
    }

    /// Submit with no overall deadline.
    #[cfg(test)]
    pub(crate) async fn send_rfc5322(
        &self,
        envelope: &SubmissionEnvelope,
        raw: &[u8],
        hold: Option<std::time::SystemTime>,
    ) -> Result<Vec<RecipientNotAccepted>, AccountError> {
        self.send_rfc5322_before(envelope, raw, hold, None).await
    }

    /// Submit using SMTP's shared envelope and receipt policy, every wait
    /// bounded by `deadline` (`Submission::submit_before`).
    pub(crate) async fn send_rfc5322_before(
        &self,
        envelope: &SubmissionEnvelope,
        raw: &[u8],
        hold: Option<std::time::SystemTime>,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Vec<RecipientNotAccepted>, AccountError> {
        self.transport
            .submit_before(envelope, raw, hold, deadline)
            .await
            .map(|receipt| receipt.recipients_not_accepted)
    }
}

/// The SMTP TLS policy for a caller-supplied connector, keeping the mode the
/// config names: implicit TLS stays a wrapper and STARTTLS stays required, so
/// a custom connector can widen trust but never downgrade to plaintext.
fn custom_tls(cfg: &SmtpSubmissionConfig) -> Option<bifrost_smtp::transport::smtp::Tls> {
    use bifrost_smtp::transport::smtp::{Tls, TlsParameters};
    let connector = cfg.tls_connector.clone()?;
    let parameters = || TlsParameters::from_inner(cfg.host.clone(), connector);
    match cfg.tls {
        SubmissionTls::Implicit => Some(Tls::Wrapper(parameters())),
        SubmissionTls::StartTls => Some(Tls::Required(parameters())),
        _ => None,
    }
}

/// Derive SMTP credentials: an explicit override if present, else a
/// structural copy of the IMAP login (password or A1 token source). The
/// `Arc<dyn TokenSource>` threads straight across - the same source the
/// IMAP side reads, so a rotated token is presented on both legs.
fn resolve_credentials(
    cfg: &SmtpSubmissionConfig,
    imap_credentials: &Credentials,
) -> SmtpCredentials {
    // Both protocols retain the same zeroizing storage and live token source.
    cfg.credentials.as_ref().unwrap_or(imap_credentials).clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bifrost_net_core::StaticTokenSource;

    #[tokio::test(start_paused = true)]
    async fn account_close_shuts_down_the_owned_submission_pool() {
        use crate::account::test_support::scripted_account_parts;
        use crate::connection::test_support::{driver_pair, preauth_greeting};
        use bifrost_smtp::transport::smtp::{ScriptedConnector, Transcript};
        use bifrost_types::Account;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dials = Arc::new(AtomicUsize::new(0));
        let dial_count = Arc::clone(&dials);
        let connector = ScriptedConnector::new(move || {
            dial_count.fetch_add(1, Ordering::SeqCst);
            let hello = format!(
                "EHLO {}\r\n",
                bifrost_smtp::transport::smtp::extension::ClientId::default()
            );
            Transcript::new("220 peer\r\n")
                .expect(&hello, "250-peer\r\n250 AUTH PLAIN\r\n")
                .expect("AUTH PLAIN AHVzZXIAcGFzcw==\r\n", "235 authenticated\r\n")
                .expect(&hello, "250 peer\r\n")
                .expect("MAIL FROM:<user@example.com>\r\n", "250 sender\r\n")
                .expect("RCPT TO:<to@example.com>\r\n", "250 recipient\r\n")
                .expect("DATA\r\n", "354 send\r\n")
                .expect("Subject: test\r\n\r\nbody\r\n", "")
                .expect(".\r\n", "250 delivered\r\n")
        });
        let cfg = SmtpSubmissionConfig::new(
            "smtp.invalid",
            SubmissionTls::None,
            bifrost_types::Address::bare("user@example.com"),
        );
        let submission = Arc::new(
            SubmissionTransport::build_with_connector(
                &cfg,
                &Credentials::password("user", "pass"),
                None,
                bifrost_net_core::BandwidthBudget::default(),
                Some(connector),
            )
            .unwrap(),
        );
        let envelope = SubmissionEnvelope {
            from: Some(bifrost_types::Address::bare("user@example.com")),
            recipients: vec![bifrost_types::Address::bare("to@example.com")],
        };
        let raw = b"Subject: test\r\n\r\nbody\r\n";
        submission.send_rfc5322(&envelope, raw, None).await.unwrap();
        let (conn, peer) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
        drop(peer);
        let mut parts = scripted_account_parts(conn, 1);
        parts.submission = Some(Arc::clone(&submission));
        let account = super::super::ImapAccount::new(parts);
        account.close().await.unwrap();
        // Bypass the account send gate to prove that close shut down SMTP
        // itself, rather than only making the submission unreachable.
        assert!(submission.send_rfc5322(&envelope, raw, None).await.is_err());
        assert_eq!(dials.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn submission_budget_tracks_account_cap_updates() {
        use super::super::test_support::scripted_account_parts;
        use crate::connection::test_support::{driver_pair, preauth_greeting};
        use bifrost_types::Account;
        let (conn, peer) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
        drop(peer);
        let config = SmtpSubmissionConfig::new(
            "smtp.invalid",
            SubmissionTls::None,
            bifrost_types::Address::bare("user@example.com"),
        );
        let budget = bifrost_net_core::BandwidthBudget::default();
        let submission = SubmissionTransport::build(
            &config,
            &Credentials::password("user", "pass"),
            None,
            budget.clone(),
        )
        .unwrap();
        let mut parts = scripted_account_parts(conn, 1);
        parts.bandwidth_budget = budget.clone();
        parts.submission = Some(Arc::new(submission));
        let account = super::super::ImapAccount::new(parts);
        for (requested, expected) in [(Some(17), Some(17)), (None, None)] {
            account.set_bandwidth_cap(requested.and_then(bifrost_types::BandwidthCap::new));
            assert_eq!(budget.cap(), expected);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn bandwidth_submission_and_imap_use_the_live_account_budget_in_both_directions() {
        use crate::account::test_support::scripted_account_parts;
        use crate::connection::test_support::{
            driver_pair_metered, preauth_greeting, read_line, respond, select_inbox, tag_of,
        };
        use bifrost_net_core::{BandwidthBudget, BandwidthDirection};
        use bifrost_types::Account;
        use futures::FutureExt;
        use tokio::time::{Duration, Instant};
        let budget = BandwidthBudget::default();
        let (conn, mut peer) =
            driver_pair_metered(&preauth_greeting("IMAP4rev1"), budget.clone()).await;
        select_inbox(&conn, &mut peer).await;
        let config = SmtpSubmissionConfig::new(
            "smtp.invalid",
            SubmissionTls::None,
            bifrost_types::Address::bare("user@example.com"),
        );
        let submission = Arc::new(
            SubmissionTransport::build(
                &config,
                &Credentials::password("user", "pass"),
                None,
                budget.clone(),
            )
            .unwrap(),
        );
        let mut parts = scripted_account_parts(conn, 1);
        parts.bandwidth_budget = budget;
        parts.submission = Some(Arc::clone(&submission));
        let account = super::super::ImapAccount::new(parts);
        account.set_bandwidth_cap(bifrost_types::BandwidthCap::new(64));
        // Spend the exact handle handed to SMTP's bandwidth_metering builder.
        for direction in [BandwidthDirection::Inbound, BandwidthDirection::Outbound] {
            submission.budget.admit(direction, 64).await.finish(64);
        }
        let pooled = account.pool.checkout_any().await.unwrap();
        let start = Instant::now();
        let script = async {
            let command = read_line(&mut peer).await;
            let tag = tag_of(&command);
            assert!(command.contains("UID FETCH"));
            // Check outbound independently: inbound waiting must not hide an
            // uncapped command write behind the response's one-second slot.
            assert_eq!(
                start.elapsed(),
                Duration::from_nanos(u64::try_from(command.len()).unwrap() * 1_000_000_000 / 64)
            );
            respond(
                &mut peer,
                &format!("* 1 FETCH (UID 1 BODY[] {{4}}\r\ndata)\r\n{tag} OK done\r\n"),
            )
            .await;
        };
        let set = crate::types::SequenceSet::new("1").unwrap();
        let attrs = [
            crate::types::FetchAttr::Uid,
            crate::types::FetchAttr::BodySection {
                peek: true,
                section: None,
                partial: None,
            },
        ];
        let (result, ()) = tokio::join!(
            pooled
                .connection()
                .uid_fetch(&set, &attrs, Duration::from_secs(10)),
            script
        );
        assert_eq!(result.unwrap().len(), 1);
        assert_eq!(start.elapsed(), Duration::from_secs(1));
        let mut pending = Box::pin(submission.budget.admit(BandwidthDirection::Inbound, 64));
        assert!((&mut pending).now_or_never().is_none());
        let wake = Instant::now();
        account.set_bandwidth_cap(None);
        pending.await.finish(64);
        assert_eq!(wake.elapsed(), Duration::ZERO);
    }

    #[derive(Default)]
    struct CountingSink {
        inbound: std::sync::atomic::AtomicU64,
        outbound: std::sync::atomic::AtomicU64,
    }

    impl bifrost_net_core::MeterSink for CountingSink {
        fn record_bytes_in(&self, _: &bifrost_net_core::AccountId, n: u64) {
            self.inbound
                .fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        }
        fn record_bytes_out(&self, _: &bifrost_net_core::AccountId, n: u64) {
            self.outbound
                .fetch_add(n, std::sync::atomic::Ordering::Relaxed);
        }
    }

    async fn submission_budget_contention(direction: bifrost_net_core::BandwidthDirection) {
        use bifrost_net_core::{AccountId, BandwidthBudget, MeterSinkHandle};
        use bifrost_smtp::transport::smtp::{ScriptedConnector, Transcript};
        use futures::FutureExt;
        use std::sync::atomic::Ordering;
        use tokio::time::Instant;

        let hello = format!(
            "EHLO {}\r\n",
            bifrost_smtp::transport::smtp::extension::ClientId::default()
        );
        let steps = [
            (hello.as_str(), "250-peer\r\n250 AUTH PLAIN\r\n"),
            ("AUTH PLAIN AHVzZXIAcGFzcw==\r\n", "235 authenticated\r\n"),
            (hello.as_str(), "250 peer\r\n"),
            ("MAIL FROM:<user@example.com>\r\n", "250 sender\r\n"),
            ("RCPT TO:<to@example.com>\r\n", "250 recipient\r\n"),
            ("DATA\r\n", "354 send\r\n"),
            ("Subject: test\r\n\r\nbody\r\n", ""),
            (".\r\n", "250 delivered\r\n"),
        ];
        let greeting = "220 peer\r\n";
        let expected_in =
            greeting.len() + steps.iter().map(|(_, reply)| reply.len()).sum::<usize>();
        let expected_out = steps
            .iter()
            .map(|(command, _)| command.len())
            .sum::<usize>();
        let steps: Vec<(String, String)> = steps
            .iter()
            .map(|(a, b)| (a.to_string(), b.to_string()))
            .collect();
        let connector = ScriptedConnector::new(move || {
            steps
                .iter()
                .fold(Transcript::new(greeting), |script, (command, reply)| {
                    script.expect(command, reply)
                })
        });
        let budget = BandwidthBudget::default();
        let sink = Arc::new(CountingSink::default());
        let handle = MeterSinkHandle::new(
            Arc::<CountingSink>::clone(&sink),
            AccountId("submission".into()),
        );
        let cfg = SmtpSubmissionConfig::new(
            "smtp.invalid",
            SubmissionTls::None,
            bifrost_types::Address::bare("user@example.com"),
        );
        let submission = SubmissionTransport::build_with_connector(
            &cfg,
            &Credentials::password("user", "pass"),
            Some(handle),
            budget.clone(),
            Some(connector),
        )
        .unwrap();
        use crate::account::test_support::scripted_account_parts;
        use crate::connection::test_support::{driver_pair_metered, preauth_greeting};
        use bifrost_types::Account;
        let (conn, peer) =
            driver_pair_metered(&preauth_greeting("IMAP4rev1"), budget.clone()).await;
        let submission = Arc::new(submission);
        let mut parts = scripted_account_parts(conn, 1);
        parts.bandwidth_budget = budget.clone();
        parts.submission = Some(Arc::clone(&submission));
        let account = super::super::ImapAccount::new(parts);
        // A small live account cap splits even commands across several writes.
        account.set_bandwidth_cap(bifrost_types::BandwidthCap::new(8));
        budget.admit(direction, 8).await.finish(8);
        let envelope = SubmissionEnvelope {
            from: Some(bifrost_types::Address::bare("user@example.com")),
            recipients: vec![bifrost_types::Address::bare("to@example.com")],
        };
        let start = Instant::now();
        let mut send =
            Box::pin(submission.send_rfc5322(&envelope, b"Subject: test\r\n\r\nbody\r\n", None));
        assert!((&mut send).now_or_never().is_none());
        let counter = match direction {
            bifrost_net_core::BandwidthDirection::Inbound => &sink.inbound,
            bifrost_net_core::BandwidthDirection::Outbound => &sink.outbound,
            _ => unreachable!(),
        };
        assert_eq!(counter.load(Ordering::Relaxed), 0);
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!((&mut send).now_or_never().is_none());
        assert_eq!(counter.load(Ordering::Relaxed), 0);
        send.await.unwrap();
        assert!(start.elapsed() >= Duration::from_secs(1));
        assert_eq!(sink.inbound.load(Ordering::Relaxed), expected_in as u64);
        assert_eq!(sink.outbound.load(Ordering::Relaxed), expected_out as u64);
        drop(peer);
    }

    #[tokio::test(start_paused = true)]
    async fn submission_budget_inbound_io() {
        submission_budget_contention(bifrost_net_core::BandwidthDirection::Inbound).await;
    }

    #[tokio::test(start_paused = true)]
    async fn submission_budget_outbound_io() {
        submission_budget_contention(bifrost_net_core::BandwidthDirection::Outbound).await;
    }

    /// A submission whose single dial plays `after_mail_from` once the
    /// greeting, AUTH and MAIL FROM steps are done.
    fn two_recipient_submission(
        after_mail_from: fn(
            bifrost_smtp::transport::smtp::Transcript,
        ) -> bifrost_smtp::transport::smtp::Transcript,
    ) -> (SubmissionTransport, SubmissionEnvelope) {
        use bifrost_smtp::transport::smtp::{ScriptedConnector, Transcript};
        let connector = ScriptedConnector::new(move || {
            let hello = format!(
                "EHLO {}\r\n",
                bifrost_smtp::transport::smtp::extension::ClientId::default()
            );
            after_mail_from(
                Transcript::new("220 peer\r\n")
                    .expect(&hello, "250-peer\r\n250 AUTH PLAIN\r\n")
                    .expect("AUTH PLAIN AHVzZXIAcGFzcw==\r\n", "235 authenticated\r\n")
                    .expect(&hello, "250 peer\r\n")
                    .expect("MAIL FROM:<user@example.com>\r\n", "250 sender\r\n"),
            )
        });
        let cfg = SmtpSubmissionConfig::new(
            "smtp.invalid",
            SubmissionTls::None,
            bifrost_types::Address::bare("user@example.com"),
        );
        let submission = SubmissionTransport::build_with_connector(
            &cfg,
            &Credentials::password("user", "pass"),
            None,
            bifrost_net_core::BandwidthBudget::default(),
            Some(connector),
        )
        .unwrap();
        let envelope = SubmissionEnvelope {
            from: Some(bifrost_types::Address::bare("user@example.com")),
            recipients: vec![
                bifrost_types::Address::bare("a@example.com"),
                bifrost_types::Address::bare("b@example.com"),
            ],
        };
        (submission, envelope)
    }

    #[tokio::test]
    async fn smtp_5xx_submission_restamp_stays_provider_refused() {
        use bifrost_types::{AccountOperation, Protocol, RecoveryClass};

        let (submission, envelope) = two_recipient_submission(|script| {
            script
                .expect("RCPT TO:<a@example.com>\r\n", "250 recipient\r\n")
                .expect("RCPT TO:<b@example.com>\r\n", "250 recipient\r\n")
                .expect("DATA\r\n", "354 send\r\n")
                .expect("Subject: test\r\n\r\nbody\r\n", "")
                .expect(".\r\n", "554 transaction failed\r\n")
        });
        let error = submission
            .send_rfc5322(&envelope, b"Subject: test\r\n\r\nbody\r\n", None)
            .await
            .expect_err("the relay permanently refused the message");
        assert_eq!(error.recovery(), &RecoveryClass::ProviderRefused);
        for operation in [AccountOperation::Send, AccountOperation::DraftSend] {
            let error = crate::account::error::restamp(error.clone(), operation);
            // An enterprise user expects a permanent relay refusal to stop the
            // send queue, even though IMAP owns the enclosing operation.
            assert_eq!(error.recovery(), &RecoveryClass::ProviderRefused);
            assert_eq!(error.protocol(), Some(Protocol::Smtp));
            assert_eq!(error.operation(), Some(operation));
        }
    }

    #[tokio::test]
    async fn a_partial_send_reports_the_refused_recipient_on_success() {
        let (submission, envelope) = two_recipient_submission(|script| {
            script
                .expect("RCPT TO:<a@example.com>\r\n", "250 recipient\r\n")
                .expect("RCPT TO:<b@example.com>\r\n", "550 no such user\r\n")
                .expect("DATA\r\n", "354 send\r\n")
                .expect("Subject: test\r\n\r\nbody\r\n", "")
                .expect(".\r\n", "250 delivered\r\n")
        });
        let not_accepted = submission
            .send_rfc5322(&envelope, b"Subject: test\r\n\r\nbody\r\n", None)
            .await
            .expect("a recipient accepted, so the send is a success");
        assert_eq!(not_accepted.len(), 1);
        assert_eq!(not_accepted[0].address.address, "b@example.com");
        assert_eq!(not_accepted[0].outcome, RecipientOutcome::Failed);
    }

    /// The recipient address each leg of a submission record targets.
    fn leg_recipient(targets: &bifrost_types::StepTargets) -> &str {
        match &targets.refs[..] {
            [
                bifrost_types::TargetRef {
                    scope: bifrost_types::ErrorScope::Recipient { address },
                    ..
                },
            ] => address,
            other => panic!("expected one recipient target, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn with_no_acceptance_every_recipient_outcome_rides_the_uncertain_error() {
        use bifrost_types::{
            AccountOperation, Application, RecoveryClass, ReplaySafety, StepOutcome,
        };
        // B refused at RCPT for policy, A accepted, the body sent and the
        // peer gone before the final reply, and C refused locally before the
        // transaction. A may have the message: the error must say so, never
        // speak with B's permission refusal, and still name B and C.
        let (submission, mut envelope) = two_recipient_submission(|script| {
            script
                .expect("RCPT TO:<a@example.com>\r\n", "250 recipient\r\n")
                .expect("RCPT TO:<b@example.com>\r\n", "550 5.7.1 not permitted\r\n")
                .expect("DATA\r\n", "354 send\r\n")
                .expect("Subject: test\r\n\r\nbody\r\n", "")
                .expect(".\r\n", "")
        });
        envelope
            .recipients
            .push(bifrost_types::Address::bare("c@b.example> NOTIFY=SUCCESS"));
        let err = submission
            .send_rfc5322(&envelope, b"Subject: test\r\n\r\nbody\r\n", None)
            .await
            .expect_err("no recipient acknowledged acceptance");
        for operation in [
            None,
            Some(AccountOperation::Send),
            Some(AccountOperation::DraftSend),
        ] {
            let err = match operation {
                Some(op) => crate::account::error::restamp(err.clone(), op),
                None => err.clone(),
            };
            assert!(
                matches!(err.recovery(), RecoveryClass::Reconcile(_)),
                "{operation:?}: {:?}",
                err.recovery()
            );
            let record = err.partial_commit().expect("recipient record");
            assert_eq!(record.plan().replay, ReplaySafety::AfterObservation);
            assert_eq!(record.primary().application, Application::Uncertain);
            assert_eq!(leg_recipient(&record.primary().targets), "a@example.com");
            let steps = record.steps();
            assert_eq!(steps.len(), 2, "{steps:?}");
            assert_eq!(leg_recipient(steps[0].targets()), "b@example.com");
            match steps[0].outcome() {
                StepOutcome::Failed { application, error } => {
                    assert_eq!(*application, Application::NotApplied);
                    assert!(
                        matches!(error.recovery(), RecoveryClass::NoPermission { .. }),
                        "B keeps its own disposition: {:?}",
                        error.recovery()
                    );
                }
                other => panic!("{other:?}"),
            }
            assert_eq!(
                leg_recipient(steps[1].targets()),
                envelope.recipients[2].address
            );
            assert!(matches!(
                steps[1].outcome(),
                StepOutcome::Failed {
                    application: Application::NotApplicable,
                    ..
                }
            ));
            assert!(steps.iter().all(bifrost_types::Step::target_local));
        }
    }

    #[tokio::test]
    async fn a_malformed_final_reply_with_no_acceptance_is_never_terminal_advice() {
        use bifrost_types::{Application, RecoveryClass, ReplaySafety};
        let (submission, mut envelope) = two_recipient_submission(|script| {
            script
                .expect("RCPT TO:<a@example.com>\r\n", "250 recipient\r\n")
                .expect("DATA\r\n", "354 send\r\n")
                .expect("Subject: test\r\n\r\nbody\r\n", "")
                .expect(".\r\n", "garbage\r\n")
        });
        envelope.recipients.truncate(1);
        let err = submission
            .send_rfc5322(&envelope, b"Subject: test\r\n\r\nbody\r\n", None)
            .await
            .expect_err("no recipient acknowledged acceptance");
        assert!(
            matches!(err.recovery(), RecoveryClass::Reconcile(_)),
            "{:?} / leg {:?}",
            err.recovery(),
            err.leg_recovery()
        );
        let record = err.partial_commit().expect("recipient record");
        assert_eq!(record.primary().application, Application::Uncertain);
        assert_eq!(record.plan().replay, ReplaySafety::AfterObservation);
    }

    #[tokio::test]
    async fn malformed_recipient_is_failed_without_emitting_its_rcpt_command() {
        let (submission, mut envelope) = two_recipient_submission(|script| {
            script
                .expect("RCPT TO:<b@example.com>\r\n", "250 recipient\r\n")
                .expect("DATA\r\n", "354 send\r\n")
                .expect("Subject: test\r\n\r\nbody\r\n", "")
                .expect(".\r\n", "250 delivered\r\n")
        });
        envelope.recipients[0] =
            bifrost_types::Address::bare("a@b.example> NOTIFY=SUCCESS ORCPT=rfc822;x");
        let failed = submission
            .send_rfc5322(&envelope, b"Subject: test\r\n\r\nbody\r\n", None)
            .await
            .unwrap();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].address.address, envelope.recipients[0].address);
        assert_eq!(failed[0].outcome, RecipientOutcome::Failed);
    }

    #[tokio::test]
    async fn invalid_envelope_addresses_are_refused_before_dial() {
        use bifrost_smtp::transport::smtp::ScriptedConnector;
        let cfg = SmtpSubmissionConfig::new(
            "smtp.invalid",
            SubmissionTls::None,
            bifrost_types::Address::bare("user@example.com"),
        );
        let submission = SubmissionTransport::build_with_connector(
            &cfg,
            &Credentials::password("user", "pass"),
            None,
            bifrost_net_core::BandwidthBudget::default(),
            Some(ScriptedConnector::new(|| {
                panic!("invalid envelope must not dial")
            })),
        )
        .unwrap();
        let invalid = bifrost_types::Address::bare("a@b.example> NOTIFY=SUCCESS");
        for envelope in [
            SubmissionEnvelope {
                from: Some(invalid.clone()),
                recipients: vec![bifrost_types::Address::bare("to@example.com")],
            },
            SubmissionEnvelope {
                from: Some(cfg.default_from.clone()),
                recipients: vec![invalid],
            },
        ] {
            assert!(
                submission
                    .send_rfc5322(&envelope, b"body", None)
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn unrepresentable_hold_is_refused_before_dial() {
        use bifrost_smtp::transport::smtp::ScriptedConnector;
        let cfg = SmtpSubmissionConfig::new(
            "smtp.invalid",
            SubmissionTls::None,
            bifrost_types::Address::bare("user@example.com"),
        );
        let submission = SubmissionTransport::build_with_connector(
            &cfg,
            &Credentials::password("user", "pass"),
            None,
            bifrost_net_core::BandwidthBudget::default(),
            Some(ScriptedConnector::new(|| {
                panic!("invalid hold must not dial")
            })),
        )
        .unwrap();
        let envelope = SubmissionEnvelope {
            from: Some(cfg.default_from.clone()),
            recipients: vec![bifrost_types::Address::bare("to@example.com")],
        };
        let at = std::time::UNIX_EPOCH + Duration::from_secs(1_000_000_000_000);
        assert!(jiff::Timestamp::try_from(at).is_err());
        let error = submission
            .send_rfc5322(&envelope, b"body", Some(at))
            .await
            .unwrap_err();
        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed),
        );
    }

    #[test]
    fn submission_credentials_reuse_imap_oauth() {
        let source: Arc<dyn TokenSource> = Arc::new(StaticTokenSource::new("tok", None));
        let imap = Credentials::oauth2_source("user@example.com", Arc::clone(&source));
        let cfg = SmtpSubmissionConfig::new(
            "smtp.example.com",
            SubmissionTls::Implicit,
            bifrost_types::Address::bare("user@example.com"),
        );

        let smtp = resolve_credentials(&cfg, &imap);
        match smtp {
            SmtpCredentials::OAuth2 {
                identity,
                token_source,
            } => {
                assert_eq!(identity, "user@example.com");
                // Same A1 token source threaded across the IMAP/SMTP boundary.
                assert!(Arc::ptr_eq(&token_source, &source));
            }
            _ => panic!("expected OAuth2 credentials"),
        }
    }

    #[tokio::test]
    async fn a_custom_tls_connector_keeps_the_configured_tls_mode() {
        use bifrost_smtp::transport::smtp::Tls;
        let connector = native_tls::TlsConnector::builder().build().unwrap();
        let cfg = |tls| {
            SmtpSubmissionConfig::new(
                "smtp.example.com",
                tls,
                bifrost_types::Address::bare("user@example.com"),
            )
        };
        assert!(custom_tls(&cfg(SubmissionTls::Implicit)).is_none());
        let with = |tls| cfg(tls).with_tls_connector(connector.clone());
        match custom_tls(&with(SubmissionTls::Implicit)) {
            Some(Tls::Wrapper(parameters)) => assert_eq!(parameters.domain(), "smtp.example.com"),
            other => panic!("implicit TLS must stay a wrapper: {other:?}"),
        }
        match custom_tls(&with(SubmissionTls::StartTls)) {
            Some(Tls::Required(parameters)) => assert_eq!(parameters.domain(), "smtp.example.com"),
            other => panic!("STARTTLS must stay required: {other:?}"),
        }
        assert!(custom_tls(&with(SubmissionTls::None)).is_none());
        SubmissionTransport::build(
            &with(SubmissionTls::StartTls),
            &Credentials::password("user", "pass"),
            None,
            bifrost_net_core::BandwidthBudget::default(),
        )
        .unwrap();
    }

    #[test]
    fn submission_tls_default_ports() {
        assert_eq!(
            SubmissionTls::Implicit.port_for(bifrost_net_core::credentials::TlsService::Submission),
            465
        );
        assert_eq!(
            SubmissionTls::StartTls.port_for(bifrost_net_core::credentials::TlsService::Submission),
            587
        );
        assert_eq!(
            SubmissionTls::None.port_for(bifrost_net_core::credentials::TlsService::Submission),
            587
        );
    }
}

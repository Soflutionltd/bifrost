//! Account-oriented SMTP submission in shared address and error vocabulary.
use crate::transport::smtp::{SendOptions, SubmissionStatus, submission_status};
use crate::{Address as SmtpAddress, AsyncSmtpTransport};
use bifrost_mime::SubmissionEnvelope;
use bifrost_types::error::{AccountError, BatchItem, BatchItemId};
use bifrost_types::{RecipientNotAccepted, RecipientOutcome};

/// Shared stream encryption policy.
pub use bifrost_net_core::credentials::TlsMode as SubmissionTls;

/// Shared zeroizing password or live OAuth submission credentials.
pub use bifrost_net_core::Credentials as SubmissionCredentials;

/// Fully configurable transport builder for account submission.
/// Retains all low-level SMTP builder options, including metering and test transports.
pub struct SubmissionConfig {
    /// Configured asynchronous SMTP transport builder.
    pub transport: crate::transport::smtp::AsyncSmtpTransportBuilder,
}

impl SubmissionConfig {
    /// Construct submission defaults while retaining access to every transport option.
    pub fn new(host: &str, tls: SubmissionTls) -> Result<Self, crate::transport::smtp::Error> {
        let transport = match tls {
            SubmissionTls::Implicit => AsyncSmtpTransport::relay(host)?,
            SubmissionTls::StartTls => AsyncSmtpTransport::starttls_relay(host)?,
            SubmissionTls::None => {
                AsyncSmtpTransport::builder_dangerous(host).dangerous_allow_insecure_auth(true)
            }
            _ => {
                return Err(crate::transport::smtp::error::invalid_input(
                    "unsupported TLS mode",
                ));
            }
        }
        .port(tls.port_for(bifrost_net_core::credentials::TlsService::Submission));
        Ok(Self { transport })
    }
}

/// Result of a committed submission, retaining each recipient that was not accepted.
pub struct SubmissionReceipt {
    /// Failed and uncertain recipients; accepted recipients must not be resent.
    pub recipients_not_accepted: Vec<RecipientNotAccepted>,
}

/// SMTP submission facade. Any accepted recipient commits the send; failed and
/// uncertain recipients are returned individually so users do not resend to all.
pub struct Submission {
    transport: AsyncSmtpTransport,
}

impl From<SubmissionConfig> for Submission {
    fn from(config: SubmissionConfig) -> Self {
        Self {
            transport: config.transport.build(),
        }
    }
}

impl Submission {
    /// Close the owned SMTP pool.
    pub async fn shutdown(&self) {
        crate::AsyncTransport::shutdown(&self.transport).await;
    }

    /// Submit the RFC 5322 bytes over SMTP using `envelope` as the
    /// reverse path / recipient set. This is the only place the
    /// `bifrost_types::Address -> bifrost_smtp::Address` conversion
    /// happens. Returns the already-translated `AccountError` from
    /// `bifrost-smtp` on failure, and on success the recipients that were
    /// not accepted while another one was (empty on a clean send). Their
    /// errors are not yet stamped with the caller's operation.
    pub async fn submit(
        &self,
        envelope: &SubmissionEnvelope,
        raw: &[u8],
        hold: Option<std::time::SystemTime>,
    ) -> Result<SubmissionReceipt, AccountError> {
        self.submit_before(envelope, raw, hold, None).await
    }

    /// [`Submission::submit`] with an overall deadline for the whole
    /// submission: pool admission, dialing, TLS, authentication (an OAuth
    /// token refresh included), bandwidth admission, every command, the body
    /// upload and the final reply. `None` is [`Submission::submit`].
    ///
    /// The deadline does not replace the configured per-operation timeout;
    /// each wait gets whichever of the two ends first. An expiry is reported
    /// as the timeout of the phase it interrupted, with that phase's
    /// transmission evidence, so its recovery reads exactly as a
    /// per-operation timeout there would. Before the body's terminating dot
    /// went out, nothing was submitted and the error is a retryable unsent
    /// timeout. After it, acceptance is unknown and the error keeps its
    /// reconciliation advice. Wrapping [`Submission::submit`] in
    /// `tokio::time::timeout` instead would discard that distinction.
    pub async fn submit_before(
        &self,
        envelope: &SubmissionEnvelope,
        raw: &[u8],
        hold: Option<std::time::SystemTime>,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<SubmissionReceipt, AccountError> {
        crate::transport::smtp::within_send_ceiling(
            deadline,
            self.submit_unbounded(envelope, raw, hold),
        )
        .await
    }

    async fn submit_unbounded(
        &self,
        envelope: &SubmissionEnvelope,
        raw: &[u8],
        hold: Option<std::time::SystemTime>,
    ) -> Result<SubmissionReceipt, AccountError> {
        // `None` is the null reverse path (`MAIL FROM:<>`), sent as is.
        let from = envelope
            .from
            .as_ref()
            .map(SmtpAddress::try_from)
            .transpose()
            .map_err(|_| submission_invalid("invalid SMTP reverse-path address"))?;
        let options = build_send_options(hold)?;
        let mut locally_failed = Vec::new();
        let recipients: Vec<BatchItem<(SmtpAddress, bifrost_types::Address)>> = envelope
            .recipients
            .iter()
            .enumerate()
            .filter_map(|(index, address)| match SmtpAddress::try_from(address) {
                Ok(smtp_address) => Some(BatchItem::new(
                    // An opaque caller token; the returned payload owns the
                    // original address, so no reader decodes this spelling.
                    BatchItemId(format!("recipient-{index}")),
                    (smtp_address, address.clone()),
                )),
                Err(_) => {
                    locally_failed.push(RecipientNotAccepted::new(
                        address.clone(),
                        RecipientOutcome::Failed,
                        submission_invalid("invalid SMTP recipient address"),
                    ));
                    None
                }
            })
            .collect();
        if recipients.is_empty() {
            return Err(locally_failed.first().map_or_else(
                || submission_invalid("SMTP submission requires a recipient"),
                |failure| failure.error.clone(),
            ));
        }

        let outcome = self
            .transport
            .send_raw_batch_with_payload(from, recipients, raw, &options)
            .await?;

        // One shared DATA, three-lane per-recipient outcome. An `Err` from
        // a non-idempotent send reads as "send failed" and invites the
        // caller to resend the whole message, so `Err` is returned ONLY
        // when no recipient acknowledged acceptance. If any recipient
        // landed in the succeeded lane, the body crossed the side-effect
        // boundary and a resend would double-deliver to it. A partial
        // send (A delivered, B rejected on RCPT) is therefore a success,
        // and the recipients that were not accepted ride the receipt,
        // each with its own error, never resent by us.
        //
        // bifrost-smtp's `submission_status` owns that "counts as a send"
        // decision; this match only maps its answer onto the receipt.
        match submission_status(&outcome) {
            SubmissionStatus::Committed => {}
            // Nothing acknowledged acceptance, but a recipient may still
            // have the message. A send of unknown acceptance remains an
            // error carrying uncertainty, as on every provider: an
            // enterprise user needs reconciliation before retrying, and a
            // "maybe sent" success would read as sent. The error names
            // every recipient's outcome (see `uncertain_submission_error`).
            SubmissionStatus::AcceptanceUncertain(_) => {
                return Err(uncertain_submission_error(&outcome, locally_failed));
            }
            // SMTP explicitly leaves delivery with the client after a
            // final DATA 5yz (RFC 5321 section 4.2.5).
            // Every reported recipient definitively failed. The first
            // failure is returned unchanged: with nothing applied there is
            // no duplicate risk to plan, and no record shape summarises
            // mixed refusals without letting recipient order pick the
            // operation's advice.
            SubmissionStatus::Rejected(error) => {
                return Err(error.clone());
            }
            SubmissionStatus::Empty => {
                // Unreachable here: the check above requires at least one
                // wire recipient. SendProgress::resolve finalizes exactly
                // one lane per submitted id, and attaching payloads only
                // changes the lane keys.
                return Ok(SubmissionReceipt {
                    recipients_not_accepted: locally_failed,
                });
            }
        }
        let mut not_accepted = locally_failed;
        not_accepted.extend(not_accepted_recipients(&outcome));
        #[cfg(feature = "tracing")]
        if !not_accepted.is_empty() {
            tracing::warn!(
                delivered = outcome.succeeded().len(),
                failed = not_accepted
                    .iter()
                    .filter(|r| matches!(r.outcome, RecipientOutcome::Failed))
                    .count(),
                uncertain = not_accepted
                    .iter()
                    .filter(|r| matches!(r.outcome, RecipientOutcome::Uncertain))
                    .count(),
                "SMTP submission partially accepted"
            );
        }
        Ok(SubmissionReceipt {
            recipients_not_accepted: not_accepted,
        })
    }
}

/// Return the original caller address from each failed or uncertain lane.
/// LMTP may omit rejected recipients from its final-status drain, so neither
/// lane position nor an address reparsed from an identifier can identify them.
fn not_accepted_recipients<T>(
    outcome: &bifrost_types::BatchOutcome<T, BatchItem<bifrost_types::Address>>,
) -> Vec<RecipientNotAccepted> {
    let failed = outcome.failed().iter().map(|lane| {
        RecipientNotAccepted::new(
            lane.item.input.clone(),
            RecipientOutcome::Failed,
            lane.error.clone(),
        )
    });
    let uncertain = outcome.uncertain().iter().map(|lane| {
        RecipientNotAccepted::new(
            lane.item.input.clone(),
            RecipientOutcome::Uncertain,
            lane.error.clone(),
        )
    });
    failed.chain(uncertain).collect()
}

/// The error for a submission no recipient acknowledged while at least one may
/// have received it.
///
/// The outer leaf is the first uncertain recipient's own error. Its
/// partial-commit record holds one target-local leg per recipient: every
/// uncertain lane (`Submitted`, `Blocking`, `Uncertain`), every refused lane
/// (`NotApplied`) and every address refused before the transaction
/// (effectless). Target-local means a recipient's recovery is that
/// recipient's disposition, not advice for the send: a `550 5.7.1` refusal
/// of B must not headline `NoPermission` over A, which may hold the message,
/// and a malformed final reply on A must not read as terminal. The plan is
/// therefore `AfterObservation`, never terminal: observation must establish
/// that the uncertain recipients did not receive the message, and even then
/// each refused recipient keeps its own disposition. An enterprise user
/// expects "may have been sent to A; B was refused", not "send failed".
fn uncertain_submission_error<T>(
    outcome: &bifrost_types::BatchOutcome<T, BatchItem<bifrost_types::Address>>,
    locally_failed: Vec<RecipientNotAccepted>,
) -> AccountError {
    use bifrost_types::{
        Application, ErrorScope, PartialCommitBuilder, PrimaryLeg, StepEffect, StepReplay,
        StepTargets, TargetRef, TargetRole,
    };
    let target = |address: &bifrost_types::Address| {
        StepTargets::complete(vec![TargetRef::new(
            TargetRole::Subject,
            ErrorScope::Recipient {
                address: address.address.clone(),
            },
        )])
    };
    let mut uncertain = outcome.uncertain().iter();
    let first = uncertain
        .next()
        .expect("AcceptanceUncertain has an uncertain lane");
    let mut record = PartialCommitBuilder::new(PrimaryLeg::target_local(
        Some(StepEffect::Submitted),
        target(&first.item.input),
        StepReplay::Blocking,
        Application::Uncertain,
    ));
    for lane in uncertain {
        record.target_local_outcome(
            Some(StepEffect::Submitted),
            target(&lane.item.input),
            StepReplay::Blocking,
            Application::Uncertain,
            lane.error.clone(),
        );
    }
    for lane in outcome.failed() {
        record.target_local_outcome(
            Some(StepEffect::Submitted),
            target(&lane.item.input),
            StepReplay::Blocking,
            Application::NotApplied,
            lane.error.clone(),
        );
    }
    for failure in locally_failed {
        record.target_local_outcome(
            None,
            target(&failure.address),
            StepReplay::Repeatable,
            Application::NotApplicable,
            failure.error,
        );
    }
    match first
        .error
        .clone()
        .into_builder()
        .partial_commit(record)
        .try_build()
    {
        Ok(error) => error,
        // A lane whose evidence contradicts its lane (a refused lane with
        // in-flight evidence) is a transport bug; still report the
        // uncertain recipient rather than panic on server-shaped input.
        Err(invalid) => {
            debug_assert!(false, "invalid SMTP submission record: {invalid}");
            first.error.clone()
        }
    }
}

/// Build the SMTP `SendOptions` for a submission. When `hold` is
/// `Some`, FUTURERELEASE rides as the absolute-time HOLDUNTIL parameter
/// so the boundary does not race `now()`; the relay computes the delay
/// and decides support (an unsupporting relay yields an
/// `Unsupported(Send)` `AccountError` from the smtp layer).
fn build_send_options(hold: Option<std::time::SystemTime>) -> Result<SendOptions, AccountError> {
    match hold {
        Some(at) => Ok(SendOptions::default().hold_until(hold_until_rfc3339(at)?)),
        None => Ok(SendOptions::default()),
    }
}

/// Refuse instants outside the timestamp range before opening an SMTP transaction.
fn hold_until_rfc3339(at: std::time::SystemTime) -> Result<String, AccountError> {
    jiff::Timestamp::try_from(at)
        .map(|ts| ts.to_string())
        .map_err(|_| {
            submission_invalid("scheduled send instant is outside the supported timestamp range")
        })
}

fn submission_invalid(detail: &str) -> AccountError {
    use bifrost_types::{
        AccountErrorBuilder, AccountOperation, DiagnosticText, Protocol, RequestCause,
    };
    AccountErrorBuilder::new(bifrost_types::PrimaryCause::Request(
        RequestCause::Malformed {
            detail: DiagnosticText::support_only(detail),
        },
    ))
    // The SMTP facade owns envelope and HOLDUNTIL validation, even when
    // composed into IMAP. Support needs the failing transport vocabulary.
    .protocol(Protocol::Smtp)
    .operation(AccountOperation::Send)
    .text(DiagnosticText::support_only(detail))
    .try_build()
    .expect("valid submission input error")
}

#[cfg(all(test, feature = "test-support"))]
mod deadline_tests {
    use super::*;
    use crate::transport::smtp::extension::ClientId;
    use crate::transport::smtp::{PoolConfig, ScriptedConnector, Transcript};
    use bifrost_types::RecoveryClass;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::time::{Duration, Instant};

    const BODY: &[u8] = b"Subject: t\r\n\r\nbody\r\n";

    /// A one-connection submission whose every dial plays `script` after
    /// the greeting and EHLO, counting dials.
    fn submission(script: fn(Transcript) -> Transcript) -> (Submission, Arc<AtomicUsize>) {
        let dials = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&dials);
        let connector = ScriptedConnector::new(move || {
            counted.fetch_add(1, Ordering::SeqCst);
            script(Transcript::new("220 peer\r\n").expect("EHLO client\r\n", "250 peer\r\n"))
        });
        let mut config = SubmissionConfig::new("smtp.invalid", SubmissionTls::None).unwrap();
        config.transport = config
            .transport
            .hello_name(ClientId::Domain("client".into()))
            .pool_config(PoolConfig::new().max_size(1))
            .scripted_connector(connector);
        (Submission::from(config), dials)
    }

    fn envelope() -> SubmissionEnvelope {
        SubmissionEnvelope {
            from: Some(bifrost_types::Address::bare("me@example.com")),
            recipients: vec![bifrost_types::Address::bare("to@example.com")],
        }
    }

    fn mail_from(script: Transcript) -> Transcript {
        script.expect("MAIL FROM:<me@example.com>\r\n", "250 ok\r\n")
    }

    /// Expired before the message went out: an unsent timeout a sender may
    /// retry, never reconciliation advice.
    #[tokio::test(start_paused = true)]
    async fn a_deadline_expiring_before_data_is_an_unsent_timeout() {
        let (submission, _) =
            submission(|s| mail_from(s).expect_then_stall("RCPT TO:<to@example.com>\r\n"));
        let started = Instant::now();
        let error = submission
            .submit_before(
                &envelope(),
                BODY,
                None,
                Some(started + Duration::from_secs(3)),
            )
            .await
            .err()
            .expect("the stalled RCPT runs into the deadline");
        assert_eq!(started.elapsed(), Duration::from_secs(3));
        assert!(
            !matches!(error.recovery(), RecoveryClass::Reconcile(_)),
            "nothing was submitted: {:?}",
            error.recovery()
        );
        assert!(
            matches!(error.kind(), bifrost_types::AccountErrorKind::Transport(_)),
            "{:?}",
            error.kind()
        );
    }

    /// Expired after the body's terminator went out: acceptance is unknown,
    /// so the error keeps its reconciliation advice.
    #[tokio::test(start_paused = true)]
    async fn a_deadline_expiring_awaiting_the_final_reply_keeps_reconcile() {
        let (submission, _) = submission(|s| {
            mail_from(s)
                .expect("RCPT TO:<to@example.com>\r\n", "250 ok\r\n")
                .expect("DATA\r\n", "354 go\r\n")
                .expect("Subject: t\r\n\r\nbody\r\n", "")
                .expect_then_stall(".\r\n")
        });
        let started = Instant::now();
        let error = submission
            .submit_before(
                &envelope(),
                BODY,
                None,
                Some(started + Duration::from_secs(3)),
            )
            .await
            .err()
            .expect("the stalled final reply runs into the deadline");
        assert_eq!(started.elapsed(), Duration::from_secs(3));
        assert!(
            matches!(error.recovery(), RecoveryClass::Reconcile(_)),
            "{:?}",
            error.recovery()
        );
    }

    /// Pool admission counts against the deadline: with the only slot held
    /// by a stalled send, a bounded send gives up without dialing.
    #[tokio::test(start_paused = true)]
    async fn a_deadline_bounds_pool_admission() {
        let (submission, dials) =
            submission(|s| s.expect_then_stall("MAIL FROM:<me@example.com>\r\n"));
        let submission = Arc::new(submission);
        let holder = Arc::clone(&submission);
        let held = tokio::spawn(async move {
            let _ = holder.submit(&envelope(), BODY, None).await;
        });
        while dials.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        let started = Instant::now();
        let error = submission
            .submit_before(
                &envelope(),
                BODY,
                None,
                Some(started + Duration::from_secs(3)),
            )
            .await
            .err()
            .expect("no pool slot frees before the deadline");
        assert_eq!(started.elapsed(), Duration::from_secs(3));
        assert_eq!(
            dials.load(Ordering::SeqCst),
            1,
            "the bounded send never dialed"
        );
        assert!(!matches!(error.recovery(), RecoveryClass::Reconcile(_)));
        held.abort();
    }

    /// Without a deadline nothing changes: the same stalled RCPT runs into
    /// the configured per-operation timeout, not the would-be 3s deadline.
    #[tokio::test(start_paused = true)]
    async fn no_deadline_leaves_the_per_operation_timeout_in_charge() {
        let (submission, _) =
            submission(|s| mail_from(s).expect_then_stall("RCPT TO:<to@example.com>\r\n"));
        let started = Instant::now();
        let result = submission
            .submit_before(&envelope(), BODY, None, None)
            .await;
        assert!(result.is_err());
        assert!(
            started.elapsed() > Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::smtp::extension::{FutureReleaseParameter, MailParameter};
    #[test]
    fn scheduled_send_builds_holduntil_mail_parameter() {
        let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_800_000_000);
        let options = build_send_options(Some(at)).unwrap();
        assert!(
            options.mail_parameters().iter().any(|p| matches!(
                p,
                MailParameter::FutureRelease(FutureReleaseParameter::HoldUntil(_))
            )),
            "scheduled send must emit a FutureRelease(HoldUntil) mail parameter"
        );

        // An immediate send carries no FUTURERELEASE parameter.
        let immediate = build_send_options(None).unwrap();
        assert!(
            !immediate
                .mail_parameters()
                .iter()
                .any(|p| matches!(p, MailParameter::FutureRelease(_)))
        );
    }
}

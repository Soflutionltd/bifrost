use std::sync::atomic::{AtomicU64, Ordering};
use tracing::Span;

use super::Response;

pub(super) struct ConnectionTrace {
    id: u64,
    pub(super) span: Span,
    established: bool,
}

impl ConnectionTrace {
    pub(super) fn new(pool: &Span) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        let connection_id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        // Pool ownership keeps later checkouts out of the first submitter's trace.
        let connection_span =
            || tracing::debug_span!(parent: pool, "bifrost.smtp.connection", connection_id);
        let span = pool
            .with_subscriber(|(_, dispatch)| {
                tracing::dispatcher::with_default(dispatch, connection_span)
            })
            .unwrap_or_else(connection_span);
        let trace = Self {
            id: connection_id,
            span,
            established: false,
        };
        trace.event("dialing");
        trace
    }

    pub(super) fn established(&mut self) {
        self.established = true;
        self.event("established");
    }

    pub(super) fn reused(&self) {
        self.event("reused");
    }

    pub(super) fn record_submission(&self, span: &Span) {
        span.record("connection_id", self.id);
    }

    fn event(&self, phase: &'static str) {
        // A pool worker can emit this on a different thread from its creator.
        let emit = || {
            tracing::debug!(
                parent: &self.span,
                connection_id = self.id,
                phase,
                established = self.established,
                "SMTP connection"
            );
        };
        if self
            .span
            .with_subscriber(|(_, dispatch)| {
                tracing::dispatcher::with_default(dispatch, emit);
            })
            .is_none()
        {
            emit();
        }
    }
}

impl Drop for ConnectionTrace {
    fn drop(&mut self) {
        self.event("retired");
    }
}

pub(super) trait SubmissionResult {
    fn record_recipients(&self);
}

impl SubmissionResult for Response {
    fn record_recipients(&self) {}
}

impl SubmissionResult for Vec<Response> {
    fn record_recipients(&self) {
        let delivered = self.iter().filter(|reply| reply.is_completion()).count();
        record_recipients(delivered, self.len() - delivered, 0);
    }
}

pub(super) fn record_recipients(delivered: usize, failed: usize, uncertain: usize) {
    let outcome = match (delivered, failed, uncertain) {
        (0, _, 1..) => "uncertain",
        (0, 1.., 0) => "rejected",
        (1.., 1.., _) | (1.., 0, 1..) => "partial",
        (1.., 0, 0) => "accepted",
        (0, 0, 0) => "empty",
    };
    tracing::debug!(
        outcome,
        delivered,
        failed,
        uncertain,
        "SMTP recipient outcomes"
    );
}

#[cfg(all(test, feature = "test-support"))]
mod tests {
    use std::io::{self, Write};
    use std::sync::{Arc, Mutex};

    use super::super::test_support::{ScriptedConnector, Transcript};
    use crate::address::Envelope;
    use crate::transport::smtp::{ClientId, PoolConfig};
    use crate::{AsyncSmtpTransport, AsyncTransport, SmtpTransport, Transport};

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<u8>>>);

    impl Log {
        fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync + 'static {
            let writer = self.clone();
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::DEBUG)
                .with_ansi(false)
                .without_time()
                .with_writer(move || writer.clone())
                .finish()
        }
    }

    impl Write for Log {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let mut output = self
                .0
                .lock()
                .map_err(|_| io::Error::other("test log poisoned"))?;
            output.write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn script() -> Transcript {
        let mut script = Transcript::new("220 private-peer\r\n")
            .expect("EHLO client\r\n", "250 private-peer\r\n");
        for _ in 0..2 {
            script = script
                .expect("MAIL FROM:<>\r\n", "250 sender ok\r\n")
                .expect("RCPT TO:<private@localhost>\r\n", "250 recipient ok\r\n")
                .expect("DATA\r\n", "354 send body\r\n")
                .expect("private-message", "")
                .expect("\r\n.\r\n", "250 queued\r\n");
        }
        script
    }

    #[tokio::test]
    async fn submissions_correlate_with_their_connection_in_both_runtimes() {
        // Disable tracing's single-dispatch cache shortcut while other test
        // threads can be first to encounter a callsite.
        let _other_dispatch = tracing::Dispatch::new(tracing_subscriber::registry());
        for tokio in [false, true] {
            let log = Log::default();
            let _default = tracing::subscriber::set_default(log.subscriber());
            let connector = ScriptedConnector::new(script);
            let hello = ClientId::Domain("client".into());
            let pool = PoolConfig::new().max_size(1).test_on_checkout(false);
            let envelope = Envelope::new(None, vec!["private@localhost".parse().unwrap()]).unwrap();

            if tokio {
                let transport = AsyncSmtpTransport::builder_dangerous("unused")
                    .hello_name(hello)
                    .pool_config(pool)
                    .scripted_connector(connector)
                    .build();
                for _ in 0..2 {
                    let caller = tracing::debug_span!("consumer");
                    tracing::Instrument::instrument(
                        transport.send_raw(&envelope, b"private-message"),
                        caller,
                    )
                    .await
                    .unwrap();
                }
                transport.shutdown().await;
            } else {
                let transport = SmtpTransport::builder_dangerous("unused")
                    .hello_name(hello)
                    .pool_config(pool)
                    .scripted_connector(connector)
                    .build();
                for _ in 0..2 {
                    tracing::debug_span!("consumer")
                        .in_scope(|| transport.send_raw(&envelope, b"private-message"))
                        .unwrap();
                }
                transport.shutdown();
            }

            let bytes = log.0.lock().unwrap();
            let output = std::str::from_utf8(&bytes).unwrap();
            let established = output
                .lines()
                .find(|line| line.contains("phase=\"established\""))
                .expect(output);
            let id = established
                .split("connection_id=")
                .nth(1)
                .unwrap()
                .split('}')
                .next()
                .unwrap();
            assert!(
                established.contains("bifrost.smtp.pool:bifrost.smtp.connection"),
                "{output}"
            );
            assert!(!established.contains("consumer"), "{output}");
            assert_eq!(
                output.matches("phase=\"established\"").count(),
                1,
                "{output}"
            );
            for event in ["dialing", "reused", "retired"] {
                let line = output
                    .lines()
                    .find(|line| line.contains(event))
                    .expect(output);
                assert!(line.contains(&format!("connection_id={id}")), "{output}");
            }
            assert_eq!(
                output
                    .lines()
                    .filter(|line| line.contains("SMTP reply")
                        && line.contains(&format!(
                            "consumer:bifrost.smtp.submission{{connection_id={id}}}"
                        )))
                    .count(),
                8,
                "{output}"
            );
            assert!(!output.contains("private-"), "{output}");
            assert!(!output.contains("private@"), "{output}");
        }
    }

    #[test]
    fn direct_lmtp_records_partial_acceptance() {
        // Disable tracing's single-dispatch cache shortcut while other test
        // threads can be first to encounter a callsite.
        let _other_dispatch = tracing::Dispatch::new(tracing_subscriber::registry());
        let log = Log::default();
        let _default = tracing::subscriber::set_default(log.subscriber());
        let connector = ScriptedConnector::new(|| {
            Transcript::new("220 peer\r\n")
                .expect("LHLO client\r\n", "250 peer\r\n")
                .expect("MAIL FROM:<>\r\n", "250 sender ok\r\n")
                .expect("RCPT TO:<first@localhost>\r\n", "250 recipient ok\r\n")
                .expect("RCPT TO:<second@localhost>\r\n", "250 recipient ok\r\n")
                .expect("DATA\r\n", "354 send body\r\n")
                .expect("message", "")
                .expect("\r\n.\r\n", "250 delivered\r\n550 refused\r\n")
        });
        let transport = crate::LmtpTransport::builder_dangerous("unused")
            .hello_name(ClientId::Domain("client".into()))
            .scripted_connector(connector)
            .build();
        let envelope = Envelope::new(
            None,
            vec![
                "first@localhost".parse().unwrap(),
                "second@localhost".parse().unwrap(),
            ],
        )
        .unwrap();
        let replies = transport.send_raw(&envelope, b"message").unwrap();
        assert!(replies[0].is_completion());
        assert!(!replies[1].is_completion());
        let bytes = log.0.lock().unwrap();
        let output = std::str::from_utf8(&bytes).unwrap();
        let event = output
            .lines()
            .find(|line| line.contains("SMTP recipient outcomes"))
            .expect(output);
        assert!(
            event.contains("bifrost.smtp.submission{connection_id="),
            "{event}"
        );
        assert!(
            event.contains("outcome=\"partial\" delivered=1 failed=1 uncertain=0"),
            "{event}"
        );
    }
}

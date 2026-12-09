//! The blocking half's send ceiling: a caller's overall deadline for one send,
//! scoped to the calling thread.
//!
//! The async half scopes its ceiling as a Tokio task-local
//! (`async_net::within_send_ceiling`). A blocking send runs every wait it makes
//! on the calling thread - pool checkout, dialing, the TLS handshake, bandwidth
//! admission and every socket read and write - so a thread-local is the same
//! scope by the same rule: it reaches exactly the waits the send makes itself,
//! and nothing a helper thread or the pool's worker does. Threading an explicit
//! deadline through every layer instead would touch every signature between the
//! transport and the socket to carry a value that only the innermost wait reads.
//!
//! The ceiling is not a timer around the send. Each wait the blocking half
//! already bounds (resolution, connect per candidate, the socket timeouts armed
//! for the handshake, every read and write) is clamped to the time left, and
//! each wait it otherwise leaves untimed (pool admission, bandwidth admission)
//! is bounded by it. An expiry therefore surfaces as the ordinary timeout of the
//! phase it interrupted and classifies exactly as a per-operation timeout there
//! would: before the body's terminator nothing was submitted, after it
//! acceptance is uncertain.
//!
//! Zero time left is a timeout, never a zero socket timeout: `SO_RCVTIMEO` of
//! zero means "block forever", and `std` refuses it outright.

use std::cell::Cell;
use std::io;
use std::time::{Duration, Instant};

use crate::transport::smtp::{Error, error};

thread_local! {
    /// The active ceiling on this thread, set by [`within_blocking_send_ceiling`].
    static CEILING: Cell<Option<Instant>> = const { Cell::new(None) };
    /// Test-only offset on this thread's ceiling clock. The transcript has no
    /// clock, so a test moves time forward explicitly (`advance_clock`), and
    /// `park` spends virtual time instead of sleeping.
    #[cfg(test)]
    static SKEW: Cell<Duration> = const { Cell::new(Duration::ZERO) };
}

fn now() -> Instant {
    #[cfg(test)]
    let skew = SKEW.with(Cell::get);
    #[cfg(not(test))]
    let skew = Duration::ZERO;
    Instant::now() + skew
}

/// Run `run` with every SMTP wait it makes on this thread bounded by
/// `ceiling`. `None` runs it unbounded, exactly as before.
///
/// A nested scope cannot widen an outer one: the tighter of the two applies,
/// and the outer ceiling is restored when the inner scope ends, panics
/// included.
pub(crate) fn within_blocking_send_ceiling<T>(
    ceiling: Option<Instant>,
    run: impl FnOnce() -> T,
) -> T {
    struct Restore(Option<Instant>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CEILING.with(|active| active.set(self.0));
        }
    }

    let Some(ceiling) = ceiling else {
        return run();
    };
    let outer = CEILING.with(Cell::get);
    // An outermost scope starts on real time, so virtual time one test spent
    // cannot leak into the next test run on the same thread.
    #[cfg(test)]
    if outer.is_none() {
        SKEW.with(|skew| skew.set(Duration::ZERO));
    }
    let _restore = Restore(outer);
    let scoped = outer.map_or(ceiling, |outer| outer.min(ceiling));
    CEILING.with(|active| active.set(Some(scoped)));
    run()
}

/// Whether a ceiling is active on this thread.
pub(super) fn is_active() -> bool {
    CEILING.with(Cell::get).is_some()
}

/// The time left before the active ceiling: `Ok(None)` without one, a
/// non-zero duration while time remains, and a timeout carrying `message`
/// once it is spent.
pub(crate) fn time_left(message: &'static str) -> Result<Option<Duration>, Error> {
    let Some(ceiling) = CEILING.with(Cell::get) else {
        return Ok(None);
    };
    ceiling
        .checked_duration_since(now())
        .filter(|left| !left.is_zero())
        .map(Some)
        .ok_or_else(|| error::timeout(message))
}

/// Clamp `timeout` to the active ceiling. `None` (unbounded) becomes the time
/// left; without a ceiling `timeout` is returned as given.
pub(super) fn clamp(
    timeout: Option<Duration>,
    message: &'static str,
) -> Result<Option<Duration>, Error> {
    Ok(match time_left(message)? {
        None => timeout,
        Some(left) => Some(timeout.map_or(left, |timeout| timeout.min(left))),
    })
}

/// [`clamp`] for the `std::io` adapters, whose failures are `io::Error`s. A
/// spent ceiling is `TimedOut`, which `error::network` classifies as the
/// timeout it is.
pub(super) fn clamp_io(
    timeout: Option<Duration>,
    message: &'static str,
) -> io::Result<Option<Duration>> {
    clamp(timeout, message).map_err(|_| io::Error::new(io::ErrorKind::TimedOut, message))
}

/// Park the calling thread for `duration`. Tests spend virtual time instead.
pub(super) fn park(duration: Duration) {
    #[cfg(not(test))]
    std::thread::sleep(duration);
    #[cfg(test)]
    advance_clock(duration);
}

/// Move this thread's ceiling clock forward, test-only.
#[cfg(test)]
pub(crate) fn advance_clock(by: Duration) {
    SKEW.with(|skew| skew.set(skew.get() + by));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn without_a_ceiling_nothing_is_clamped() {
        assert!(!is_active());
        assert_eq!(
            clamp(Some(Duration::from_secs(30)), "t").unwrap(),
            Some(Duration::from_secs(30))
        );
        assert_eq!(clamp(None, "t").unwrap(), None);
    }

    #[test]
    fn a_spent_ceiling_is_a_timeout_never_a_zero_duration() {
        within_blocking_send_ceiling(Some(Instant::now()), || {
            let error = clamp(Some(Duration::from_secs(30)), "t").unwrap_err();
            assert!(error.is_timeout(), "{error}");
        });
    }

    #[test]
    fn a_nested_scope_cannot_widen_the_outer_one_and_is_undone_after() {
        let outer = Instant::now() + Duration::from_secs(5);
        within_blocking_send_ceiling(Some(outer), || {
            within_blocking_send_ceiling(Some(outer + Duration::from_secs(60)), || {
                let left = clamp(None, "t").unwrap().unwrap();
                assert!(left <= Duration::from_secs(5), "{left:?}");
            });
            assert!(is_active());
        });
        assert!(!is_active());
    }
}

/// The blocking driver under a ceiling, against the in-process transcript.
/// The transcript has no clock: the armed socket timeouts it records are the
/// observable, and a step that advances the ceiling clock is how a ceiling
/// expires at a chosen point.
#[cfg(all(test, feature = "account-error"))]
mod transcript_tests {
    use std::time::{Duration, Instant};

    use bifrost_net_core::{BandwidthBudget, BandwidthDirection};

    use super::within_blocking_send_ceiling;
    use crate::transport::smtp::client::SmtpConnection;
    use crate::transport::smtp::client::metering::WireMetering;
    use crate::transport::smtp::client::net::NetworkStream;
    use crate::transport::smtp::commands::Noop;
    use crate::transport::smtp::{Dialect, extension::ClientId, test_support::Transcript};

    const HELLO: &str = "EHLO client.example\r\n";
    const CEILING: Duration = Duration::from_secs(5);

    fn connection(configured: Option<Duration>) -> (SmtpConnection, Transcript) {
        let hello = ClientId::Domain("client.example".to_owned());
        let transcript = Transcript::new("220 smtp.example\r\n")
            .expect(HELLO, "250 smtp.example\r\n")
            .expect("NOOP\r\n", "250-first\r\n250 second\r\n");
        let mut connection =
            SmtpConnection::from_transcript(transcript.clone(), &hello, Dialect::Smtp).unwrap();
        connection.set_timeout(configured).unwrap();
        transcript.take_read_timeouts();
        transcript.take_write_timeouts();
        (connection, transcript)
    }

    fn within_ceiling(armed: &[Option<Duration>]) -> bool {
        armed
            .iter()
            .all(|armed| armed.is_some_and(|armed| !armed.is_zero() && armed <= CEILING))
    }

    /// Every read and write a command makes is armed with the configured
    /// timeout clamped to the ceiling, and the configured value is put back
    /// afterwards so a later send without a ceiling never inherits a clamp.
    /// Without the clamp every arm would be the configured 30s.
    #[test]
    fn armed_socket_timeouts_are_clamped_to_the_ceiling_and_restored() {
        let configured = Some(Duration::from_secs(30));
        let (mut connection, transcript) = connection(configured);

        within_blocking_send_ceiling(Some(Instant::now() + CEILING), || {
            connection.command(Noop).unwrap();
        });

        let reads = transcript.take_read_timeouts();
        let (restore, within) = reads.split_last().expect("the reply armed its reads");
        assert_eq!(*restore, configured, "reads: {reads:?}");
        assert!(within.len() >= 2, "a two-line reply: {reads:?}");
        assert!(within_ceiling(within), "reads: {reads:?}");

        let writes = transcript.take_write_timeouts();
        assert_eq!(writes.len(), 2, "one clamp and one restore: {writes:?}");
        assert!(within_ceiling(&writes[..1]), "writes: {writes:?}");
        assert_eq!(writes[1], configured, "writes: {writes:?}");
        transcript.assert_exhausted();
    }

    /// `timeout(None)` leaves the conversation unbounded, but not past a
    /// caller's ceiling: the reads and the write are armed with the time left
    /// and the unbounded setting restored after them.
    #[test]
    fn an_unconfigured_timeout_is_bounded_by_the_ceiling_then_unbounded_again() {
        let (mut connection, transcript) = connection(None);

        within_blocking_send_ceiling(Some(Instant::now() + CEILING), || {
            connection.command(Noop).unwrap();
        });

        let reads = transcript.take_read_timeouts();
        let (restore, within) = reads.split_last().expect("the reply armed its reads");
        assert_eq!(*restore, None, "reads: {reads:?}");
        assert!(
            !within.is_empty() && within_ceiling(within),
            "reads: {reads:?}"
        );
        let writes = transcript.take_write_timeouts();
        assert_eq!(writes.len(), 2, "writes: {writes:?}");
        assert!(within_ceiling(&writes[..1]), "writes: {writes:?}");
        assert_eq!(writes[1], None, "writes: {writes:?}");
    }

    /// Without a ceiling nothing extra is armed: the write keeps the socket
    /// option `set_timeout` installed, as it always did.
    #[test]
    fn no_ceiling_arms_nothing_extra() {
        let (mut connection, transcript) = connection(Some(Duration::from_secs(30)));
        connection.command(Noop).unwrap();
        assert!(transcript.take_write_timeouts().is_empty());
        assert!(
            transcript
                .take_read_timeouts()
                .iter()
                .all(|armed| armed.is_some_and(|armed| armed <= Duration::from_secs(30)))
        );
    }

    /// The STARTTLS handshake draws the configured timeout clamped to the
    /// ceiling, and the configured value is restored after it. Without the
    /// clamp a configured timeout governs the handshake as it stands and
    /// nothing is armed for it.
    #[test]
    fn the_starttls_handshake_is_clamped_to_the_ceiling() {
        let configured = Some(Duration::from_secs(30));
        let hello = ClientId::Domain("client.example".to_owned());
        let transcript = Transcript::new("220 smtp.example\r\n")
            .expect(HELLO, "250-smtp.example\r\n250 STARTTLS\r\n")
            .expect("STARTTLS\r\n", "220 ready to start tls\r\n");
        let mut connection =
            SmtpConnection::from_transcript(transcript.clone(), &hello, Dialect::Smtp).unwrap();
        connection.set_timeout(configured).unwrap();
        transcript.take_read_timeouts();

        let tls =
            crate::transport::smtp::client::TlsParameters::new("smtp.example".to_owned()).unwrap();
        within_blocking_send_ceiling(Some(Instant::now() + CEILING), || {
            connection
                .starttls(&tls, &hello)
                .expect_err("the in-process transcript stream cannot complete a TLS handshake");
        });

        let armed = transcript.take_read_timeouts();
        assert!(armed.len() >= 2, "armed: {armed:?}");
        assert_eq!(armed.last(), Some(&configured), "armed: {armed:?}");
        assert!(
            within_ceiling(&armed[armed.len() - 2..armed.len() - 1]),
            "the handshake arm: {armed:?}"
        );
    }

    /// Bandwidth admission is untimed by the transport's own rules, but a
    /// ceiling bounds it: a write whose slot is due after the ceiling fails
    /// as a timeout without touching the peer. Without the bound
    /// `blocking_admit` sleeps until the slot and the write succeeds.
    #[test]
    fn a_ceiling_bounds_bandwidth_admission() {
        let transcript = Transcript::new("").expect("NOOP\r\n", "250 ok\r\n");
        let budget = BandwidthBudget::new(Some(10));
        let metering = WireMetering::new(None, Some(budget));
        // One second of cap at once, so the next slot is a second away.
        metering
            .blocking_admit(BandwidthDirection::Outbound, 10)
            .finish(10);
        let mut stream = NetworkStream::from_transcript(transcript.clone());
        stream.set_metering(metering);

        let error =
            within_blocking_send_ceiling(Some(Instant::now() + Duration::from_millis(100)), || {
                std::io::Write::write(&mut stream, b"NOOP\r\n")
            })
            .expect_err("the slot is due after the ceiling");
        assert_eq!(error.kind(), std::io::ErrorKind::TimedOut, "{error}");
        assert!(
            transcript.take_write_timeouts().is_empty(),
            "admission failed before the write was armed"
        );
        assert_eq!(transcript.remaining_steps(), 1, "nothing reached the peer");
    }
}

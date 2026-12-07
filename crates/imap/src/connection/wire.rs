//! Single wire-reader primitive (RFC 3501 Section2.2.2).
//!
//! The reader owns the stream and parse buffer. Connection bootstrap constructs
//! it through `WireReader::new_metered` in `connection::lifecycle`; driver-owned
//! stream upgrades consume the old reader and rebuild it around the new stream.
//! Hermetic connection fixtures use the test-only `WireReader::new` adapter.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

use bifrost_net_core::{BandwidthBudget, BandwidthDirection, MeterSinkHandle, Reservation};
use bytes::BytesMut;
use tracing::{trace, warn};

use crate::codec::decode::{parse_response_bytes, parse_response_utf8};
use crate::error::Error;
use crate::types::Response;

use super::ImapStream;

/// Low-level wire reader that owns an IMAP stream and a parse buffer.
///
/// All wire reads flow through this type. The buffer and stream are
/// private  -  no external code can pull bytes or reset state. The only
/// way to "reset" the reader is to consume it via [`into_stream`](Self::into_stream)
/// and construct a fresh reader on the (possibly upgraded) stream.
pub(crate) struct WireReader {
    stream: ImapStream,
    buf: BytesMut,
    consumed: usize,
    metering: WireMetering,
    #[cfg(test)]
    compress_read: Option<(Reservation, usize)>,
    #[cfg(test)]
    compress_boundary: bool,
    /// The offered grant a gated command committed on, spent by the very next
    /// write. See [`admit_first_write`](Self::admit_first_write).
    first_write: Option<Reservation>,
    #[cfg(test)]
    compacted_bytes: usize,
}

impl WireReader {
    /// Create a new reader over the given stream with an 8 KiB initial
    /// parse buffer (RFC 3501 Section2.2.2  -  responses are line-oriented, so
    /// 8 KiB covers the vast majority of single-response reads without
    /// reallocation).
    #[cfg(test)]
    pub(super) fn new(stream: ImapStream) -> Self {
        Self {
            stream,
            buf: BytesMut::with_capacity(8 * 1024),
            consumed: 0,
            metering: WireMetering::disabled(),
            #[cfg(test)]
            compress_read: None,
            #[cfg(test)]
            compress_boundary: false,
            first_write: None,
            #[cfg(test)]
            compacted_bytes: 0,
        }
    }

    pub(super) fn new_metered(
        stream: ImapStream,
        sink: Option<MeterSinkHandle>,
        bandwidth_budget: Option<BandwidthBudget>,
    ) -> Self {
        Self {
            stream,
            buf: BytesMut::with_capacity(8 * 1024),
            consumed: 0,
            metering: WireMetering::new(sink, bandwidth_budget),
            #[cfg(test)]
            compress_read: None,
            #[cfg(test)]
            compress_boundary: false,
            first_write: None,
            #[cfg(test)]
            compacted_bytes: 0,
        }
    }

    pub(super) fn with_metering(stream: ImapStream, metering: WireMetering) -> Self {
        Self {
            stream,
            buf: BytesMut::with_capacity(8 * 1024),
            consumed: 0,
            metering,
            #[cfg(test)]
            compress_read: None,
            #[cfg(test)]
            compress_boundary: false,
            first_write: None,
            #[cfg(test)]
            compacted_bytes: 0,
        }
    }

    pub(super) fn metering(&self) -> WireMetering {
        self.metering.clone()
    }

    pub(super) fn set_peer_timeout(&mut self, timeout: Option<Duration>) {
        self.metering.peer_timeout = timeout.map(PeerBudget::new);
    }

    #[cfg(test)]
    pub(super) fn set_peer_budget(&mut self, budget: Option<PeerBudget>) {
        self.metering.peer_timeout = budget;
    }

    pub(in crate::connection) fn peer_budget(&self) -> Option<PeerBudget> {
        self.metering.peer_timeout.clone()
    }

    #[cfg(test)]
    pub(in crate::connection) fn begin_compress_boundary(&mut self) {
        self.compress_boundary = true;
    }

    #[cfg(test)]
    pub(in crate::connection) fn finish_compress_boundary(&mut self, suffix: usize) {
        self.finish_compress_read(suffix);
        self.compress_boundary = false;
    }

    #[cfg(test)]
    fn finish_compress_read(&mut self, suffix: usize) {
        if let Some((grant, read)) = self.compress_read.take() {
            let plaintext = read.saturating_sub(suffix);
            grant.finish(plaintext);
            self.metering.record_in(plaintext);
        }
    }

    /// Read and parse a single IMAP response from the wire.
    ///
    /// Accumulates bytes into the internal buffer, runs the nom parser, and
    /// returns the first complete response. This is the only response reader
    /// in the crate.
    ///
    /// * On parse error -> `Err(crate::error::ProviderFailure::Parse)`
    /// * On I/O error -> `Err(crate::error::TransportFailure::Io)`
    /// * On EOF (zero-byte read) -> `Err(crate::error::TransportFailure::Closed)`
    ///
    /// `utf8_mode` should be `WireMode::Utf8` when `UTF8=ACCEPT` (RFC 6855
    /// Section 3) has been enabled or `IMAP4rev2` is active (RFC 9051
    /// Section 7).
    #[cfg(test)]
    pub(crate) async fn read_one(
        &mut self,
        utf8_mode: crate::types::wire::WireMode,
    ) -> Result<Response, Error> {
        self.read_one_limited(utf8_mode, None).await
    }

    pub(crate) async fn read_one_limited(
        &mut self,
        utf8_mode: crate::types::wire::WireMode,
        limit: Option<usize>,
    ) -> Result<Response, Error> {
        loop {
            // Try to parse a complete response from the buffer.
            if let Some(resp) = self.try_parse_response_limited(utf8_mode, limit)? {
                return Ok(resp);
            }
            // Need more data from the wire.
            let n = self.read_admitted().await?;
            if n == 0 {
                return Err(Error::closed());
            }
        }
    }

    /// Read and parse a server greeting from the wire (RFC 3501 Section7.1).
    ///
    /// Like [`read_one`](Self::read_one), but uses the greeting parser
    /// instead of the general response parser. The greeting is the very
    /// first message from the server  -  `* OK`, `* PREAUTH`, or `* BYE`.
    pub(crate) async fn read_greeting(&mut self) -> Result<Response, Error> {
        loop {
            if let Some(resp) = self.try_parse_greeting_inner()? {
                return Ok(resp);
            }
            let n = self.read_admitted().await?;
            if n == 0 {
                return Err(Error::closed());
            }
        }
    }

    /// Admission precedes peer I/O. A pending IDLE read pre-spends its slot
    /// without holding a lock or an exclusive turn on the account budget.
    async fn read_admitted(&mut self) -> Result<usize, Error> {
        #[cfg(test)]
        self.finish_compress_read(0);
        let grant = self
            .metering
            .budget
            .admit(BandwidthDirection::Inbound, 8192)
            .await;
        let read = self.stream.read_buf_limited(&mut self.buf, grant.granted());
        let n = peer_io(self.metering.peer_timeout.clone(), read).await?;
        #[cfg(test)]
        if self.compress_boundary {
            // The last read can contain compressed bytes after the tagged OK.
            // Keep both counters pending until the upgrade identifies that
            // suffix, which will be counted after decompression by the new reader.
            self.compress_read = Some((grant, n));
            return Ok(n);
        }
        grant.finish(n);
        self.metering.record_in(n);
        Ok(n)
    }

    /// Write raw bytes to the wire and flush.
    /// Does not read. Does not parse. Does not mutate buf.
    ///
    /// Errors carry no transmission evidence: only the caller knows where
    /// its command began, so it compares [`written`](Self::written) readings
    /// to stamp them.
    pub(crate) async fn write_all(&mut self, bytes: &[u8]) -> Result<(), Error> {
        self.write_chunks(std::slice::from_ref(&bytes)).await
    }

    /// Write every chunk in order, then flush once.
    ///
    /// One segment of an encoded command is written this way: its chunks are
    /// the caller's own allocations (a message body is never copied into a
    /// command buffer), and the single flush ends the segment. Errors carry
    /// no transmission evidence, as for [`write_all`](Self::write_all).
    pub(crate) async fn write_chunks<B: AsRef<[u8]>>(&mut self, chunks: &[B]) -> Result<(), Error> {
        for chunk in chunks {
            let chunk = chunk.as_ref();
            // An empty literal is legal and has nothing to write.
            if chunk.is_empty() {
                continue;
            }
            let mut remaining = chunk;
            while !remaining.is_empty() {
                let n = self.write_admitted(remaining).await?;
                remaining = &remaining[n..];
            }
        }
        peer_io(self.metering.peer_timeout.clone(), self.stream.flush()).await?;
        Ok(())
    }

    /// Wait for the first outbound grant of a command its caller may still
    /// withdraw, then commit the command through `gate` before any byte of it
    /// is offered to the stream. `len` is the length of the command's first
    /// nonempty chunk, which the next write offers.
    ///
    /// `true`: the grant is offered and the command committed; the next
    /// [`write_admitted`](Self::write_admitted) spends this grant, and the
    /// caller must reach it with no await in between. `false`: the caller
    /// withdrew first, nothing was offered, the grant's unused allowance went
    /// back to the schedule (only when it is still the tail), and the command
    /// must not be written or answered.
    ///
    /// This is what lets a withdrawal through the bandwidth wait report a true
    /// `Unsent` with no rule for bytes buffered above the socket: the commit
    /// precedes the first offer, so no TLS or COMPRESS layer can hold any of
    /// the command while it is still withdrawable.
    pub(in crate::connection) async fn admit_first_write(
        &mut self,
        len: usize,
        gate: &super::reply::CommitGate,
    ) -> bool {
        debug_assert!(self.first_write.is_none(), "one gated command at a time");
        loop {
            let mut grant = tokio::select! {
                biased;
                () = gate.withdrawn() => return false,
                () = gate.stopped() => return false,
                grant = self.metering.budget.ready(BandwidthDirection::Outbound, len) => grant,
            };
            if !grant.offer() {
                // The policy epoch moved under the ready grant; wait again.
                continue;
            }
            if gate.commit_wire() {
                self.first_write = Some(grant);
                return true;
            }
            grant.finish(0);
            return false;
        }
    }

    async fn write_admitted(&mut self, bytes: &[u8]) -> Result<usize, Error> {
        let grant = match self.first_write.take() {
            Some(grant) if grant.granted() <= bytes.len() => grant,
            stale => {
                // The committed grant is sized from the chunk this write
                // offers, so a mismatch is a broken handoff, not a case to
                // serve: fail loudly in tests, and in release spend the grant
                // unused and admit afresh (conservatively: the command is
                // already committed).
                if let Some(stale) = stale {
                    debug_assert!(false, "first-write grant larger than the first chunk");
                    stale.finish(0);
                }
                self.metering
                    .budget
                    .admit(BandwidthDirection::Outbound, bytes.len())
                    .await
            }
        };
        // On error or cancellation the offered grant stays spent.
        let n = peer_io(
            self.metering.peer_timeout.clone(),
            self.stream.write(&bytes[..grant.granted()]),
        )
        .await?;
        grant.finish(n);
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "IMAP write made no progress",
            )
            .into());
        }
        self.metering.record_out(n);
        Ok(n)
    }

    /// Octets the socket beneath this reader has accepted since the
    /// connection opened, saturating at `u64::MAX`.
    ///
    /// The transmission-evidence reading: a command whose sender sees this
    /// unchanged since the command began wrote nothing the peer can have
    /// received. See `stream::Tracked`.
    pub(crate) fn written(&self) -> u64 {
        self.stream.written()
    }

    /// Whether the internal parse buffer is empty.
    pub(crate) fn buffer_is_empty(&self) -> bool {
        self.consumed == self.buf.len()
    }

    /// Set TCP keepalive on the underlying socket (RFC 1122 Section 4.2.3.6).
    ///
    /// Delegates to [`ImapStream::set_keepalive`]. Safe to call at any time  -
    /// does not touch the read buffer or affect wire protocol state.
    pub(in crate::connection) fn set_keepalive(
        &self,
        ka: &super::TcpKeepalive,
    ) -> Result<(), Error> {
        self.stream.set_keepalive(ka)
    }

    /// DER of the peer certificate. Delegates to
    /// [`ImapStream::peer_certificate_der`]. Read-only; touches no buffer
    /// or wire state.
    pub(in crate::connection) fn peer_certificate_der(&self) -> Option<Vec<u8>> {
        self.stream.peer_certificate_der()
    }

    /// Consume the reader and return the owned stream.
    ///
    /// Used by stream upgrades (STARTTLS, COMPRESS): drop this reader
    /// (and its buffer), transform the stream, and construct a fresh
    /// reader on the new stream. This enforces I10  -  buffer bytes
    /// cannot straddle a stream upgrade.
    pub(super) fn into_stream(self) -> ImapStream {
        self.stream
    }

    /// Take all remaining bytes from the internal parse buffer.
    ///
    /// Used by COMPRESS (RFC 4978 Section3): after the tagged OK, any bytes
    /// already buffered are compressed data that must be preserved in
    /// the new `CompressedStream`'s raw read buffer.
    #[cfg(test)]
    pub(super) fn take_buffer(&mut self) -> bytes::BytesMut {
        let remaining = self.buf.split_off(self.consumed);
        self.buf = BytesMut::new();
        self.consumed = 0;
        remaining
    }

    /// Mark a parsed prefix as consumed without moving the unread suffix.
    /// Compact only after the dead prefix occupies more than half the
    /// allocation, so a run of small co-read responses moves the suffix only
    /// occasionally instead of once per response.
    fn consume_prefix(&mut self, len: usize) {
        self.consumed += len;
        if self.consumed == self.buf.len() {
            self.buf.clear();
            self.consumed = 0;
        } else if self.consumed > self.buf.capacity() / 2 {
            self.compact_prefix();
        }
    }

    fn compact_prefix(&mut self) {
        if self.consumed == 0 {
            return;
        }
        let remaining = self.buf.len() - self.consumed;
        self.buf.copy_within(self.consumed.., 0);
        self.buf.truncate(remaining);
        self.consumed = 0;
        #[cfg(test)]
        {
            self.compacted_bytes = self.compacted_bytes.saturating_add(remaining);
        }
    }

    // -----------------------------------------------------------------------
    // Private helpers  -  ported from ImapConnection::try_parse_response,
    // buffer_may_contain_complete_response, and try_parse_literal_marker
    // in helpers.rs. The logic is identical; only field accesses changed
    // from `self.read_buf` to `self.buf`.
    // -----------------------------------------------------------------------

    /// Try to parse a greeting from the internal buffer (RFC 3501 Section7.1).
    fn try_parse_greeting_inner(&mut self) -> Result<Option<Response>, Error> {
        use crate::codec::decode::parse_greeting;
        if self.buffer_is_empty() {
            return Ok(Option::None);
        }
        let unread = &self.buf[self.consumed..];
        if !buffer_may_contain_complete_response(unread)? {
            return Ok(Option::None);
        }
        match parse_greeting(unread) {
            Ok((remaining, resp)) => {
                let consumed = unread.len() - remaining.len();
                self.consume_prefix(consumed);
                Ok(Some(resp))
            }
            Err(nom::Err::Incomplete(_)) => Ok(Option::None),
            Err(e) => {
                if !self.buf.ends_with(b"\r\n") {
                    trace!(
                        "greeting parse Error on buffer not ending with CRLF  -  \
                         treating as incomplete ({} bytes buffered)",
                        self.buf.len() - self.consumed
                    );
                    return Ok(Option::None);
                }
                warn!("greeting parse error: {e}");
                Err(Error::Provider(crate::error::ProviderFailure::Parse(
                    format!("greeting parse error: {e}"),
                )))
            }
        }
    }

    /// Try to parse a response from the internal buffer.
    ///
    /// Uses the UTF-8 parser mode when the caller indicates
    /// `UTF8=ACCEPT` (RFC 6855 Section 3) or `IMAP4rev2` is active
    /// (RFC 9051 Section 7: quoted-strings carry raw UTF-8).
    fn try_parse_response_limited(
        &mut self,
        utf8_mode: crate::types::wire::WireMode,
        limit: Option<usize>,
    ) -> Result<Option<Response>, Error> {
        if self.buffer_is_empty() {
            return Ok(Option::None);
        }

        // The parser uses `nom::bytes::complete` mode, which returns `Error`
        // (not `Incomplete`) when input is truncated mid-response. We must
        // detect incomplete data ourselves to avoid treating partial TCP
        // reads as hard parse failures.
        //
        // Every IMAP response ends with \r\n. If the buffer doesn't contain
        // \r\n at all, the first response is definitely incomplete.
        let unread = &self.buf[self.consumed..];
        let Some(frame_len) = response_frame_len_limited(unread, limit)? else {
            return Ok(Option::None);
        };
        // Small responses own their small literals and leave the read allocation
        // reusable, even while the consumer retains every response.
        if frame_len < 4096 {
            return match parse_response_utf8(&unread[..frame_len], utf8_mode) {
                Ok((remaining, resp)) => {
                    let consumed = frame_len - remaining.len();
                    self.consume_prefix(consumed);
                    Ok(Some(resp))
                }
                Err(nom::Err::Incomplete(_)) => Ok(None),
                Err(e) => {
                    warn!("response parse error: {e}");
                    Err(Error::Provider(crate::error::ProviderFailure::Parse(
                        format!("response parse error: {e}"),
                    )))
                }
            };
        }
        // A retained slice must not pin arbitrary spare capacity or co-read
        // responses. Move the suffix to a fresh reader, and compact an oversized
        // allocation before handing the frame to the slice-aware parser.
        let unread_start = self.consumed;
        let suffix_start = unread_start + frame_len;
        let suffix = &self.buf[suffix_start..];
        let mut next = BytesMut::with_capacity(suffix.len().max(8192));
        next.extend_from_slice(suffix);
        let mut buffer = std::mem::replace(&mut self.buf, next);
        self.consumed = 0;
        let frame = if buffer.capacity() > frame_len.saturating_mul(2) {
            bytes::Bytes::copy_from_slice(&buffer[unread_start..suffix_start])
        } else {
            let mut frame = buffer.split_off(unread_start);
            frame.truncate(frame_len);
            frame.freeze()
        };

        match parse_response_bytes(&frame, utf8_mode) {
            Ok((remaining, resp)) => {
                if !remaining.is_empty() {
                    let mut restored = BytesMut::with_capacity(remaining.len() + self.buf.len());
                    restored.extend_from_slice(remaining);
                    restored.extend_from_slice(&self.buf);
                    self.buf = restored;
                }
                Ok(Some(resp))
            }
            Err(nom::Err::Incomplete(_)) => {
                let mut restored = BytesMut::with_capacity(frame.len() + self.buf.len());
                restored.extend_from_slice(&frame);
                restored.extend_from_slice(&self.buf);
                self.buf = restored;
                Ok(Option::None)
            }
            Err(e) => {
                warn!("response parse error: {e}");
                Err(Error::Provider(crate::error::ProviderFailure::Parse(
                    format!("response parse error: {e}"),
                )))
            }
        }
    }
}

/// One cumulative peer wait allowance, shared across stream upgrades.
#[derive(Clone)]
pub(in crate::connection) struct PeerBudget(Arc<Mutex<Duration>>);

impl PeerBudget {
    pub(in crate::connection) fn new(timeout: Duration) -> Self {
        Self(Arc::new(Mutex::new(timeout)))
    }
}

struct PeerCharge {
    budget: PeerBudget,
    started: Instant,
}

impl Drop for PeerCharge {
    fn drop(&mut self) {
        let mut remaining = self.budget.0.lock().expect("peer budget lock poisoned");
        *remaining = remaining.saturating_sub(self.started.elapsed());
    }
}

pub(in crate::connection) async fn peer_io<T>(
    budget: Option<PeerBudget>,
    io: impl std::future::Future<Output = std::io::Result<T>>,
) -> Result<T, Error> {
    let Some(budget) = budget else {
        return io.await.map_err(Error::from);
    };
    let remaining = *budget.0.lock().expect("peer budget lock poisoned");
    if remaining.is_zero() {
        return Err(Error::Transport {
            kind: crate::error::TransportFailure::Timeout,
            attempt: None,
        });
    }
    // Admission has already completed. The guard also spends peer wait time
    // when the I/O future is cancelled, so cancellation cannot reset the clock.
    let _charge = PeerCharge {
        budget,
        started: Instant::now(),
    };
    tokio::time::timeout(remaining, io)
        .await
        .map_err(|_| Error::Transport {
            kind: crate::error::TransportFailure::Timeout,
            attempt: None,
        })?
        .map_err(Error::from)
}

// Keep IMAP's metering state private to WireReader. BandwidthBudget and
// Reservation already own the shared admission, epoch, cancellation and refund
// rules; this type adds protocol boundary state, not another bandwidth policy.
//
// WireReader reads ahead across the COMPRESS tagged OK. Its last reservation
// and byte observation must remain unfinished until parsing identifies the
// plaintext prefix: the compressed suffix is passed to the inflater and charged
// only when its decoded plaintext is read. MeteredStream finishes and observes
// every successful inner read immediately, below that parser decision, so a
// direct substitution would charge the raw suffix as well as its plaintext.
// bandwidth_compress_coalesced_suffix_is_charged_only_as_plaintext pins both
// the budget charge and the counters at this boundary.
//
// Clones also preserve one cumulative PeerBudget across STARTTLS and COMPRESS,
// including the TLS handshake. peer_io runs after admission and spends elapsed
// peer time even on cancellation; rebuilding a reader cannot reset it. The
// separate connection-local inbound counter survives those same upgrades and
// feeds DriverTask::bytes_in for account batch deltas even without a meter sink.
// An account-wide sink alone cannot provide that per-connection observation.
//
// Peer timing alone does not require a private meter: ManageSieve puts its
// PeerReadTimeout inside MeteredStream. IMAP additionally needs parser-controlled
// completion and upgrade-stable state. Replacing this adapter would require a
// redesign preserving all three, not simply wrapping the underlying stream.
#[derive(Clone)]
pub(super) struct WireMetering {
    sink: Option<MeterSinkHandle>,
    budget: BandwidthBudget,
    peer_timeout: Option<PeerBudget>,
    inbound_bytes: Arc<AtomicU64>,
}

impl WireMetering {
    #[cfg(test)]
    fn disabled() -> Self {
        Self::new(None, None)
    }

    fn new(sink: Option<MeterSinkHandle>, budget: Option<BandwidthBudget>) -> Self {
        Self {
            sink,
            budget: budget.unwrap_or_default(),
            peer_timeout: None,
            inbound_bytes: Arc::new(AtomicU64::new(0)),
        }
    }

    pub(super) fn inbound_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.inbound_bytes)
    }

    fn record_in(&self, n: usize) {
        if let Some(sink) = &self.sink {
            sink.record_bytes_in(u64::try_from(n).unwrap_or(u64::MAX));
        }
        let n = u64::try_from(n).unwrap_or(u64::MAX);
        let _ = self
            .inbound_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_add(n))
            });
    }

    fn record_out(&self, n: usize) {
        if let Some(sink) = &self.sink {
            sink.record_bytes_out(u64::try_from(n).unwrap_or(u64::MAX));
        }
    }
}

// DELIBERATELY ABSENT  -  do NOT add:
// - fn reset_buffer(&mut self)
// - fn set_stream(&mut self, s: ImapStream)
// - fn buffer_mut(&mut self) -> &mut BytesMut
// - any Deref/DerefMut/AsMut impl that exposes buf or stream
// These absences are the enforcement of I10.

// ---------------------------------------------------------------------------
// Module-private standalone helpers  -  ported verbatim from
// ImapConnection::buffer_may_contain_complete_response and
// ImapConnection::try_parse_literal_marker in helpers.rs.
// ---------------------------------------------------------------------------

/// Check whether `buf` likely contains at least one complete IMAP response.
///
/// A complete response always ends with `\r\n`. If the buffer contains
/// literal markers `{N}\r\n`, we verify that N bytes of literal data
/// follow each one, iterating through all literals in the response
/// (e.g., multi-body FETCH responses).
///
/// `Ok(false)` means "not yet"  -  the caller must read more bytes.
/// `Err(crate::error::ProviderFailure::Parse)` means "never": the server declared a literal whose
/// octets cannot be delivered to this process, so no amount of reading will
/// complete the response. Returning `Ok(false)` there would park the read
/// loop forever, which is why this is fallible at all. The threshold matches
/// `codec::decode::literal`, so a buffer this accepts is one the decoder can
/// still reject on its own terms, never the reverse.
///
/// Covered by example-based tests only. If property coverage is ever wanted
/// in this crate, this function is the strongest candidate: generate
/// well-formed response streams (including multi-literal FETCH bodies) and
/// assert the generator never lands on the `Err` lane, since a false
/// "never" here is connection-fatal on traffic a real server sends. Judged
/// not worth the dependency so far, because the fatal lane is guarded by an
/// explicit threshold rather than by inference.
pub(super) fn buffer_may_contain_complete_response(buf: &[u8]) -> Result<bool, Error> {
    buffer_may_contain_complete_response_limited(buf, None)
}

fn buffer_may_contain_complete_response_limited(
    buf: &[u8],
    limit: Option<usize>,
) -> Result<bool, Error> {
    Ok(response_frame_len_limited(buf, limit)?.is_some())
}

/// Return the length of the first complete response, checking its literal
/// budget before accepting each declared payload.
fn response_frame_len_limited(buf: &[u8], limit: Option<usize>) -> Result<Option<usize>, Error> {
    // Bound literal payloads before asking for more octets. A response can
    // chain literals, so charge their sum, not just the largest one. Syntax
    // and the consumer's retained-object estimate are separate quantities.
    let mut literal_bytes = 0usize;
    let mut charge = |size: usize| -> Result<(), Error> {
        literal_bytes = literal_bytes.saturating_add(size);
        if let Some(limit) = limit
            && literal_bytes > limit
        {
            // This is a client limit, not malformed provider data. The
            // dedicated fatal variant keeps that distinction while retiring
            // the connection, since unread literal octets prevent framing the
            // next response safely.
            return Err(Error::ResultLimit(
                crate::error::ResultLimit::FetchLiteral {
                    estimated: literal_bytes,
                    limit,
                },
            ));
        }
        Ok(())
    };
    // Fast path: no \r\n means definitely incomplete.
    let Some(first_crlf) = buf.windows(2).position(|w| w == b"\r\n") else {
        return Ok(None);
    };

    // Check for a literal marker `{digits[+]}\r\n` ending at first_crlf.
    // If present, verify we have the literal body + more data after it.
    // Also handles `~{digits}\r\n` (literal8, RFC 3516).
    //
    // Status responses (OK/NO/BAD/BYE) and tagged responses never contain
    // literals  -  their text is `1*TEXT-CHAR` (RFC 3501 Section 9), not
    // `string`. Skip the literal check for these to avoid misclassifying
    // `{digits}` in status text (e.g. `* OK [ALERT] limit {42}\r\n`).
    let may_contain_literal = if buf.starts_with(b"* ") && buf.len() >= 5 {
        // Untagged status responses: `* OK ...`, `* NO ...`, `* BAD ...`, `* BYE ...`
        // These use `resp-text` which has no literal production.
        // RFC 3501 Section 9: all alphabetic characters are case-insensitive,
        // so compare case-insensitively to handle non-conformant servers.
        let after_star = &buf[2..];
        let is_status = after_star
            .get(..3)
            .is_some_and(|s| s.eq_ignore_ascii_case(b"OK ") || s.eq_ignore_ascii_case(b"NO "))
            || after_star.get(..4).is_some_and(|s| {
                s.eq_ignore_ascii_case(b"BAD ") || s.eq_ignore_ascii_case(b"BYE ")
            });
        !is_status
    } else if buf.starts_with(b"+") {
        // Continuation responses never contain literals.
        false
    } else {
        // Tagged responses (`TAG OK/NO/BAD ...`) use `resp-cond-state`
        // which also has no literal production (RFC 3501 Section 7.1).
        // Detect the tag boundary and check for a status keyword.
        //
        // RFC 3501 Section 9: `tag = 1*<any ASTRING-CHAR except "+">`.
        // A tagged response is `tag SP resp-cond-state CRLF` where
        // resp-cond-state = ("OK" / "NO" / "BAD") SP resp-text.
        // resp-text is `1*TEXT-CHAR` (no literal production), so
        // `{digits}` in the text is NOT a literal marker.
        if let Some(sp) = buf.iter().position(|&b| b == b' ') {
            let after_tag = &buf[sp + 1..];
            let is_tagged_status = after_tag
                .get(..3)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"OK ") || s.eq_ignore_ascii_case(b"NO "))
                || after_tag
                    .get(..4)
                    .is_some_and(|s| s.eq_ignore_ascii_case(b"BAD "));
            // Also handle the edge case where the status keyword is
            // followed directly by CRLF (e.g., `TAG OK\r\n` with no
            // resp-text).
            let is_tagged_status = is_tagged_status
                || after_tag
                    .get(..4)
                    .is_some_and(|s| s.eq_ignore_ascii_case(b"OK\r\n"))
                || after_tag
                    .get(..4)
                    .is_some_and(|s| s.eq_ignore_ascii_case(b"NO\r\n"))
                || after_tag
                    .get(..5)
                    .is_some_and(|s| s.eq_ignore_ascii_case(b"BAD\r\n"));
            !is_tagged_status
        } else {
            // No space found  -  cannot be a valid tagged response.
            // Conservatively check for literals.
            true
        }
    };

    if first_crlf >= 2
        && may_contain_literal
        && let Some(literal_len) = try_parse_literal_marker(buf, first_crlf)?
    {
        // Skip past the first literal body and iteratively check
        // for additional literals (e.g., multi-body FETCH).
        charge(literal_len)?;
        let mut pos = advance_past_literal(first_crlf, 2, literal_len)?;
        loop {
            if pos > buf.len() {
                return Ok(None);
            }
            // Find the next \r\n after the current literal body.
            let remaining = &buf[pos..];
            let Some(next_crlf) = remaining.windows(2).position(|w| w == b"\r\n") else {
                return Ok(None);
            };
            // Check if there's another literal marker at this CRLF.
            if let Some(next_literal_len) = try_parse_literal_marker(remaining, next_crlf)? {
                charge(next_literal_len)?;
                // Another literal  -  skip past it and continue.
                pos = advance_past_literal(pos, next_crlf + 2, next_literal_len)?;
                continue;
            }
            // No more literals  -  this CRLF terminates the response.
            return Ok(Some(pos + next_crlf + 2));
        }
    }

    // No literal  -  the first \r\n likely terminates a complete response.
    Ok(Some(first_crlf + 2))
}

/// Offset of the byte after a literal body that starts `marker` bytes past
/// `base`.
///
/// Each individual count is already bounded by `try_parse_literal_marker`, but
/// a response can chain many literals, and the running total is what has to
/// fit in the buffer. A total that no `usize` can address is unreachable in
/// the same way an oversized single count is, so it fails the same way rather
/// than stalling the read loop.
fn advance_past_literal(base: usize, marker: usize, literal_len: usize) -> Result<usize, Error> {
    base.checked_add(marker)
        .and_then(|offset| offset.checked_add(literal_len))
        .ok_or_else(|| {
            Error::Provider(crate::error::ProviderFailure::Parse(
                "literal framing offsets exceed the addressable buffer".to_owned(),
            ))
        })
}

/// Try to parse a literal marker `{digits[+]}` ending just before `crlf_pos`
/// in `buf`. Returns the literal byte count if a valid marker is found.
///
/// A well-formed marker whose count is out of range is an error, not a
/// non-marker: it is recognized framing that names octets we can never
/// receive (RFC 9051 Section 9 caps `number64` at `i64::MAX`, and a 32-bit
/// target caps it lower still). Reporting `None` would let the caller declare
/// the response complete and hand truncated bytes to the parser; reporting
/// "incomplete" would wait for those octets forever.
fn try_parse_literal_marker(buf: &[u8], crlf_pos: usize) -> Result<Option<usize>, Error> {
    let before_crlf = &buf[..crlf_pos];
    let Some(brace_pos) = before_crlf.iter().rposition(|&b| b == b'{') else {
        return Ok(None);
    };
    use crate::codec::literals::LiteralMarker;

    let parsed = crate::codec::literals::literal_marker_at(buf, brace_pos);
    let (data_start, size) = match parsed {
        LiteralMarker::Counted {
            data_start, size, ..
        }
        | LiteralMarker::CountOutOfRange { data_start, size } => (data_start, size),
        LiteralMarker::NotAMarker => return Ok(None),
    };
    // A marker that does not end at this CRLF is not this line's framing,
    // whatever its count says.
    if data_start != crlf_pos + 2 {
        return Ok(None);
    }
    if let LiteralMarker::CountOutOfRange { size, .. } = parsed {
        return Err(Error::Provider(crate::error::ProviderFailure::Parse(
            format!("literal count {size} exceeds the RFC 9051 number64 range"),
        )));
    }
    usize::try_from(size).map(Some).map_err(|_| {
        Error::Provider(crate::error::ProviderFailure::Parse(format!(
            "literal count {size} exceeds this platform's addressable range"
        )))
    })
}

#[cfg(test)]
#[path = "wire_tests.rs"]
mod tests;

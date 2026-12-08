//! Driver task. Owns the `WireReader` and `ProtocolState` exclusively.
//! The public API submits commands over mpsc and awaits oneshot replies.
//!
//! The driver task is the only code that touches the wire reader and
//! protocol state directly. All command execution flows through
//! `run_one_command`, which runs the dispatch loop on decomposed
//! primitives (`WireReader`, `ProtocolState`, tag generator,
//! `DriverEventSink`).

use tokio::sync::{mpsc, oneshot, watch};
use tracing::trace;

use bifrost_types::TransmissionState;

use crate::codec::classification::{self, ClassificationContext, SolicitationRule};
#[cfg(test)]
use crate::codec::encode::LiteralMode;
use crate::codec::encode::{EncodeOptions, WireCommand, encode_command};
use crate::error::Error;
use crate::types::Command;
use crate::types::response::{Capability, UntaggedResponse, UntaggedStatus};
use crate::types::validated::MailboxName;

use super::NotifyFlags;
use super::dispatch::{
    BackpressureState, Consumer, ConsumerContext, ContinuationConsumer, ContinuationReply,
    Finalized, StreamingConsumer,
};
use super::reply::{ClaimedReply, Reply};
#[cfg(test)]
mod declines_tests;
mod events;
mod idle;
mod pipeline;
pub(super) mod read_loop;
pub(in crate::connection) mod setup;
pub(crate) mod task;
mod upgrade;
mod wire_send;

use events::{
    emit_tagged_response_code_events, emit_untagged_response_code_events,
    has_critical_response_code,
};
use idle::run_idle;
#[cfg(test)]
use pipeline::group_into_sub_batches;
use pipeline::{PipelineEnd, run_pipeline};
#[cfg(test)]
use upgrade::run_upgrade;
use upgrade::{logout_best_effort, required_capability_refresh};
use wire_send::{SendOutcome, commit_before_first_write, send_wire_command};

/// Per-command result type for pipelined batch execution.
///
/// Each element corresponds to one command in the pipeline: `Ok` holds
/// the consumer's type-erased output, `Err` holds a per-command error
/// (e.g., server `NO` response).
pub(super) type PipelineResults = Vec<Result<Box<dyn std::any::Any + Send>, Error>>;

type PipelinePayload = (Vec<Command>, Vec<Box<dyn ConsumerErased>>);

/// A command submitted to the driver task over `cmd_tx`.
///
/// Either a regular protocol command (with a type-erased consumer for
/// response routing) or a stream upgrade (STARTTLS / COMPRESS) that
/// the driver handles atomically without a consumer.
///
/// The four wire arms carry a [`Reply`] whose payload (the command, its
/// consumer, the upgrade, the batch, IDLE's `done_rx`) is reachable only by
/// winning [`Reply::claim`] at the head of the queue; a caller that withdrew
/// first leaves the driver an empty shell to drop. The two non-wire arms
/// keep a bare oneshot: nothing of theirs reaches the wire, so no claim is
/// meaningful.
pub(super) enum DriverCommand {
    /// Regular command  -  the driver checks, encodes and sends it from live
    /// state when it reaches the head of the queue, and routes responses to
    /// the consumer via the classification-based dispatcher.
    Run {
        reply: Reply<(Command, DriverConsumer), Result<Box<dyn std::any::Any + Send>, Error>>,
    },
    /// Stream upgrade  -  the driver sends the protocol command, awaits
    /// the tagged OK, then atomically swaps the stream using the
    /// `Poisoned` sentinel (I9, I10). No consumer needed.
    #[cfg(test)]
    Upgrade {
        reply: Reply<UpgradePayload, Result<Box<dyn std::any::Any + Send>, Error>>,
    },
    /// Pipelined batch  -  multiple commands submitted in one write,
    /// responses routed to each consumer by tag. The payload holds the
    /// commands and their per-command consumers, in parallel.
    Pipeline {
        reply: Reply<PipelinePayload, Result<PipelineResults, Error>>,
    },
    /// Set TCP keepalive socket options (OS-level, not IMAP protocol).
    ///
    /// Delegates to `WireReader::set_keepalive` which sets `setsockopt(2)`
    /// options on the underlying TCP socket. No data is sent on the wire.
    SetKeepalive {
        /// Keepalive configuration to apply.
        keepalive: super::TcpKeepalive,
        trace: super::reply::CommandTrace,
        /// Channel for the result.
        result_tx: oneshot::Sender<Result<(), Error>>,
    },
    /// Read the peer certificate DER from the owned stream (no wire I/O).
    PeerCertificate {
        trace: Option<super::reply::CommandTrace>,
        result_tx: oneshot::Sender<Option<Vec<u8>>>,
    },
    /// IDLE session  -  the driver enters IDLE mode on the wire, reads
    /// events and publishes them via the event sink, and exits when
    /// `done_rx` fires or the server terminates IDLE (RFC 2177).
    Idle {
        reply: Reply<oneshot::Receiver<()>, Result<IdleTermination, Error>>,
        /// Handle-admission proof; see `admit_live`.
        _admitted: super::admission::HandleAdmitted,
    },
}

/// How an IDLE session ended (RFC 2177 Section 3).
#[derive(Debug)]
pub(super) enum IdleTermination {
    /// Client sent DONE (normal exit).
    ClientDone,
    /// Server sent tagged OK (server-terminated IDLE).
    ServerTerminated,
}

/// Payload for a [`DriverCommand::Upgrade`].
///
/// Stream upgrades are handled atomically by the driver task using the
/// `Poisoned` sentinel pattern (I9, I10). The driver sends the protocol
/// command (STARTTLS / COMPRESS), awaits the tagged OK, then swaps the
/// stream without any `.await` between the buffer check and the swap.
#[cfg(test)]
pub(super) enum UpgradePayload {
    /// STARTTLS upgrade (RFC 3501 Section 6.2.1 / RFC 9051 Section 6.2.1).
    ///
    /// The driver sends STARTTLS, awaits OK, verifies the buffer is empty,
    /// mem-replaces the stream with `Poisoned`, performs the TLS handshake,
    /// and installs a fresh `WireReader` on the TLS stream. Capabilities
    /// are re-fetched after the upgrade.
    StartTls {
        /// TLS configuration for the handshake.
        tls_connector: native_tls::TlsConnector,
        /// Server name for TLS SNI and certificate verification.
        server_name: String,
        /// Shared with the connection handle so encryption state changes at
        /// the stream swap, even if the post-upgrade CAPABILITY fails.
        tls_active: std::sync::Arc<std::sync::atomic::AtomicBool>,
    },
    /// COMPRESS=DEFLATE upgrade (RFC 4978).
    ///
    /// The driver sends COMPRESS, awaits OK, takes remaining buffer bytes
    /// (already compressed), wraps the stream in a `CompressedStream`,
    /// and installs a fresh `WireReader`.
    Compress,
}

/// Object-safe wrapper for [`Consumer`] that erases the `Output` type.
///
/// The blanket impl below bridges any `Consumer` whose `Output` is
/// `Send + 'static` into this trait by boxing the output.
pub(super) trait ConsumerErased: Send {
    fn literal_budget(&self) -> Option<usize>;
    /// Forwards to [`Consumer::on_response`].
    fn on_response(
        &mut self,
        resp: UntaggedResponse,
        notify_snapshot: NotifyFlags,
        ctx: &ConsumerContext,
    ) -> Option<UntaggedResponse>;

    /// Forwards to [`Consumer::finalize`], boxing the output.
    /// Infallible, like [`Consumer::finalize`]. Only the SUCCESS value is
    /// erased into `Any`; the error stays a typed `Error` in
    /// `Finalized::output` so the driver can still see whether it is
    /// connection-fatal.
    fn finalize_erased(
        self: Box<Self>,
        tagged: crate::types::response::TaggedResponse,
        ctx: &ConsumerContext,
    ) -> Finalized<Box<dyn std::any::Any + Send>>;
}

/// Object-safe wrapper for streaming consumers that can await
/// downstream capacity before the driver reads more wire data.
pub(super) trait StreamingConsumerErased: ConsumerErased {
    fn backpressure_state_erased(&self) -> BackpressureState;

    fn reserve_capacity_erased(
        &mut self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + '_>>;
}

impl<C: StreamingConsumer + 'static> StreamingConsumerErased for C
where
    C::Output: 'static,
{
    fn backpressure_state_erased(&self) -> BackpressureState {
        <C as StreamingConsumer>::backpressure_state(self)
    }

    fn reserve_capacity_erased(
        &mut self,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), Error>> + Send + '_>> {
        <C as StreamingConsumer>::reserve_capacity(self)
    }
}

/// Blanket impl that erases `C::Output` to `Box<dyn Any + Send>`.
impl<C: Consumer + 'static> ConsumerErased for C
where
    C::Output: 'static,
{
    fn literal_budget(&self) -> Option<usize> {
        <C as Consumer>::literal_budget(self)
    }

    fn on_response(
        &mut self,
        resp: UntaggedResponse,
        notify_snapshot: NotifyFlags,
        ctx: &ConsumerContext,
    ) -> Option<UntaggedResponse> {
        <C as Consumer>::on_response(self, resp, notify_snapshot, ctx)
    }

    fn finalize_erased(
        self: Box<Self>,
        tagged: crate::types::response::TaggedResponse,
        ctx: &ConsumerContext,
    ) -> Finalized<Box<dyn std::any::Any + Send>> {
        let finalized = <C as Consumer>::finalize(self, tagged, ctx);
        Finalized {
            // Only the SUCCESS value is erased. Boxing the error too would put
            // it behind a downcast the driver cannot perform before it decides
            // whether the failure is connection-fatal.
            output: finalized
                .output
                .map(|value| Box::new(value) as Box<dyn std::any::Any + Send>),
            reclassified_as_events: finalized.reclassified_as_events,
            prior_selection_events: finalized.prior_selection_events,
        }
    }
}

/// Object-safe wrapper for [`ContinuationConsumer`] that extends
/// [`ConsumerErased`] with continuation handling.
///
/// Used by AUTHENTICATE and future multi-round SASL commands that
/// expect `+` continuations during the response loop.
pub(super) trait ContinuationConsumerErased: ConsumerErased {
    /// Forwards to [`ContinuationConsumer::on_continuation`].
    fn on_continuation_erased(
        &mut self,
        cont: crate::types::response::ContinuationRequest,
        ctx: &ConsumerContext,
    ) -> Result<ContinuationReply, Error>;
}

/// Blanket impl that bridges any [`ContinuationConsumer`] into
/// [`ContinuationConsumerErased`].
impl<C: ContinuationConsumer + 'static> ContinuationConsumerErased for C
where
    C::Output: 'static,
{
    fn on_continuation_erased(
        &mut self,
        cont: crate::types::response::ContinuationRequest,
        ctx: &ConsumerContext,
    ) -> Result<ContinuationReply, Error> {
        <C as ContinuationConsumer>::on_continuation(self, cont, ctx)
    }
}

/// Type-erased consumer submitted to the driver task.
///
/// Either a regular consumer (errors on unexpected `+`) or a
/// continuation-aware consumer (routes `+` to `on_continuation`).
pub(super) enum DriverConsumer {
    /// Regular consumer  -  unexpected continuations are a protocol error.
    Regular(Box<dyn ConsumerErased>),
    /// Streaming consumer  -  regular command with async pre-read
    /// backpressure.
    StreamingRegular(Box<dyn StreamingConsumerErased>),
    /// Continuation consumer  -  `+` responses are routed to the
    /// consumer's `on_continuation` handler (AUTHENTICATE, SASL).
    WithContinuations(Box<dyn ContinuationConsumerErased>),
}

impl DriverConsumer {
    fn literal_budget(&self) -> Option<usize> {
        match self {
            Self::Regular(c) => c.literal_budget(),
            Self::StreamingRegular(c) => c.literal_budget(),
            Self::WithContinuations(c) => c.literal_budget(),
        }
    }

    /// Forwards to [`ConsumerErased::on_response`].
    fn on_response(
        &mut self,
        resp: UntaggedResponse,
        notify_snapshot: NotifyFlags,
        ctx: &ConsumerContext,
    ) -> Option<UntaggedResponse> {
        match self {
            Self::Regular(c) => c.on_response(resp, notify_snapshot, ctx),
            Self::StreamingRegular(c) => c.on_response(resp, notify_snapshot, ctx),
            Self::WithContinuations(c) => c.on_response(resp, notify_snapshot, ctx),
        }
    }

    /// Forwards to [`ConsumerErased::finalize_erased`].
    fn finalize_erased(
        self,
        tagged: crate::types::response::TaggedResponse,
        ctx: &ConsumerContext,
    ) -> Finalized<Box<dyn std::any::Any + Send>> {
        match self {
            Self::Regular(c) => c.finalize_erased(tagged, ctx),
            Self::StreamingRegular(c) => c.finalize_erased(tagged, ctx),
            Self::WithContinuations(c) => c.finalize_erased(tagged, ctx),
        }
    }

    async fn prepare_to_read(&mut self) -> Result<(), Error> {
        if let Self::StreamingRegular(c) = self
            && matches!(
                c.backpressure_state_erased(),
                BackpressureState::NeedsCapacity
            )
        {
            c.reserve_capacity_erased().await?;
        }
        Ok(())
    }

    /// Handle a `+` continuation. Returns `Err` for regular consumers
    /// (unexpected continuation is a protocol error per RFC 3501 Section7.5).
    fn on_continuation(
        &mut self,
        cont: crate::types::response::ContinuationRequest,
        ctx: &ConsumerContext,
    ) -> Result<ContinuationReply, Error> {
        match self {
            Self::Regular(_) => Err(Error::Provider(crate::error::ProviderFailure::Protocol(
                "unexpected continuation during command that does not expect one".into(),
            ))),
            Self::StreamingRegular(_) => {
                Err(Error::Provider(crate::error::ProviderFailure::Protocol(
                    "unexpected continuation during streaming command".into(),
                )))
            }
            Self::WithContinuations(c) => c.on_continuation_erased(cont, ctx),
        }
    }
}

/// Read-only snapshot of connection state published by the driver
/// via `watch::Sender`.
///
/// Holds session state, capabilities, selected mailbox,
/// and enabled extensions (RFC 3501 Section3, Section7.2.1; RFC 5161 Section3.2;
/// RFC 5465 Section5.1-5.8).
#[derive(Debug, Clone)]
pub(super) struct ConnectionStateSnapshot {
    /// Current session state (RFC 3501 Section3).
    pub session_state: super::SessionState,
    /// Cached server capabilities (RFC 3501 Section7.2.1).
    pub(crate) session: std::sync::Arc<crate::types::profile::SessionCapabilities>,
    pub(super) pinned_view: std::sync::Arc<std::sync::OnceLock<crate::types::profile::Utf8View>>,
    /// Whether any mailbox has been selected in this session, even if it
    /// has since been closed (RFC 5161 Section 3.1).
    pub mailbox_selected: bool,
    /// Mailbox selected by the last successful SELECT or EXAMINE.
    pub selected: Option<crate::types::MailboxName>,
    /// The selected mailbox's UIDVALIDITY when its UIDs may be attributed:
    /// a validated, sticky selection (`connection/evidence.rs`).
    pub selected_uidvalidity: Option<u32>,
    /// The current selection's mailbox when a successful EXAMINE established
    /// it: CLOSE on it removes nothing (RFC 3501 section 6.4.2).
    pub selected_by_examine: Option<crate::types::MailboxName>,
}

impl std::ops::Deref for ConnectionStateSnapshot {
    type Target = crate::types::profile::SessionCapabilities;
    fn deref(&self) -> &Self::Target {
        &self.session
    }
}

impl Default for ConnectionStateSnapshot {
    fn default() -> Self {
        Self {
            session_state: super::SessionState::NotAuthenticated,
            session: crate::types::profile::SessionCapabilities::new(Vec::new(), Vec::new()),
            pinned_view: Default::default(),
            mailbox_selected: false,
            selected: None,
            selected_uidvalidity: None,
            selected_by_examine: None,
        }
    }
}

// ---------------------------------------------------------------------------
// Driver task body
// ---------------------------------------------------------------------------

/// Driver-task body. Owns the wire reader, protocol state, and tag generator.
///
/// Receives `DriverCommand`s from the mpsc, runs each command using
/// the classification-based dispatch loop, and publishes events via
/// [`DriverEventSink`](event_sink::DriverEventSink). Publishes state
/// snapshots via `watch::Sender` after every command.
///
/// Setup initializes these components in this same task before entering the
/// command loop. Test transcripts may also pass an initialized session.
pub(super) async fn driver_task(
    mut wire_reader: super::wire::WireReader,
    mut state: super::state::ProtocolState,
    mut tag_gen: super::tag::TagGenerator,
    mut cmd_rx: mpsc::Receiver<DriverCommand>,
    state_tx: watch::Sender<ConnectionStateSnapshot>,
    mut event_sink: event_sink::DriverEventSink,
) {
    loop {
        // Opportunistic drain of pending critical events (D7).
        // Ignore CallerGone  -  the cmd_rx.recv() below will also
        // observe the caller being gone via channel close.
        let _ = event_sink.drain_pending_nonblocking();

        tokio::select! {
            biased;
            maybe_cmd = cmd_rx.recv() => {
                let Some(cmd) = maybe_cmd else { break; };
                state.framing = read_loop::Framing::Untouched;
                match cmd {
                    DriverCommand::Run { reply } => {
                        // Claim first: nothing is prepared, no tag drawn, no
                        // effect armed and no byte written for a command its
                        // caller withdrew, so skipping it leaves no state to
                        // publish and cannot desynchronize the wire. The same
                        // holds for the other three wire arms. The claim does
                        // not end withdrawal: that is the commit just before
                        // the first byte (`commit_before_first_write`).
                        let Some(((command, consumer), reply)) = reply.claim() else {
                            trace!("driver: caller withdrew the command before it reached the head of the queue");
                            continue;
                        };
                        // Whether a failure can have touched the wire. A
                        // refusal made before the first byte leaves the
                        // framing intact, so it must not retire the
                        // connection whatever its error variant.
                        // Nothing may carry over from an earlier exchange.
                        let _ = state.take_transition();
                        let mut result = match prepare_command(&state, &mut tag_gen, &command) {
                            Ok(prepared) => {
                                // The caller may still withdraw while the
                                // first bandwidth grant is pending; nothing is
                                // armed or offered until it has committed.
                                if !commit_before_first_write(
                                    &mut wire_reader,
                                    reply.gate(),
                                    [&prepared.wire],
                                ).await {
                                    trace!("driver: caller withdrew the command before its first byte");
                                    continue;
                                }
                                run_prepared_command(
                                    &mut wire_reader,
                                    &mut state,
                                    &mut event_sink,
                                    &command,
                                    prepared,
                                    consumer,
                                ).await
                            }
                            Err(refusal) => {
                                Err(refusal)
                            }
                        };
                        // A LOGIN / AUTHENTICATE / UNAUTHENTICATE whose tagged
                        // OK committed the transition but carried no
                        // capabilities owes its refresh here, before anything
                        // is published or answered. Only after the consumer
                        // finalized successfully (SCRAM verification included).
                        if result.is_ok()
                            && let Some(transition) = state.take_transition()
                            && !transition.capabilities_supplied
                            && let Err(error) = required_capability_refresh(
                                &mut wire_reader,
                                &mut state,
                                &mut tag_gen,
                                &mut event_sink,
                            ).await
                        {
                            result = Err(error);
                        }
                        finish_exchange(&mut state, &mut cmd_rx, result.as_ref().err());
                        publish_then_answer(
                            || {
                                let _ = state_tx.send_replace(state.snapshot());
                            },
                            reply,
                            result,
                        );
                    }
                    #[cfg(test)]
                    DriverCommand::Upgrade { reply } => {
                        let Some((payload, reply)) = reply.claim() else {
                            trace!("driver: caller withdrew the upgrade before it reached the head of the queue");
                            continue;
                        };
                        let result = match run_upgrade(
                            &mut wire_reader,
                            &mut state,
                            &mut tag_gen,
                            &mut event_sink,
                            payload,
                            reply.gate(),
                        ).await {
                            Ok(Gated::Withdrawn) => {
                                trace!("driver: caller withdrew the upgrade before its first byte");
                                continue;
                            }
                            Ok(Gated::Ran(())) => Ok(()),
                            Err(error) => Err(error),
                        };
                        finish_exchange(&mut state, &mut cmd_rx, result.as_ref().err());
                        let result = result.map(|()| Box::new(()) as Box<dyn std::any::Any + Send>);
                        publish_then_answer(
                            || {
                                let _ = state_tx.send_replace(state.snapshot());
                            },
                            reply,
                            result,
                        );
                    }
                    DriverCommand::Pipeline { reply } => {
                        let Some(((commands, consumers), reply)) = reply.claim() else {
                            trace!("driver: caller withdrew the batch before it reached the head of the queue");
                            continue;
                        };
                        let result = match run_pipeline(
                            &mut wire_reader,
                            &mut state,
                            &mut tag_gen,
                            &mut event_sink,
                            commands,
                            consumers,
                            reply.gate(),
                        ).await {
                            PipelineEnd::Withdrawn => {
                                trace!("driver: caller withdrew the batch before its first byte");
                                continue;
                            }
                            // Refused before the first byte: the framing is
                            // intact whatever the error, as for a single
                            // command refused in `prepare_command`.
                            PipelineEnd::Refused(refusal) => Err(refusal),
                            PipelineEnd::Ran { results, failure } => {
                                // A batch that ended early can leave commands
                                // on the wire whose responses nobody will
                                // read, so the connection retires whatever
                                // the failure was. The per-command slots
                                // carry it to the caller.
                                if let Some(failure) = failure {
                                    trace!(error = %failure, "driver: pipeline ended early");
                                    state.framing = read_loop::Framing::Desynchronized;
                                }
                                // A completed slot whose consumer could not
                                // interpret its well-framed answer retires
                                // the session, as for a single command.
                                for slot in &results {
                                    if let Err(error) = slot {
                                        retire_if_completion_unusable(&mut state, error);
                                    }
                                }
                                Ok(results)
                            }
                        };
                        finish_exchange(&mut state, &mut cmd_rx, result.as_ref().err());
                        publish_then_answer(
                            || {
                                let _ = state_tx.send_replace(state.snapshot());
                            },
                            reply,
                            result,
                        );
                    }
                    DriverCommand::SetKeepalive { keepalive, result_tx, trace } => {
                        trace.event("claimed");
                        let result = wire_reader.set_keepalive(&keepalive);
                        let _ = result_tx.send(result);
                        // No protocol state changed  -  skip snapshot publish.
                        continue;
                    }
                    DriverCommand::PeerCertificate { result_tx, trace } => {
                        if let Some(trace) = trace {
                            trace.event("claimed");
                        }
                        let _ = result_tx.send(wire_reader.peer_certificate_der());
                        // No protocol state changed  -  skip snapshot publish.
                        continue;
                    }
                    DriverCommand::Idle { reply, _admitted: _ } => {
                        let Some((done_rx, reply)) = reply.claim() else {
                            trace!("driver: caller withdrew IDLE before it reached the head of the queue");
                            continue;
                        };
                        let result = match run_idle(
                            &mut wire_reader,
                            &mut state,
                            &mut tag_gen,
                            &mut event_sink,
                            done_rx,
                            reply.gate(),
                        ).await {
                            Ok(Gated::Withdrawn) => {
                                trace!("driver: caller withdrew IDLE before its first byte");
                                continue;
                            }
                            Ok(Gated::Ran(termination)) => Ok(termination),
                            Err(error) => Err(error),
                        };
                        finish_exchange(&mut state, &mut cmd_rx, result.as_ref().err());
                        publish_then_answer(
                            || {
                                let _ = state_tx.send_replace(state.snapshot());
                            },
                            reply,
                            result,
                        );
                    }
                }

                // RFC 3501 Section3.4: once the session reaches Logout state
                // (either via BYE or tagged OK for LOGOUT), the
                // connection is closing. Exit the driver loop so
                // cmd_rx is dropped and subsequent submit calls
                // observe DriverGone instead of hanging.
                if state.session_state() == super::SessionState::Logout {
                    break;
                }
            }
        }
    }

    // Graceful shutdown: send LOGOUT if still authenticated.
    // Best-effort; ignore errors. The drain is bounded: this runs on a
    // detached task after the last handle dropped, so nothing can abort
    // it, and an unbounded read loop against a stalled or half-open peer
    // would leak the task and its socket for the process lifetime (the
    // same hazard the IDLE DONE handshake bounds one layer up). On
    // timeout the socket is simply dropped, which is an acceptable
    // teardown for a peer that is not answering LOGOUT.
    let _ = tokio::time::timeout(
        LOGOUT_DRAIN_TIMEOUT,
        logout_best_effort(&mut wire_reader, &mut state, &mut tag_gen, &mut event_sink),
    )
    .await;
}

/// Upper bound on the terminal LOGOUT write + BYE/OK drain.
const LOGOUT_DRAIN_TIMEOUT: std::time::Duration = super::LOGOUT_DRAIN_TIMEOUT;

// ---------------------------------------------------------------------------
// Command execution
// ---------------------------------------------------------------------------

/// Execute a single command through the classification-based dispatcher:
/// [`prepare_command`], then [`run_prepared_command`].
///
/// For the driver's own internal commands (connection setup's CAPABILITY, the
/// STARTTLS and COMPRESS upgrades, and the CAPABILITY refresh a committed
/// session transition owes). Their
/// admission follows from state this task owns rather than from a handle-side
/// check: setup runs on the greeting's session state, and an upgrade payload
/// was admitted by its handle. The legality check in `prepare_command` still
/// runs for them, uniformly; a refusal there means that invariant broke.
pub(in crate::connection) async fn run_one_command(
    wire_reader: &mut super::wire::WireReader,
    state: &mut super::state::ProtocolState,
    tag_gen: &mut super::tag::TagGenerator,
    event_sink: &mut event_sink::DriverEventSink,
    cmd: Command,
    consumer: DriverConsumer,
) -> Result<Box<dyn std::any::Any + Send>, Error> {
    let prepared = prepare_command(state, tag_gen, &cmd)?;
    run_prepared_command(wire_reader, state, event_sink, &cmd, prepared, consumer).await
}

/// The end of a driver path its caller may withdraw from until the first
/// byte: it ran, or the caller withdrew before the commit and nothing was
/// written, armed or answered.
pub(super) enum Gated<T> {
    Ran(T),
    Withdrawn,
}

/// [`run_one_command`] for a command whose caller may withdraw until its first
/// byte. With `gate: None` it is `run_one_command` and always `Ran`.
pub(super) async fn run_gated_command(
    wire_reader: &mut super::wire::WireReader,
    state: &mut super::state::ProtocolState,
    tag_gen: &mut super::tag::TagGenerator,
    event_sink: &mut event_sink::DriverEventSink,
    cmd: Command,
    consumer: DriverConsumer,
    gate: Option<&super::reply::CommitGate>,
) -> Result<Gated<Box<dyn std::any::Any + Send>>, Error> {
    let prepared = prepare_command(state, tag_gen, &cmd)?;
    if let Some(gate) = gate
        && !commit_before_first_write(wire_reader, gate, [&prepared.wire]).await
    {
        return Ok(Gated::Withdrawn);
    }
    run_prepared_command(wire_reader, state, event_sink, &cmd, prepared, consumer)
        .await
        .map(Gated::Ran)
}

/// A command checked and encoded against live state, not yet written.
pub(in crate::connection) struct PreparedCommand {
    pub(super) tag: String,
    pub(super) wire: WireCommand,
}

/// The refusal for a command the session may not carry, judged against LIVE
/// state at the head of the queue - or `None` when `state` permits it.
///
/// Two facts decide it: the session state (`CommandKind::legal_states`) and
/// the session's selection history (`CommandKind::refused_after_selection`).
/// The handle refused anything it could see was illegal (`InvalidState`), so a
/// refusal here means the session moved while the command waited:
/// `StateChangedBeforeSend`, which the caller may re-issue after a state
/// refresh. A session that reached Logout is gone, and the honest answer is
/// `Closed` with `Unsent` evidence. Both leave the framing intact.
#[cfg(test)]
pub(in crate::connection) fn live_state_refusal(
    state: &super::state::ProtocolState,
    kind: crate::types::CommandKind,
) -> Option<Error> {
    let snapshot = state.snapshot();
    super::admission::SessionView {
        snapshot: &snapshot,
        tls_active: state.tls_active(),
    }
    .require_state(kind)
    .err()
    .map(|error| match error {
        Error::LocalRefusal(crate::error::LocalRefusal::InvalidState(reason)) => {
            Error::LocalRefusal(crate::error::LocalRefusal::StateChangedBeforeSend(reason))
        }
        other => other,
    })
}

/// The head-of-queue authority uses the same policy as the handle. A mode
/// or state that moved while queued is a sequencing race, never unsupported.
///
/// The blanket mapping to `StateChangedBeforeSend` is sound because every
/// queued IMAP command carries a `HandleAdmitted` proof: the only doors onto
/// the queue (`submit_driver_command` and the IDLE send) require one, and only
/// `connection::admission` mints it after the same policy passed against the
/// handle snapshot. A refusal here therefore always contradicts an earlier
/// admission. The connect-time setup commands that run before a handle exists
/// (CAPABILITY, the STARTTLS upgrade) have their own checks in `driver::setup`.
pub(in crate::connection) fn admit_live(
    state: &super::state::ProtocolState,
    command: &Command,
) -> Result<(), Error> {
    let snapshot = state.snapshot();
    super::admission::admit(
        command,
        &super::admission::SessionView {
            snapshot: &snapshot,
            tls_active: state.tls_active(),
        },
    )
    .map_err(|error| match error {
        Error::LocalRefusal(crate::error::LocalRefusal::InvalidState(reason)) => {
            Error::LocalRefusal(crate::error::LocalRefusal::StateChangedBeforeSend(reason))
        }
        Error::LocalRefusal(crate::error::LocalRefusal::MissingCapability(reason)) => {
            Error::LocalRefusal(crate::error::LocalRefusal::StateChangedBeforeSend(
                crate::error::LocalFailure::state(
                    crate::error::StateRequirement::Capability(reason.clone()),
                    reason.message,
                ),
            ))
        }
        Error::LocalRefusal(crate::error::LocalRefusal::StartTlsUnavailable) => {
            Error::LocalRefusal(crate::error::LocalRefusal::StateChangedBeforeSend(
                crate::error::LocalFailure::state(
                    crate::error::StateRequirement::Capability(
                        crate::error::CapabilityFailure::new(
                            Capability::StartTls,
                            crate::error::CapabilityFailureReason::NotAdvertised,
                            "STARTTLS is no longer available",
                        ),
                    ),
                    "STARTTLS is no longer available",
                ),
            ))
        }
        other => other,
    })
}

/// Check and encode `cmd` from the state this task owns, writing nothing and
/// arming nothing.
///
/// Every decision the wire bytes depend on is made here, at the moment the
/// command reaches the head of the queue: session legality (the
/// `CommandKind::legal_states` table), capability gates, literal markers and
/// literal8 eligibility, the mailbox encoding, and for APPEND the RFC 6855
/// wrapper and the BINARY requirement. That is what a handle-side encoding
/// lacked: decisions frozen on the handle went stale while the command waited
/// behind another, and the handle's snapshot is republished only when a
/// command COMPLETES.
///
/// Every `Err` is a refusal before the first byte, so the framing is intact
/// and the connection stays usable; the driver loop does not apply
/// `is_connection_fatal` to them. Local refusals carry no transmission
/// evidence of their own (`MissingCapability`, `InvalidInput` and their kin
/// read as `Unsent`), and `StateChangedBeforeSend` reports `Unsent` by
/// construction. No pending state effect is armed until this has succeeded,
/// so a refused SELECT or LOGIN cannot leave a selection / authentication effect behind
/// for the next command's tagged OK to complete.
pub(in crate::connection) fn prepare_command(
    state: &super::state::ProtocolState,
    tag_gen: &mut super::tag::TagGenerator,
    cmd: &Command,
) -> Result<PreparedCommand, Error> {
    admit_live(state, cmd)?;
    let tag = tag_gen.next();
    // `Command`'s Debug never prints a message body or a credential.
    trace!(tag, ?cmd, "driver: encoding IMAP command from live state");
    let wire = encode_command(&tag, cmd, &build_encode_options(state))?;
    Ok(PreparedCommand { tag, wire })
}

/// Arm the command's pending state effects, send it, and run the
/// classification-based response loop: each untagged response is classified
/// via [`classify`](crate::codec::classification::classify) and routed to the
/// consumer (solicited / ambiguous) or the event sink (unsolicited /
/// impossible). An unexpected continuation is an error unless the consumer
/// takes continuations (RFC 3501 Section 7.5).
pub(in crate::connection) async fn run_prepared_command(
    wire_reader: &mut super::wire::WireReader,
    state: &mut super::state::ProtocolState,
    event_sink: &mut event_sink::DriverEventSink,
    cmd: &Command,
    prepared: PreparedCommand,
    consumer: DriverConsumer,
) -> Result<Box<dyn std::any::Any + Send>, Error> {
    let PreparedCommand { tag, wire } = prepared;
    let cmd_kind = cmd.kind();
    let cmd_target: Option<MailboxName> = cmd.mailbox_target().cloned();

    state.arm_effect(cmd, &tag);
    // An opening's responses read before its last literal is granted are the
    // prior selection's: the server does not yet have the command.
    state.await_literal_grants(&tag, wire.segments().len().saturating_sub(1));

    // Send. Exactly one command is on the wire, so the continuation wait has
    // no routing context; a refused literal comes back as that command's own
    // error. Write failures are stamped from socket progress since here.
    let baseline = wire_reader.written();
    match send_wire_command(
        wire_reader,
        state,
        event_sink,
        &wire,
        &tag,
        baseline,
        None,
        consumer.literal_budget(),
    )
    .await?
    {
        SendOutcome::Sent => {}
        SendOutcome::Rejected => {
            // `send_wire_command` reports `Rejected` only with routing.
            return Err(Error::internal_mid_exchange(
                "literal continuation refused outside a pipeline",
                TransmissionState::Acknowledged,
            ));
        }
    }

    dispatch_response_loop(
        wire_reader,
        state,
        event_sink,
        &tag,
        cmd_kind,
        cmd_target,
        consumer,
    )
    .await
}

async fn dispatch_response_loop(
    wire_reader: &mut super::wire::WireReader,
    state: &mut super::state::ProtocolState,
    event_sink: &mut event_sink::DriverEventSink,
    tag: &str,
    cmd_kind: crate::types::CommandKind,
    cmd_target: Option<MailboxName>,
    mut consumer: DriverConsumer,
) -> Result<Box<dyn std::any::Any + Send>, Error> {
    // An opening completed on another path (a SELECT refused while its
    // literal waited for a continuation never reaches this loop's finalize)
    // must not attribute this command's events.
    let _ = state.take_finished_opening();
    // After a successful send, any transport failure is InFlight: the
    // command bytes crossed the side-effect boundary.
    let mut continuation_error = None;
    loop {
        consumer
            .prepare_to_read()
            .await
            .map_err(|e| e.with_attempt(TransmissionState::InFlight))?;
        let frame = read_loop::ReadLoop::next(
            wire_reader,
            state,
            event_sink,
            consumer.literal_budget(),
            read_loop::LoopPolicy {
                tags: &[(tag, Some(true))],
                early_ok_tag: None,
                command_kind: Some(cmd_kind),
                route_untagged: true,
            },
        )
        .await?;
        let notify_before = frame.notify_before;
        let resp = frame.response;

        match resp {
            crate::types::Response::Tagged(t) if t.tag == tag => {
                // ReadLoop emitted critical codes before applying effects.
                let completion_ok = t.status == crate::types::response::StatusKind::Ok;
                let cancellation_acknowledged = t.status == crate::types::response::StatusKind::No;
                let ctx = build_consumer_context(state, cmd_target.as_ref(), tag);
                // Tagged response received: the server acknowledged the
                // command. Errors from finalization (NO/BAD status) carry
                // Acknowledged so recovery can distinguish them from
                // in-flight drops.
                let finalized = consumer.finalize_erased(t, &ctx);
                // An opening's finalize-time events are attributed by the
                // opening's own outcome (`ProtocolState::finish_opening`): the
                // selection result validated, or not. A tagged OK whose answer
                // failed validation still selected the mailbox server-side;
                // its UIDs are withheld from then on.
                let finished = state.take_finished_opening();
                let opening = finished.map(|finished| {
                    if finalized.output.is_ok() {
                        finished.validated
                    } else {
                        if completion_ok {
                            state.withhold_selection_uids();
                        }
                        finished.unvalidated
                    }
                });
                // Re-emit any responses the consumer marked as events, on the
                // FAILURE path as much as the success one. That ordering is the
                // fix: finalization used to be able to return `Err` before this
                // loop ran, so a command that failed took its consumer's
                // buffered `Either` responses down with it.
                //
                // Skip those whose critical code (ALERT/NOTIFICATIONOVERFLOW)
                // was already emitted in the pre-classification pass
                //  -  re-emitting would double-deliver the alert.
                for resp in finalized.prior_selection_events {
                    if !has_critical_response_code(&resp) {
                        // Already published as evidence: when read if the
                        // delimiter was guaranteed, else when the `[CLOSED]`
                        // that proved them the previous selection's was read.
                        let _ = event_sink.emit_unrecorded(resp.into());
                    }
                }
                for resp in finalized.reclassified_as_events {
                    if !has_critical_response_code(&resp) {
                        let _ = match &opening {
                            Some(provenance) => event_sink.emit_with(resp.into(), provenance),
                            None => event_sink.emit(resp.into()),
                        };
                    }
                }
                let finalized_output = finalized.output;
                if completion_ok
                    && finalized_output.is_err()
                    && matches!(
                        cmd_kind,
                        crate::types::CommandKind::Authenticate | crate::types::CommandKind::Login
                    )
                {
                    // The peer entered its authenticated session but the client
                    // rejected verification (for example an incomplete SCRAM
                    // exchange). Outlook users expect a fresh authenticated
                    // connection, never reuse of an unverified session.
                    state.apply_infrastructure_failure();
                }
                if let Err(error) = &finalized_output {
                    retire_if_completion_unusable(state, error);
                }
                if let Some(error) = continuation_error.take() {
                    if cancellation_acknowledged {
                        // Preserve a structured auth code from the terminal
                        // NO when the consumer recognized it, unless a typed
                        // SCRAM refusal already supplies the recovery class. Without one,
                        // the continuation error carries the more useful
                        // server-final explanation.
                        let error = if matches!(
                            &error,
                            Error::ServerStatus(crate::error::ServerStatus::Auth {
                                scram: None,
                                ..
                            })
                        ) {
                            match finalized_output {
                                Err(
                                    completion_error @ Error::ServerStatus(
                                        crate::error::ServerStatus::Auth { code: Some(_), .. },
                                    ),
                                ) => completion_error,
                                _ => error,
                            }
                        } else {
                            error
                        };
                        // A tagged NO closes a cancelled SASL exchange. Return
                        // the auth error only after consuming that completion,
                        // so the next command starts on a synchronized stream.
                        // Preserve the completed exchange evidence on Auth too.
                        return Err(error.with_attempt(TransmissionState::Acknowledged));
                    }
                    // Framing completed, but cancellation did not restore the
                    // agreed authentication state. Retire this session explicitly.
                    state.apply_infrastructure_failure();
                    return Err(Error::Provider(crate::error::ProviderFailure::Protocol(
                        "SASL cancellation did not end with the command's tagged NO".into(),
                    )));
                }
                return finalized_output
                    .map_err(|e| e.with_attempt(TransmissionState::Acknowledged));
            }
            crate::types::Response::Tagged(_) => {
                unreachable!("ReadLoop rejects foreign tags");
            }
            crate::types::Response::Untagged(u) => {
                // (I13): emit alert/notification overflow before
                // classification so they reach the event queue even
                // when the response is routed to a consumer.
                // The command is on the wire: a BYE here is InFlight.
                let expected_logout_bye =
                    cmd_kind == crate::types::CommandKind::Logout && frame.had_bye;
                let code_emitted = frame.code_emitted;

                // RFC 3501 Section 6.1.3 requires LOGOUT's BYE before its
                // tagged OK. It belongs to the LOGOUT consumer and is not a
                // server-initiated disconnect in this one command path.
                if expected_logout_bye {
                    let ctx = build_consumer_context(state, cmd_target.as_ref(), tag);
                    emit_declined(
                        event_sink,
                        consumer.on_response(*u, notify_before, &ctx),
                        code_emitted,
                    );
                    continue;
                }

                let class_ctx = ClassificationContext {
                    notify: notify_before,
                    command_target: cmd_target.as_ref(),
                };
                let rule = classification::classify(cmd_kind, &u, &class_ctx);
                match rule {
                    SolicitationRule::OnlySolicited | SolicitationRule::Either => {
                        let ctx = build_consumer_context(state, cmd_target.as_ref(), tag);
                        emit_declined(
                            event_sink,
                            consumer.on_response(*u, notify_before, &ctx),
                            code_emitted,
                        );
                    }
                    SolicitationRule::OnlyUnsolicited | SolicitationRule::Impossible => {
                        // Skip event_sink.emit for responses whose
                        // critical content (ALERT / NOTIFICATIONOVERFLOW)
                        // was already emitted above  -  avoid double-emit.
                        if !code_emitted {
                            let _ = event_sink.emit((*u).into());
                        }
                    }
                }
            }
            crate::types::Response::Continuation(c) => {
                if continuation_error.is_some() {
                    return Err(Error::Provider(crate::error::ProviderFailure::Protocol(
                        "server sent another SASL continuation after client cancellation".into(),
                    )));
                }
                // A regular or streaming consumer refuses a continuation as a
                // protocol error; only a continuation consumer (AUTHENTICATE)
                // answers one.
                let ctx = build_consumer_context(state, cmd_target.as_ref(), tag);
                let reply = match consumer.on_continuation(c, &ctx) {
                    Ok(reply) => reply,
                    Err(error) if error.is_connection_fatal() => {
                        return Err(error.with_attempt(TransmissionState::InFlight));
                    }
                    Err(error) => {
                        // A non-fatal SASL failure still occurs while the
                        // server is waiting for this exchange's response.
                        // Cancel it and consume the tagged NO before making
                        // the connection available to another command.
                        wire_reader
                            .write_all(b"*\r\n")
                            .await
                            .map_err(|e| e.with_attempt(TransmissionState::InFlight))?;
                        continuation_error = Some(error);
                        continue;
                    }
                };
                let ContinuationReply::Write(bytes) = reply;
                // The command is already on the wire and in an exchange, so a
                // failed reply is InFlight whatever the socket counter says:
                // this is not a new command's first byte.
                wire_reader
                    .write_all(&bytes)
                    .await
                    .map_err(|e| e.with_attempt(TransmissionState::InFlight))?;
            }
            crate::types::Response::Greeting(_) => {
                return Err(Error::Provider(crate::error::ProviderFailure::Protocol(
                    "unexpected greeting mid-command".into(),
                )));
            }
        }
    }
}

/// A tagged completion synchronizes the framing, but not the client's
/// understanding of the exchange. A consumer that finalizes with a
/// desynchronization-class error (`Protocol`, `Parse`, `FetchLiteralLimit`,
/// `InternalMidExchange`, ...) could not make sense of a well-framed answer:
/// the server may be in a state the client never tracked. An enterprise
/// Outlook user whose connection may be silently corrupt expects a fresh
/// connection, never the next command run on this one, so the session is
/// retired. Server refusals and `ProtocolMissing` stay reusable, as
/// `Error::is_connection_fatal` documents.
pub(super) fn retire_if_completion_unusable(
    state: &mut super::state::ProtocolState,
    error: &Error,
) {
    if error.is_connection_fatal() {
        state.apply_infrastructure_failure();
    }
}

/// One retirement decision, before publishing or waking any caller.
///
/// Paths traced for a `Synchronized` completion that leaves the session
/// unusable: a consumer finalize failure (handled here through `error` and
/// at dispatch), STARTTLS / COMPRESS failing after their tagged OK and a
/// failed mandatory capability refresh (both mark Logout where the
/// invariant is lost), a poisoned transport (every poisoning site marks
/// Logout), and gated commands failing locally (before the first byte, so
/// `Untouched` and reusable).
///
/// Framing alone is insufficient: a required capability refresh may finish
/// with tagged NO on a synchronized stream, yet leave a half-transitioned
/// session. Upgrades may also poison the transport after a tagged OK. Those
/// paths mark Logout at the point that invariant is lost. Keep that signal
/// alongside the framing outcome produced by the shared read boundary.
/// Enterprise users expect a fresh connection after either failure, rather
/// than later commands using stale capabilities or a poisoned transport.
///
/// `error` is the exchange's own error, if any. Once a byte may have left
/// (framing not `Untouched`), a desynchronization-class error retires the
/// session even when the last frame read was the command's tagged
/// completion: a synchronized wire does not prove the client and server
/// agree on the session (see `retire_if_completion_unusable`). A refusal
/// made before the first byte leaves the framing `Untouched` and never
/// retires, whatever its error variant.
fn finish_exchange(
    state: &mut super::state::ProtocolState,
    cmd_rx: &mut mpsc::Receiver<DriverCommand>,
    error: Option<&Error>,
) {
    if state.framing != read_loop::Framing::Untouched
        && let Some(error) = error
    {
        retire_if_completion_unusable(state, error);
    }
    let retire = state.session_state() == super::SessionState::Logout
        || state.framing == read_loop::Framing::Desynchronized;
    if retire {
        state.apply_infrastructure_failure();
        cmd_rx.close();
    }
}

/// Publish the state snapshot before waking the command caller.
///
/// `ClaimedReply::answer` may schedule the caller on another runtime worker
/// immediately, so the watch snapshot must be visible first. Only a claimed
/// command can be answered at all (`ClaimedReply` is the sole answering
/// type), so this runs only for commands the driver took ownership of.
///
/// The ordering is a convention every completion arm must follow, not a
/// type-level guarantee: nothing stops a future arm from calling
/// `ClaimedReply::answer` directly and answering a caller that then reads a
/// stale snapshot. Making it unrepresentable (an answering handle that cannot
/// be used without publishing) was considered and ruled not worth its
/// machinery while every completion arm lives in the one `match cmd` in
/// `driver_task` directly above, where the deviation is visible by reading a
/// single function. Revisit if a new state-changing driver command lane is
/// added somewhere else.
fn publish_then_answer<T>(publish: impl FnOnce(), reply: ClaimedReply<T>, result: T) {
    publish();
    reply.answer(result);
}

/// Turn a side-effect digest for an untagged response into the fatal BYE
/// result the shared read boundary honors, except LOGOUT dispatch and shutdown,
/// which must consume the required BYE before their tagged completion.
///
/// Private on purpose: the ordering constraint below (response-code events
/// first, so an ALERT carried by BYE reaches the event queue before the
/// command exits) is only safe if every read loop applies it the same way.
/// `process_untagged_prefix` is that single application point, and keeping
/// this unexported is what stops a fifth hand-rolled copy of the pair from
/// drifting out of order again.
///
/// `phase` is how far the active command had got when the read happened.
/// An untagged BYE does not complete that command, so its outcome is unknown
/// once any of it is on the wire: every read loop today reads only after
/// writing, and passes `InFlight`. The BYE used to carry no attempt at all,
/// which reads as `Unsent` and let a non-idempotent command the server may
/// have executed be retried blind.
fn short_circuit_on_bye(
    digest: super::state::SideEffectDigest,
    response: &UntaggedResponse,
    phase: bifrost_types::TransmissionState,
    command_kind: Option<crate::types::CommandKind>,
) -> Result<(), Error> {
    if !digest.had_bye() {
        return Ok(());
    }

    let UntaggedResponse::Status { status, text, code } = response else {
        debug_assert!(false, "only an untagged BYE may set the BYE digest");
        // Raised mid-read, with the state machine already marked for BYE:
        // the connection retires.
        return Err(Error::internal_mid_exchange(
            "BYE digest without a status response",
            phase,
        ));
    };
    debug_assert!(matches!(status, UntaggedStatus::Bye));
    if command_kind == Some(crate::types::CommandKind::Logout) {
        return Ok(());
    }
    Err(Error::bye_with_code(text.clone(), code.clone()).with_attempt(phase))
}

/// The shared prologue every driver read loop runs on an untagged response:
/// emit response-code events, then fail on BYE unless servicing LOGOUT.
/// Returns whether a code event was emitted, which the caller uses to decide
/// whether the response still needs a plain event of its own.
///
/// `phase` stamps the BYE error (see `short_circuit_on_bye`); each loop
/// states how far its command had got rather than leaving it unstamped.
/// `command_kind` admits the LOGOUT exception for dispatch and shutdown.
/// Pipelines and other event-only exchanges cannot make that exception.
pub(super) fn process_untagged_prefix(
    digest: super::state::SideEffectDigest,
    response: &UntaggedResponse,
    event_sink: &mut event_sink::DriverEventSink,
    phase: bifrost_types::TransmissionState,
    command_kind: Option<crate::types::CommandKind>,
) -> Result<bool, Error> {
    let code_emitted = emit_untagged_response_code_events(response, event_sink);
    short_circuit_on_bye(digest, response, phase, command_kind)?;
    Ok(code_emitted)
}

// ---------------------------------------------------------------------------
// Pure helpers  -  derive protocol context from ProtocolState
// ---------------------------------------------------------------------------

/// Derive the UTF-8 wire mode from protocol state.
///
/// UTF-8 mode when `UTF8=ACCEPT` (RFC 6855 Section 3) has been enabled or
/// `IMAP4rev2` is active (RFC 9051 Section 7). Asks the same authority the
/// encoder uses so reads and writes cannot disagree.
fn utf8_mode(state: &super::state::ProtocolState) -> crate::types::wire::WireMode {
    state.session.utf8_mode()
}

/// Derive the literal negotiation mode from capabilities.
///
/// RFC 7888 Section4 (LITERAL+), Section5 (LITERAL-), RFC 3501 Section4.3 (synchronizing).
#[cfg(test)]
fn literal_mode(state: &super::state::ProtocolState) -> LiteralMode {
    state.session.literal_mode()
}

/// Build an [`EncodeOptions`] snapshot from protocol state.
///
/// The driver builds encode options from the state it owns; there is no
/// second builder on the connection handle.
fn build_encode_options(state: &super::state::ProtocolState) -> EncodeOptions {
    EncodeOptions::from_session(std::sync::Arc::clone(&state.session))
}

/// Build a [`ConsumerContext`] from protocol state.
///
/// The driver constructs this inline from the state it owns; there is no
/// method on `ImapConnection` that builds one.
fn build_consumer_context<'a>(
    state: &'a super::state::ProtocolState,
    command_target: Option<&'a MailboxName>,
    command_tag: &'a str,
) -> ConsumerContext<'a> {
    ConsumerContext {
        session: &state.session,
        command_target,
        command_tag,
        select_rows_ambiguous: state.finished_opening_rows_ambiguous(),
    }
}

// ---------------------------------------------------------------------------
// Submodules
// ---------------------------------------------------------------------------

pub(super) mod event_sink;

#[cfg(test)]
#[path = "mod_tests.rs"]
mod tests;

/// A declined response belongs to the driver's event path immediately. Preserve
/// it even if a later read fails; critical codes already emitted by ReadLoop
/// are never published twice. The consumer owns no generic event backlog.
fn emit_declined(
    event_sink: &mut event_sink::DriverEventSink,
    declined: Option<UntaggedResponse>,
    code_emitted: bool,
) {
    if let Some(response) = declined
        && (!code_emitted
            || matches!(
                response,
                UntaggedResponse::Status {
                    status: UntaggedStatus::Bye,
                    ..
                }
            ))
    {
        // ALERT/NOTIFICATIONOVERFLOW replace an ordinary status event, but a
        // LOGOUT BYE independently reports session termination. Outlook users
        // must receive that observation as well as the server's alert.
        let _ = event_sink.emit(response.into());
    }
}

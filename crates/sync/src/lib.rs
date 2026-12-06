// The crate-internal `Error` aggregates engine failure modes plus a wrapped
// `AccountError` when one crosses a sync boundary. `AccountError` itself is
// `Arc<Inner>`-backed and small; the engine's own variants account for the
// other size. Boxing each variant would add allocation churn in the engine
// hot path (cursor decode, checkpoint write) without changing the trait
// surface that consumers see, which already returns `Result<_, AccountError>`.
#![allow(clippy::result_large_err)]
//! `bifrost-sync` is the engine that drives `bifrost-types::Account`
//! implementations.
//!
//! Three layers (see `reference/jmap.md`, `reference/imap.md` for
//! per-protocol detail):
//!
//! - `bifrost-net` (sibling) - shared transport.
//! - `bifrost-{jmap,imap,gmail,graph,smtp}` (sibling) - per-protocol
//!   wire primitives.
//! - `bifrost-sync` (this crate) - scheduler, multiplexer, backfill,
//!   push reconciliation, mutation pipeline, checkpoint envelope,
//!   cancellation, observability.
//!
//! Compile-time clean: the engine depends only on `bifrost-types`. Any
//! protocol crate is opaque to the engine; consumers wire one
//! `Arc<dyn AccountFactory>` per account and the engine owns the
//! lifecycle.

#![forbid(unsafe_code)]

pub mod backfill;
mod backoff;
pub mod cancel;
mod consumer;
pub mod control;
pub mod cursor;
pub mod delivery;
pub mod engine;
mod engine_errors;
pub mod error;
mod inventory_walk;
pub mod multiplexer;
pub mod mutation;
pub mod push;
mod recovery;
pub mod repair;
pub mod scheduler;
pub mod throttle;
pub mod types;

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
pub(crate) mod test_common;

// Engine entry types.
pub use engine::{SyncEngine, SyncEngineBuilder};

// Consumer controls and injected push ingress belong to the engine.
pub use bifrost_types::Priority;
pub use consumer::{
    AccountControl, Control, DurableCheckpointSet, InvalidationSink, PauseReason, SinkPush,
    WatchEvent,
};

// Engine-side error and the shared warning vocabulary. Terminal
// account errors are surfaced through `bifrost_types::Fatal` (the
// engine boundary newtype) via `RecoveryPlan::Terminal`.
pub use error::{
    AckOutcome, AckRejection, AckTokenFault, AdmissionFailure, CompletionRefusal, Error,
    EstablishFailure, PushAskStall, Warning,
};

// Throttle bucket so consumers / instrumentation can observe engine
// throttle state if needed.
pub use throttle::ThrottleBucket;

// Cursor and checkpoint plumbing.
pub use cursor::{
    AckKey, AckKeyring, AckToken, AttachmentFence, BarrierIncident, BarrierPolicy, ChangeLaneRead,
    ChangeRowIdentity, ChangeRowMetadata, CheckpointStore, CheckpointTransition, CursorRegistry,
    DebtLedger, DischargeEvidence, DynCheckpointStore, ENGINE_VERSION, EntryPolicy,
    InMemoryCheckpointStore, LEDGER_ENVELOPE_VERSION, LaneGeneration, LaneRead, LedgerEntry,
    LineageBegin, LineageBudget, LineageId, MIN_MIGRATABLE, MIN_MIGRATABLE_LEDGER, Observation,
    OperatorId, PendingCoverage, ProofStatus, PublicationReceipt, PurgeLane, RepairBinding,
    RepairCandidate, RetireExpect, RetirementOp, RowTag, ScopeGenerations, ScopeLineage,
    UnixSeconds, decode_ack_token, decode_envelope, decode_ledger, encode_ack_token,
    encode_envelope, encode_ledger,
};

// Inventory coverage repair.
pub use repair::{DEFAULT_REPAIR_BUDGET, RepairResolution, run_repair_pass};

// Engine configuration knobs.
pub use scheduler::{BudgetGate, ConcurrencyBudget, Scheduler, WorkKind};
pub use types::{
    BackfillConfig, EngineConfig, Incarnation, MultiplexerConfig, MutationConfig, PushConfig,
    SchedulerConfig,
};

// Engine-side control implementation, exposed so tests / consumers
// pattern-match on the concrete type when convenient.
pub use control::SyncControl;

// Cancellation primitive.
pub use cancel::{Boundary, BoundaryRequest, BoundaryView};

// Mutation pipeline entry points.
pub use mutation::{
    IdempotencyVendor, MutationCampaignId, MutationReport, MutationTargetReport,
    PartialCommitObservation, ReadbackOutcome, TargetOutcome, run_readback_guard,
};

// Consumer output types for the per-account change broadcast.
pub use delivery::{ChangesReceiver, EventScope, MultiplexerEvent};

// What the public workers (multiplexer, push reconciler, push sink) ask of
// the account's reopen listener, and the sender they ask through.
pub use engine::supervisor::{ReopenRequest, ReopenSender, Stamp};

pub use push::health::{PushHealth, PushLaneHealth, PushLaneState};

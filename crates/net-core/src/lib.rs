#![forbid(unsafe_code)]
// The transport `Error` preserves response evidence (HeaderMap + capped
// body, inline and via FinalResponse) so protocol crates can pattern-match
// status, headers, and body without a Box deref. The enum is uniformly large
// rather than lopsided, so boxing to satisfy `result_large_err` would only
// add an allocation on the cold error path.
#![allow(clippy::result_large_err)]
//! Account plumbing shared by every bifrost protocol client, with no HTTP
//! stack.
//!
//! `bifrost-net-core` owns what the socket protocols (SMTP, LMTP, IMAP,
//! ManageSieve) share with the HTTP ones: credentials and the TLS mode
//! vocabulary, OAuth token sources with their single-flight refresher, the
//! per-account bandwidth budget, registry and meter, the metered stream
//! wrapper, and the transport `Error` with its projection onto
//! `bifrost_types::AccountError`. The HTTP transport itself (`Net`,
//! `AccountNet`, request building, retry, rate limiting, redirects) is
//! `bifrost-net`, which depends on this crate and re-exports all of it.
//!
//! The split exists so a consumer of `bifrost-smtp`, or of `bifrost-imap`
//! without its `dav` feature, does not compile reqwest, hyper or h2.

pub mod account_error;
pub mod attempt;
pub mod auth;
pub mod bandwidth;
pub mod budget;
pub mod claims;
pub mod credentials;
pub mod error;
pub mod hold;
pub mod http_status;
mod metered_stream;
pub mod precedence;
pub mod retry_after;

pub use account_error::{
    NetErrorContext, into_account_error_with_throttle_scope, token_source_account_error,
};
pub use attempt::{
    AttemptLedger, AttemptOutcome, CommitEvidence, RequestEvidence, is_proven_refusal,
};
pub use auth::{
    AccessToken, CoordinatedTokenSource, OAuthRefresher, RefreshState, StaticTokenSource,
    TokenSource, coordinate,
};
pub use bandwidth::{AccountMeter, BandwidthMeter, MeterSink, MeterSinkHandle};
pub use bifrost_types::{
    AccountFuture, AccountId, ByteRange, Priority, RetryHint, TransmissionState,
};
pub use budget::{
    BandwidthBudget, BandwidthCapOwner, BandwidthDirection, BandwidthRegistry, Reservation,
};
pub use credentials::{Credentials, IntoSecretString};
pub use error::{
    Error, FinalResponse, MalformedRedirectKind, RangeFailureKind, RetryStopReason, STATUS_BODY_CAP,
};
pub use hold::{Held, HoldDeadline, HoldKind};
pub use http_status::{HttpErrorPolicy, StatusOverride, StatusPolicy, classify_status};
pub use metered_stream::MeteredStream;

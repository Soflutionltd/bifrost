use super::diagnostic::DiagnosticText;
use super::{AccountError, ErrorScope, OperatorOverrideReason, StrategyDowngrade};

#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Warning {
    pub kind: WarningKind,
    pub message: DiagnosticText,
    pub next_action: Option<DiagnosticText>,
    pub protocol_detail: Option<DiagnosticText>,
    pub retry_count: u32,
    /// Advisory evidence, never an instruction to retry the successful parent
    /// operation. A skipped share must retain its grant/transport distinction.
    pub error: Option<AccountError>,
    pub scope: Option<ErrorScope>,
    pub strategy_downgrade: Option<StrategyDowngrade>,
}

impl Warning {
    #[must_use]
    pub fn new(kind: WarningKind, message: DiagnosticText) -> Self {
        Self {
            kind,
            message,
            next_action: None,
            protocol_detail: None,
            retry_count: 0,
            error: None,
            scope: None,
            strategy_downgrade: None,
        }
    }

    #[must_use]
    pub fn user_safe(kind: WarningKind, message: impl Into<String>) -> Self {
        Self::new(kind, DiagnosticText::user_safe(message))
    }

    #[must_use]
    pub fn support_only(kind: WarningKind, message: impl Into<String>) -> Self {
        Self::new(kind, DiagnosticText::support_only(message))
    }

    #[must_use]
    pub fn with_next_action(mut self, next_action: DiagnosticText) -> Self {
        self.next_action = Some(next_action);
        self
    }

    #[must_use]
    pub fn with_protocol_detail(mut self, protocol_detail: DiagnosticText) -> Self {
        self.protocol_detail = Some(protocol_detail);
        self
    }

    #[must_use]
    pub fn with_retry_count(mut self, retry_count: u32) -> Self {
        self.retry_count = retry_count;
        self
    }

    #[must_use]
    pub fn with_error(mut self, error: AccountError) -> Self {
        if self.scope.is_none() {
            self.scope = error.scope().cloned();
        }
        self.error = Some(error);
        self
    }

    #[must_use]
    pub fn with_optional_error(self, error: Option<AccountError>) -> Self {
        match error {
            Some(error) => self.with_error(error),
            None => self,
        }
    }

    #[must_use]
    pub fn with_scope(mut self, scope: ErrorScope) -> Self {
        self.scope = Some(scope);
        self
    }

    #[must_use]
    pub fn with_strategy_downgrade(mut self, downgrade: StrategyDowngrade) -> Self {
        self.strategy_downgrade = Some(downgrade);
        self
    }

    /// Discovery's advisory skip lane, using the same evidence as page/open
    /// skips. Primary discovery can finish while a delegate is unavailable.
    #[must_use]
    pub fn skipped(scope: Option<ErrorScope>, error: AccountError) -> Self {
        let mut warning = Self::support_only(WarningKind::ScopeSkipped, "scope discovery skipped")
            .with_error(error);
        if let Some(scope) = scope {
            warning.scope = Some(scope);
        }
        warning
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum WarningKind {
    StrategyDowngraded,
    ScopeSkipped,
    UidCountMismatch {
        expected: u32,
        actual: usize,
    },
    NotifyRefused,
    Engine(EngineNotice),
    OperatorAttentionNeeded,
    /// No built-in producer currently emits this variant. Throttling reaches
    /// consumers as classified `AccountError` recovery (throttle scope and
    /// retry advice), and an injected push watch's retryable failure as
    /// `Engine(EngineNotice::PushRetrying)` carrying that error; a throttle
    /// absorbed by transport retries is not a consumer warning at all. Kept
    /// as published surface; removing it is the owner's call.
    Throttled,
    /// A server clock observed to differ from the local clock by more than the
    /// consumer's threshold. No producer in this workspace emits it yet: no
    /// code measures server clock skew. The unit shape is not a commitment;
    /// an eventual producer may carry the signed offset and its uncertainty.
    ClockSkew,
    BlobNotByteStream,
    /// No built-in producer currently emits this variant, and what would
    /// count as a skipped read-back is not defined here. Kept as published
    /// surface; removing it is the owner's call.
    ReadbackSkipped,
    /// The change-stream broadcast ring overflowed and batches were lost;
    /// the consumer must reconcile from its last durable checkpoint.
    ///
    /// Structural on purpose: a consumer's whole recovery path (detach,
    /// re-drive, reconcile) hangs on telling this apart from the other
    /// account-scoped warnings, and before this variant existed the only
    /// discriminator was the message-text prefix - a contract no one had
    /// signed. Minted exclusively by the multiplexer's `ChangesReceiver`
    /// when it converts `RecvError::Lagged` into an observable event.
    ChangeStreamLagged,
    /// An inventory walk ended without the `Done` or `Terminated` every walk
    /// must end in, so nothing proved how far the enumeration got, and the walk
    /// is not treated as complete: backfill withholds the scope's completion
    /// marker, and the inventory fusion walk establishes no cursor. Pages
    /// acknowledged earlier in the walk still stand. A producer defect, not
    /// something the user can fix, but the user sees a scope that never
    /// finishes and this says why. Minted by both engine inventory front ends.
    InventoryEndedUnannounced,
    /// A create was acknowledged, but the answer carried no usable identity
    /// for the new object (IMAP without APPENDUID, a provider answer whose id
    /// is absent or empty). The object exists; this call cannot address it.
    /// Explains every [`crate::Created`] without an id.
    CreatedWithoutIdentity,
    /// An update was stored, but the server's answer did not name the object
    /// afterwards, and the update is one that can change the id (a move, a
    /// profile link). The edit landed and must not be repeated; this call
    /// cannot address the object, and sync settles its identity. Explains
    /// every [`crate::ContactUpdated`] and [`crate::EventUpdated`] without an id.
    UpdatedWithoutIdentity,
    /// A filter was saved, but the request to make it the active one did not
    /// complete: the server refused it, or its answer never confirmed it. The
    /// filter exists; its activation state is not established either way (a
    /// replaced script may have kept its earlier active status). The attached
    /// error is the activation leg's, and its recovery advice concerns that
    /// leg, never the save.
    FilterActivationIncomplete,
    /// The server completed the request and attached advice of its own, such
    /// as compiler warnings for a saved Sieve script. The request succeeded;
    /// the protocol detail carries the server's text.
    ServerAdvisory,
    Other,
}

/// Branchable engine advisories. Counts describe this observation, not a
/// durable total. The enclosing warning carries scope and classified evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum EngineNotice {
    RecoveryWaitBudgetExhausted,
    EstablishRetryBudgetExhausted,
    SchemaRecoveryFailed,
    ScopeDisabled,
    ScopeCapabilityDowngraded,
    OperatorOverrideRequired(OperatorOverrideReason),
    BarrierStop {
        regions: usize,
    },
    DegradedCoverage {
        obligations: usize,
    },
    WalkSuperseded,
    PushDisconnected {
        lane: Option<crate::PushLane>,
    },
    PushRetrying,
    /// A push unit, session or injected watch failed with a terminal
    /// classification. Advisory only: polling stays in place for every scope,
    /// so this is "live updates fell back to polling", never "account dead" -
    /// an enterprise user whose push registration is refused still expects
    /// mail to arrive. The attached error carries the failing unit's scope and
    /// cause. It does not promise the unit is never retried: a registration
    /// lane backs off and reruns, a parked connection restarts on a topology
    /// or generation change, and an injected watch (`lane: None`) is retried
    /// by its owner. Current lane disposition is `push_health`'s to report.
    PushDegraded {
        lane: Option<crate::PushLane>,
    },
    DedupeByClientId,
    /// A page an engine passthrough forwarded is not exhaustive: it skipped
    /// scopes, could not return some resources, or a result limit cut it
    /// short (`Page::truncated`). One notice per page, carrying every signal
    /// the page holds; the returned `Page` stays the actionable copy.
    IncompletePage {
        skipped_scopes: usize,
        failed_ids: usize,
        /// A provider or caller result limit cut the results with no
        /// continuation for the cut part. Holds even when the page also
        /// carries a `next_cursor`.
        truncated: bool,
    },
    /// The provider cannot rebaseline this scope's installed continuation
    /// (`Account::rebaseline_domain` refused). The scope's rebaseline demand
    /// stays owed and the engine retries rarely; the attached error names
    /// the refusal.
    RebaselineUnsupported,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AccountErrorBuilder, AccountOperation, CursorScope, FolderId, PrimaryCause, ServerCause,
    };

    #[test]
    fn skipped_discovery_retains_classification_and_explicit_scope() {
        let failure_scope = ErrorScope::Cursor(CursorScope::Folder(FolderId("calendars".into())));
        let scope = ErrorScope::Account;
        let error = AccountErrorBuilder::new(PrimaryCause::Server(ServerCause::Unavailable {
            retry_hint: None,
        }))
        .scope(failure_scope)
        .operation(AccountOperation::DiscoverCursorScopes)
        .try_build()
        .expect("classified failure");
        let warning = Warning::skipped(Some(scope.clone()), error.clone());
        assert_eq!(warning.kind, WarningKind::ScopeSkipped);
        assert_eq!(warning.scope, Some(scope));
        let retained = warning.error.expect("originating error");
        assert_eq!(retained.kind(), error.kind());
        assert_eq!(retained.recovery(), error.recovery());
        assert_eq!(retained.scope(), error.scope());
        assert_eq!(retained.operation(), error.operation());
        assert_eq!(
            retained.suggested_remediation(),
            error.suggested_remediation()
        );
    }
}

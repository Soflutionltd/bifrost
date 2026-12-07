//! Account rebaseline settlement: the parent demand, its children, and the
//! topology evidence that resolves them.
//!
//! An account clear leaves the engine no memory of which scopes the consumer
//! held, so the engine never decides a historical scope's fate from its own
//! scope lists. Three proofs are kept apart:
//!
//! - discovery: the provider's positive per-namespace evidence
//!   (`TopologyEvidence::discovery_complete`);
//! - projection: the consumer's verdict when it committed the evidence's
//!   Topology marker (`TopologyVerdict`), which covers scopes the engine has
//!   never seen;
//! - children: a scope demand for every discovered scope, each either
//!   repaired under a continuation validated in the current incarnation or
//!   resolved as authoritatively absent.
//!
//! The parent clears only when all three hold for the current evidence. A
//! repaired child and a removed one are distinct: removal condemns both
//! checkpoint lanes so a returning key establishes fresh, and evidence
//! activation gives it a new child before that evidence can settle anything.

use bifrost_types::{CursorScope, NamespaceId, ScopePresence, TopologyEvidence, TopologyVerdict};

use super::{DebtLedger, RebaselineDemand, RebaselineReason, RebaselineTarget};

/// What a topology acknowledgement did to the ledger.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct TopologyAckOutcome {
    /// Children resolved as authoritatively absent. The writer owes both purge
    /// lanes for each in the same write, before the key can be admitted again.
    pub(crate) absent: Vec<CursorScope>,
    /// The account demand settled in this write.
    pub(crate) parent_cleared: bool,
}

impl DebtLedger {
    /// Children of the account demand repaired under a trusted continuation.
    pub fn rebaseline_repaired(&self) -> &[(CursorScope, NamespaceId)] {
        &self.rebaseline_repaired
    }

    /// The codec's door: the decoded list, after the demands it excludes.
    pub(crate) fn restore_rebaseline_repaired(
        &mut self,
        repaired: Vec<(CursorScope, NamespaceId)>,
    ) {
        self.rebaseline_repaired = repaired;
    }

    fn account_demand(&self) -> Option<&RebaselineDemand> {
        self.rebaseline_demands
            .iter()
            .find(|demand| demand.target == RebaselineTarget::Account)
    }

    /// Evidence activation, in the writer turn that makes `evidence` current:
    /// ensure a child for every discovered scope that is neither outstanding
    /// nor repaired. Never replaces an outstanding demand's id, so an attempt
    /// in flight can still settle it. A repaired child whose key the evidence
    /// now binds elsewhere follows its key. A no-op without an account demand.
    pub(crate) fn activate_topology_evidence(&mut self, evidence: &TopologyEvidence) {
        if self.account_demand().is_none() {
            return;
        }
        for (scope, namespace) in evidence.scopes() {
            if let Some((_, bound)) = self
                .rebaseline_repaired
                .iter_mut()
                .find(|(repaired, _)| repaired == scope)
            {
                bound.clone_from(namespace);
                continue;
            }
            let target = RebaselineTarget::Scope(scope.clone());
            if let Some(outstanding) = self
                .rebaseline_demands
                .iter_mut()
                .find(|demand| demand.target == target)
            {
                outstanding.namespace = Some(namespace.clone());
                continue;
            }
            let mut demand = RebaselineDemand::new(target, RebaselineReason::MissingCheckpoint);
            demand.namespace = Some(namespace.clone());
            self.rebaseline_demands.push(demand);
        }
    }

    /// A complete End for `demand` was acknowledged: the scope demand with
    /// that id settles. A child of the account demand moves to the repaired
    /// list. A stale id (superseded by a reset) settles nothing.
    pub(crate) fn settle_scope_rebaseline(&mut self, demand: uuid::Uuid) -> bool {
        let Some(at) = self.rebaseline_demands.iter().position(|current| {
            current.id == demand && matches!(current.target, RebaselineTarget::Scope(_))
        }) else {
            return false;
        };
        let settled = self.rebaseline_demands.remove(at);
        if let (RebaselineTarget::Scope(scope), Some(namespace)) =
            (settled.target, settled.namespace)
            && self.account_demand().is_some()
        {
            self.rebaseline_repaired.push((scope, namespace));
        }
        true
    }

    /// A Topology marker for `demand` under the CURRENT `evidence` was
    /// acknowledged with `verdict`. The caller has already refused a receipt
    /// whose evidence id is not current. Applies the absence rule to
    /// outstanding and repaired children alike, then settles the parent if
    /// every proof holds. `validated` answers whether the current incarnation
    /// has validated the installed continuation backing a repaired scope.
    pub(crate) fn apply_topology_ack(
        &mut self,
        demand: uuid::Uuid,
        evidence: &TopologyEvidence,
        verdict: TopologyVerdict,
        validated: impl Fn(&CursorScope) -> bool,
    ) -> TopologyAckOutcome {
        let mut outcome = TopologyAckOutcome::default();
        if self.account_demand().map(|parent| parent.id) != Some(demand) {
            return outcome;
        }
        let absent = |scope: &CursorScope, namespace: &NamespaceId| {
            evidence.presence(scope, namespace) == ScopePresence::Absent
        };
        self.rebaseline_demands
            .retain(|child| match (&child.target, &child.namespace) {
                (RebaselineTarget::Scope(scope), Some(namespace)) if absent(scope, namespace) => {
                    outcome.absent.push(scope.clone());
                    false
                }
                // A demand staged by an aborted cutover has no binding. Under
                // a complete discovery that lists the scope nowhere, it
                // describes nothing the provider still has.
                (RebaselineTarget::Scope(scope), None)
                    if evidence.discovery_complete() && evidence.binding(scope).is_none() =>
                {
                    outcome.absent.push(scope.clone());
                    false
                }
                _ => true,
            });
        self.rebaseline_repaired.retain(|(scope, namespace)| {
            if absent(scope, namespace) {
                outcome.absent.push(scope.clone());
                false
            } else {
                true
            }
        });
        outcome.parent_cleared = verdict == TopologyVerdict::Reconciled
            && self.account_rebaseline_settles(evidence, &validated);
        if outcome.parent_cleared {
            self.rebaseline_demands
                .retain(|current| current.target != RebaselineTarget::Account);
            self.rebaseline_repaired.clear();
        }
        outcome
    }

    /// The discovery and children proofs for the current evidence. The
    /// projection proof (a `Reconciled` verdict on the current evidence) is
    /// the caller's: when it precedes the last child's End, that End's write
    /// asks this again and clears the parent in the same write.
    pub(crate) fn account_rebaseline_settles(
        &self,
        evidence: &TopologyEvidence,
        validated: impl Fn(&CursorScope) -> bool,
    ) -> bool {
        evidence.discovery_complete()
            && !self
                .rebaseline_demands
                .iter()
                .any(|demand| matches!(demand.target, RebaselineTarget::Scope(_)))
            && evidence.scopes().all(|(scope, _)| {
                self.rebaseline_repaired
                    .iter()
                    .any(|(repaired, _)| repaired == scope)
                    && validated(scope)
            })
    }

    /// Clear the account demand once every proof holds; the End-side twin
    /// of the settlement inside `apply_topology_ack`.
    pub(crate) fn clear_account_rebaseline(&mut self, demand: uuid::Uuid) -> bool {
        if self.account_demand().map(|parent| parent.id) != Some(demand) {
            return false;
        }
        self.rebaseline_demands
            .retain(|current| current.target != RebaselineTarget::Account);
        self.rebaseline_repaired.clear();
        true
    }
}

#[cfg(test)]
mod tests {
    use bifrost_types::{
        FolderId, NamespaceDisposition, NamespaceFamily, RebaselineNamespace, SkippedScope,
    };

    use super::*;

    fn ns(family: &str, key: &str) -> NamespaceId {
        NamespaceId {
            family: NamespaceFamily(family.into()),
            key: key.into(),
        }
    }

    fn folder(id: &str) -> CursorScope {
        CursorScope::Folder(FolderId(id.into()))
    }

    fn evidence(shared_ok: bool, primary: &[&str]) -> TopologyEvidence {
        let skip = SkippedScope {
            scope: bifrost_types::ErrorScope::Account,
            error: bifrost_types::AccountError::unsupported(
                bifrost_types::AccountOperation::DiscoverCursorScopes,
                bifrost_types::Protocol::Graph,
            ),
        };
        TopologyEvidence {
            namespaces: vec![
                RebaselineNamespace {
                    namespace: ns("primary", "me"),
                    discovered: primary.iter().map(|id| folder(id)).collect(),
                    disposition: NamespaceDisposition::Complete,
                },
                RebaselineNamespace {
                    namespace: ns("shared", "team"),
                    discovered: Vec::new(),
                    disposition: if shared_ok {
                        NamespaceDisposition::Complete
                    } else {
                        NamespaceDisposition::Incomplete(vec![skip])
                    },
                },
            ],
            authoritative_families: vec![
                NamespaceFamily("primary".into()),
                NamespaceFamily("shared".into()),
            ],
            families_complete: true,
        }
    }

    fn parent(ledger: &DebtLedger) -> uuid::Uuid {
        ledger.account_demand().expect("account demand").id
    }

    fn child(ledger: &DebtLedger, scope: &CursorScope) -> Option<uuid::Uuid> {
        ledger
            .rebaseline_demands()
            .iter()
            .find(|demand| demand.target == RebaselineTarget::Scope(scope.clone()))
            .map(|demand| demand.id)
    }

    /// The acceptance case. After a clear, the healthy namespace's child
    /// repairs and a scope absent from it resolves, while the failed shared
    /// namespace keeps the parent alive however the consumer answers.
    #[test]
    fn a_failed_namespace_keeps_the_parent_while_a_healthy_one_resolves() {
        let mut ledger = DebtLedger::new();
        ledger.rebaseline_after_account_clear(RebaselineReason::SchemaReset);
        let first = evidence(false, &["inbox", "x"]);
        ledger.activate_topology_evidence(&first);
        let inbox = child(&ledger, &folder("inbox")).expect("inbox child");
        assert!(ledger.settle_scope_rebaseline(inbox));

        // A later discovery: X is gone from the complete primary namespace.
        let second = evidence(false, &["inbox"]);
        ledger.activate_topology_evidence(&second);
        let outcome = ledger.apply_topology_ack(
            parent(&ledger),
            &second,
            TopologyVerdict::Reconciled,
            |_| true,
        );
        assert_eq!(outcome.absent, vec![folder("x")]);
        assert!(!outcome.parent_cleared, "the shared namespace failed");
        assert!(child(&ledger, &folder("x")).is_none());

        // The shared namespace recovers: new evidence, and the parent clears.
        let third = evidence(true, &["inbox"]);
        ledger.activate_topology_evidence(&third);
        let outcome =
            ledger.apply_topology_ack(parent(&ledger), &third, TopologyVerdict::Reconciled, |_| {
                true
            });
        assert!(outcome.parent_cleared);
        assert!(ledger.rebaseline_demands().is_empty());
        assert!(ledger.rebaseline_repaired().is_empty());
    }

    /// The consumer's verdict is its own proof: complete discovery and
    /// repaired children do not clear a parent the consumer reports
    /// unresolved, nor one whose continuation is not yet validated.
    #[test]
    fn the_parent_needs_the_verdict_and_validated_continuations() {
        let mut ledger = DebtLedger::new();
        ledger.rebaseline_after_account_clear(RebaselineReason::SchemaReset);
        let evidence = evidence(true, &["inbox"]);
        ledger.activate_topology_evidence(&evidence);
        let inbox = child(&ledger, &folder("inbox")).expect("inbox child");
        assert!(ledger.settle_scope_rebaseline(inbox));
        let id = parent(&ledger);
        assert!(
            !ledger
                .apply_topology_ack(id, &evidence, TopologyVerdict::Unresolved, |_| true)
                .parent_cleared
        );
        assert!(
            !ledger
                .apply_topology_ack(id, &evidence, TopologyVerdict::Reconciled, |_| false)
                .parent_cleared
        );
        assert!(
            ledger
                .apply_topology_ack(id, &evidence, TopologyVerdict::Reconciled, |_| true)
                .parent_cleared
        );
    }

    /// An absence removes a repaired child outright, so the same key's
    /// return gets a fresh child before its evidence can settle anything.
    #[test]
    fn a_returning_key_after_absence_owes_a_fresh_child() {
        let mut ledger = DebtLedger::new();
        ledger.rebaseline_after_account_clear(RebaselineReason::SchemaReset);
        ledger.activate_topology_evidence(&evidence(false, &["x"]));
        let x = child(&ledger, &folder("x")).expect("x child");
        assert!(ledger.settle_scope_rebaseline(x));
        let gone = evidence(false, &[]);
        let outcome =
            ledger.apply_topology_ack(parent(&ledger), &gone, TopologyVerdict::Reconciled, |_| {
                true
            });
        assert_eq!(outcome.absent, vec![folder("x")]);
        assert!(ledger.rebaseline_repaired().is_empty());
        ledger.activate_topology_evidence(&evidence(false, &["x"]));
        assert!(child(&ledger, &folder("x")).is_some());
    }

    /// A reset reopens a repaired child and keeps its binding; an ack for
    /// a superseded parent settles nothing.
    #[test]
    fn a_reset_reopens_a_repaired_child_and_old_parents_settle_nothing() {
        let mut ledger = DebtLedger::new();
        ledger.rebaseline_after_account_clear(RebaselineReason::SchemaReset);
        let evidence = evidence(true, &["inbox"]);
        ledger.activate_topology_evidence(&evidence);
        let inbox = child(&ledger, &folder("inbox")).expect("inbox child");
        assert!(ledger.settle_scope_rebaseline(inbox));
        ledger.put_rebaseline_demand(RebaselineDemand::new(
            RebaselineTarget::Scope(folder("inbox")),
            RebaselineReason::RestartScope,
        ));
        assert!(ledger.rebaseline_repaired().is_empty());
        let reopened = ledger
            .rebaseline_demands()
            .iter()
            .find(|demand| demand.target == RebaselineTarget::Scope(folder("inbox")))
            .expect("reopened child");
        assert_eq!(reopened.namespace, Some(ns("primary", "me")));
        let old = parent(&ledger);
        ledger.rebaseline_after_account_clear(RebaselineReason::SchemaReset);
        // The replacement parent owes its own child for the inbox. An ack for
        // the superseded parent, on evidence that lists no inbox, must not
        // resolve it as absent.
        ledger.activate_topology_evidence(&evidence);
        let gone = self::evidence(true, &[]);
        let outcome = ledger.apply_topology_ack(old, &gone, TopologyVerdict::Reconciled, |_| true);
        assert_eq!(outcome, TopologyAckOutcome::default());
        assert!(ledger.account_demand().is_some());
        assert!(child(&ledger, &folder("inbox")).is_some());
    }
}

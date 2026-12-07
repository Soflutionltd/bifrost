//! Consumer baseline reconciliation and live catch-up evidence.

use tokio::time::Instant;

use crate::{
    CursorScope, FolderId, IdentityGeneration, ObjectType, PrincipalId, SkippedScope, TimeWindow,
};

/// Provider proof that a successful live continuation covered changes through
/// a lower bound in the engine's monotonic clock, according to the provider's
/// reconciliation model. A snapshot-diff provider certifies the differences
/// it can observe between its cursor baseline and its new observations.
/// Intermediate states fetched outside the continuation can escape that
/// comparison, and the frontier does not attest to consumer application.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveFrontier {
    covered_through: Instant,
}

impl LiveFrontier {
    /// Certify a conservative instant at or before the provider boundary that
    /// the completed continuation demonstrably covers. Use an instant captured
    /// before observing that boundary. A local poll start, response arrival,
    /// partial continuation, or cached result by itself proves no frontier.
    #[must_use]
    pub fn new(covered_through: Instant) -> Self {
        Self { covered_through }
    }

    #[must_use]
    pub fn covered_through(self) -> Instant {
        self.covered_through
    }
}

/// Predicate over the consumer's stored objects or membership edges, within
/// the engine account that published the marker.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RebaselineDomain {
    /// All objects of a type on a single-namespace account.
    AccountType {
        ty: ObjectType,
        /// The inventory also enumerates authoritative memberships for each
        /// surviving object, such as the labels on a Gmail message.
        authoritative_memberships: bool,
    },
    /// Every edge held under the JMAP scope key. For a primary type key,
    /// this includes objects from an earlier native primary account.
    /// For a foreign account scope, the key already names the account.
    /// `account` identifies the native account the enumeration ran on.
    JmapAccountType {
        account: PrincipalId,
        ty: ObjectType,
        /// The inventory also enumerates the authoritative memberships of
        /// each surviving object in this domain.
        authoritative_memberships: bool,
    },
    /// Every edge of one selectable IMAP folder. Entries are identities under
    /// the installed UIDVALIDITY `generation`, so an edge the consumer holds
    /// under any other generation is unseen by construction and is deleted at
    /// a complete End: a recreated mailbox's old objects need no separate
    /// retirement step.
    ImapFolder {
        folder: FolderId,
        generation: IdentityGeneration,
    },
    /// Edges in a provider folder or DAV collection of the named type.
    Folder { folder: FolderId, ty: ObjectType },
    /// Event edges in one Graph calendar and the installed calendarView's
    /// original time window, using its calendarView membership semantics.
    GraphCalendarView {
        folder: FolderId,
        window: TimeWindow,
    },
}

/// A provider-defined class of namespaces, such as Graph shared mailboxes,
/// IMAP other-users namespaces, JMAP shared accounts or a composed DAV lane.
/// Discovery states per family whether its namespace membership is
/// authoritative.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NamespaceFamily(pub String);

/// Stable identity of one discovery namespace, minted by the provider during
/// discovery while it holds the open-time state that classifies a scope (an
/// IMAP NAMESPACE prefix and delimiter, a Graph mailbox owner, a JMAP
/// account id, a DAV lane). Equality only. It is stable for the same
/// namespace across opens, restarts and account clears, so a consumer can
/// persist the binding of each scope it holds and never reclassify a
/// historical scope.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NamespaceId {
    pub family: NamespaceFamily,
    pub key: String,
}

/// Whether one namespace's enumeration was complete in this discovery.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum NamespaceDisposition {
    /// Enumerated in full, including when it holds no scope: a key bound to
    /// this namespace and listed nowhere in the evidence is absent.
    Complete,
    /// Present but not enumerated (a permission failure on a shared owner, a
    /// failed share probe, a configured DAV lane whose open failed). Absence
    /// from it proves nothing.
    Incomplete(Vec<SkippedScope>),
}

/// Discovery evidence for one namespace.
#[derive(Debug, Clone)]
pub struct RebaselineNamespace {
    pub namespace: NamespaceId,
    pub discovered: Vec<CursorScope>,
    pub disposition: NamespaceDisposition,
}

/// One part of a topology discovery. Namespace entries carry scopes in the
/// provider's establishment order.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum TopologyDiscovery {
    Namespace(RebaselineNamespace),
    /// A legacy scope listing carries no namespace authority.
    Unclassified(CursorScope),
    /// The provider's explicit declaration of family coverage.
    Families {
        authoritative: Vec<NamespaceFamily>,
        complete: bool,
    },
}

/// What one discovery certifies about a scope key the consumer holds under
/// a recorded namespace binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ScopePresence {
    /// Listed under some namespace of the evidence. A present key keeps its
    /// projection; its binding moves to the namespace that lists it.
    Present,
    /// Listed nowhere, and its recorded namespace is listed complete or is
    /// omitted from an authoritative family.
    Absent,
    /// Nothing in the evidence settles it: keep the projection.
    Unknown,
}

/// One discovery's positive evidence: per-namespace dispositions and the
/// families whose namespace membership is authoritative. Nothing here is
/// inferred from stream exhaustion or from comparing scope lists.
#[derive(Debug, Clone, Default)]
pub struct TopologyEvidence {
    pub namespaces: Vec<RebaselineNamespace>,
    /// Families listed in full: a namespace of one of these families that is
    /// omitted from `namespaces` is authoritatively empty.
    pub authoritative_families: Vec<NamespaceFamily>,
    /// Every family the provider could hold for this account is in
    /// `authoritative_families`; no undiscovered family can hide a namespace.
    pub families_complete: bool,
}

impl TopologyEvidence {
    /// The one absence rule both the consumer and the engine apply.
    #[must_use]
    pub fn presence(&self, scope: &CursorScope, recorded: &NamespaceId) -> ScopePresence {
        if self
            .namespaces
            .iter()
            .any(|namespace| namespace.discovered.contains(scope))
        {
            return ScopePresence::Present;
        }
        match self
            .namespaces
            .iter()
            .find(|namespace| &namespace.namespace == recorded)
        {
            Some(namespace) => match namespace.disposition {
                NamespaceDisposition::Complete => ScopePresence::Absent,
                NamespaceDisposition::Incomplete(_) => ScopePresence::Unknown,
            },
            None if self.authoritative_families.contains(&recorded.family) => ScopePresence::Absent,
            None => ScopePresence::Unknown,
        }
    }

    /// The namespace a discovered scope is bound to in this evidence.
    #[must_use]
    pub fn binding(&self, scope: &CursorScope) -> Option<&NamespaceId> {
        self.namespaces
            .iter()
            .find(|namespace| namespace.discovered.contains(scope))
            .map(|namespace| &namespace.namespace)
    }

    /// Every discovered scope with its binding.
    pub fn scopes(&self) -> impl Iterator<Item = (&CursorScope, &NamespaceId)> {
        self.namespaces.iter().flat_map(|namespace| {
            namespace
                .discovered
                .iter()
                .map(move |scope| (scope, &namespace.namespace))
        })
    }

    /// The discovery obligation: every namespace complete and every family
    /// authoritative, so no discovery gap can hide a scope.
    #[must_use]
    pub fn discovery_complete(&self) -> bool {
        self.families_complete
            && self
                .namespaces
                .iter()
                .all(|namespace| matches!(namespace.disposition, NamespaceDisposition::Complete))
            && self.namespaces.iter().all(|namespace| {
                self.authoritative_families
                    .contains(&namespace.namespace.family)
            })
    }
}

/// The consumer's answer when it commits a destructive Topology marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TopologyVerdict {
    /// Every removal the evidence authorizes is committed and the consumer
    /// holds no scope whose presence the evidence leaves `Unknown`.
    Reconciled,
    /// The authorized removals are committed, but some held scope is
    /// `Unknown` (or has no recorded binding).
    Unresolved,
}

/// Engine-issued markers for a reconciliation attempt. Demand and attempt
/// identities carry UUID bytes in canonical order.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Rebaseline {
    Begin {
        demand: [u8; 16],
        attempt: [u8; 16],
        domain: RebaselineDomain,
    },
    /// Leads every batch of the attempt's own enumeration, delivered only to
    /// the receivers that took its Begin. The batch's entries and removals
    /// are STAGED under the attempt, not applied: a complete End applies
    /// them; an incomplete End, a cutover's Topology marker or a restart
    /// discards them, so an abandoned attempt materializes nothing. Only a
    /// Topology marker of ANOTHER `discovery` abandons a stage; a reissue of
    /// the same discovery leaves it open.
    Entries { demand: [u8; 16], attempt: [u8; 16] },
    /// Closes the attempt. Delivered only to receivers that took its Begin.
    /// A complete End carries the rebased change checkpoint and an
    /// acknowledgement token (`MultiplexerEvent::ack_token`): apply the
    /// stage, delete the domain's edges it does not hold, commit with the
    /// checkpoint, then acknowledge. An incomplete one carries neither and
    /// discards the stage. A committed cutover's Topology marker abandons
    /// every attempt still open, as if an incomplete End had arrived.
    End {
        demand: [u8; 16],
        attempt: [u8; 16],
        /// Only a complete End authorizes the sweep and can settle a demand.
        complete: bool,
    },
    /// Scope-to-namespace bindings, published in-band before any data of
    /// the attach or cutover it describes. With a `demand`, it is a
    /// destructive disposition the consumer commits at its stream position
    /// and acknowledges with a `TopologyVerdict`. Without one, it is a
    /// provenance snapshot (a receiver's bootstrap): bindings only, no
    /// removal authority.
    ///
    /// Two identities. `discovery` names the committed discovery and changes
    /// only at an attach or a cutover: a marker whose `discovery` differs
    /// from the one a staged attempt began under abandons that stage, as an
    /// incomplete End would. `issuance` names this copy of the marker and
    /// is re-minted on every reissue of the same discovery (a holder
    /// departed, the demand changed, a transition aborted): an
    /// acknowledgement for any issuance but the current one settles
    /// nothing, and a reissue does not touch an open stage. Compare
    /// discovery ids only along one receiver's stream, in stream order.
    Topology {
        demand: Option<[u8; 16]>,
        discovery: [u8; 16],
        issuance: [u8; 16],
        topology: TopologyEvidence,
    },
}

#[cfg(test)]
mod tests {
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

    fn denied() -> SkippedScope {
        SkippedScope {
            scope: crate::ErrorScope::Account,
            error: crate::AccountError::unsupported(
                crate::AccountOperation::DiscoverCursorScopes,
                crate::Protocol::Graph,
            ),
        }
    }

    /// The acceptance case: X is absent from a complete namespace and is
    /// removable; Y is absent because its namespace failed and stays unknown.
    #[test]
    fn complete_namespace_certifies_absence_and_failed_one_does_not() {
        let primary = ns("graph-primary", "me");
        let shared = ns("graph-shared", "team@contoso.com");
        let evidence = TopologyEvidence {
            namespaces: vec![
                RebaselineNamespace {
                    namespace: primary.clone(),
                    discovered: vec![folder("inbox")],
                    disposition: NamespaceDisposition::Complete,
                },
                RebaselineNamespace {
                    namespace: shared.clone(),
                    discovered: Vec::new(),
                    disposition: NamespaceDisposition::Incomplete(vec![denied()]),
                },
            ],
            authoritative_families: vec![
                NamespaceFamily("graph-primary".into()),
                NamespaceFamily("graph-shared".into()),
            ],
            families_complete: true,
        };
        assert_eq!(
            evidence.presence(&folder("x"), &primary),
            ScopePresence::Absent
        );
        assert_eq!(
            evidence.presence(&folder("y"), &shared),
            ScopePresence::Unknown
        );
        assert_eq!(
            evidence.presence(&folder("inbox"), &shared),
            ScopePresence::Present
        );
        assert!(!evidence.discovery_complete());
    }

    /// A namespace omitted entirely is empty only under an authoritative
    /// family; elsewhere its scopes stay unknown.
    #[test]
    fn omitted_namespace_is_absent_only_under_an_authoritative_family() {
        let evidence = TopologyEvidence {
            namespaces: Vec::new(),
            authoritative_families: vec![NamespaceFamily("jmap-share".into())],
            families_complete: false,
        };
        assert_eq!(
            evidence.presence(&folder("a"), &ns("jmap-share", "u1")),
            ScopePresence::Absent
        );
        assert_eq!(
            evidence.presence(&folder("b"), &ns("imap-other", "Shared/")),
            ScopePresence::Unknown
        );
        assert!(!evidence.discovery_complete());
    }
}

//! Discovery authority for the IMAP namespace and composed DAV lanes.

use bifrost_types::{
    Account, AccountError, AccountOperation, AccountStream, CursorScope, ErrorScope,
    NamespaceDisposition, NamespaceFamily, NamespaceId, PageBoundary, Protocol,
    RebaselineNamespace, SkippedScope, SyncEvent, TopologyDiscovery, Warning,
};
use futures::StreamExt as _;

use super::folder_registry::{FolderEntry, NamespaceKnowledge, NamespaceRoot};
use super::{DavScopeOwner, ImapAccount, batch, folder_scope};

const PERSONAL: &str = "imap-personal";
const OTHER: &str = "imap-other";
const SHARED: &str = "imap-shared";

fn namespace(family: &str, key: String) -> NamespaceId {
    NamespaceId {
        family: NamespaceFamily(family.into()),
        key,
    }
}

fn namespace_id(family: &str, root: &NamespaceRoot) -> NamespaceId {
    // Prefix and delimiter are separate values. NIL is distinct from every
    // delimiter, and prefixes can themselves contain the delimiter.
    namespace(
        family,
        format!(
            "{}:{}",
            root.delimiter
                .map_or(0, |delimiter| u32::from(delimiter) + 1),
            root.prefix
        ),
    )
}

fn foreign_family(other_user: bool) -> &'static str {
    if other_user { OTHER } else { SHARED }
}

fn evidence(
    namespace: NamespaceId,
    skips: Vec<SkippedScope>,
    enumerated: bool,
) -> RebaselineNamespace {
    RebaselineNamespace {
        namespace,
        discovered: Vec::new(),
        disposition: if enumerated && skips.is_empty() {
            NamespaceDisposition::Complete
        } else {
            NamespaceDisposition::Incomplete(skips)
        },
    }
}

fn unavailable(scope: ErrorScope) -> SkippedScope {
    SkippedScope {
        scope,
        error: AccountError::unsupported(AccountOperation::DiscoverCursorScopes, Protocol::Imap),
    }
}

pub(super) fn discover(account: ImapAccount) -> AccountStream<SyncEvent<TopologyDiscovery>> {
    Box::pin(async_stream::stream! {
        if let Err(error) = super::containers::reconcile_if_stale(
            &account,
            AccountOperation::DiscoverCursorScopes,
        ).await {
            yield SyncEvent::Terminated(error);
            return;
        }
        let mut namespaces = mail_namespaces(&account);
        let mut authoritative = Vec::new();
        for (owner, delegate, family, scope) in [
            (
                DavScopeOwner::Contacts,
                account.contacts.as_deref(),
                "carddav",
                ErrorScope::ContactCollection,
            ),
            (
                DavScopeOwner::Calendars,
                account.calendars.as_deref(),
                "caldav",
                ErrorScope::CalendarCollection,
            ),
        ] {
            // Each configured DAV leg is a single known lane even when its
            // factory could not open it. Keep its historical scopes unresolved.
            authoritative.push(NamespaceFamily(family.into()));
            let (lane, warnings) = dav_namespace(&account, delegate, owner, family, scope).await;
            namespaces.extend(lane);
            for warning in warnings {
                yield SyncEvent::Warning(warning);
            }
        }
        let mut items: Vec<_> = namespaces.into_iter().map(TopologyDiscovery::Namespace).collect();
        items.push(TopologyDiscovery::Families {
            authoritative,
            // NAMESPACE can expose only a subset of the available namespaces.
            complete: false,
        });
        yield batch(items, PageBoundary::Final, None, 0);
        yield SyncEvent::Done(None);
    })
}

fn mail_namespaces(account: &ImapAccount) -> Vec<RebaselineNamespace> {
    let knowledge = account.folders.namespaces();
    let mut namespaces = Vec::new();
    let namespace_errors: Vec<_> = account
        .discovery_skips
        .iter()
        .filter(|skip| skip.scope == ErrorScope::Account)
        .cloned()
        .collect();
    let default_listing =
        matches!(knowledge, NamespaceKnowledge::Unknown) && namespace_errors.is_empty();
    let fallback_key = if default_listing {
        "default"
    } else {
        "unresolved"
    };
    let fallback = namespace("imap-list", fallback_key.into());
    match knowledge {
        NamespaceKnowledge::Known { personal, foreign } => {
            for root in personal {
                namespaces.push(evidence(namespace_id(PERSONAL, root), Vec::new(), true));
            }
            for ns in foreign {
                let root = &ns.root;
                let mut skips: Vec<_> = account
                    .discovery_skips
                    .iter()
                    .chain(&account.topology_probe_skips)
                    .filter(|skip| match &skip.scope {
                        ErrorScope::Namespace { prefix } => *prefix == root.prefix,
                        ErrorScope::Cursor(CursorScope::Folder(folder)) => {
                            super::MailboxName::from_account_id(&folder.0)
                                .ok()
                                .and_then(|name| knowledge.foreign_root(name.as_str()))
                                .is_some_and(|owner| {
                                    owner.other_user == ns.other_user && owner.root == ns.root
                                })
                        }
                        _ => false,
                    })
                    .cloned()
                    .collect();
                let enumerated = !root.prefix.is_empty();
                if !enumerated {
                    skips.push(unavailable(ErrorScope::Namespace {
                        prefix: root.prefix.clone(),
                    }));
                }
                namespaces.push(evidence(
                    namespace_id(foreign_family(ns.other_user), root),
                    skips,
                    enumerated,
                ));
            }
            // The ordinary LIST can echo paths outside all advertised roots.
            // Those folders still sync, but their absence is not certified.
            namespaces.push(evidence(fallback.clone(), Vec::new(), false));
        }
        NamespaceKnowledge::Unknown => {
            // The ordinary LIST is still useful when NAMESPACE is unsupported.
            // It provides evidence for the fallback listing only, and cannot
            // establish that any previously named namespace disappeared.
            namespaces.push(evidence(
                fallback.clone(),
                namespace_errors,
                default_listing,
            ));
        }
    }

    let mut seen = std::collections::HashSet::new();
    namespaces.retain(|ns| seen.insert(ns.namespace.clone()));
    let mut inbox_index = None;
    for (index, entry) in super::scopes::ordered_folders(account).iter().enumerate() {
        let namespace = folder_namespace(knowledge, entry).unwrap_or_else(|| fallback.clone());
        let position = namespaces
            .iter()
            .position(|ns| ns.namespace == namespace)
            .expect("the open-time namespace is retained for every listed folder");
        namespaces[position]
            .discovered
            .push(folder_scope(&entry.name));
        if index == 0 {
            inbox_index = Some(position);
        }
    }
    if let Some(index) = inbox_index {
        // Keep the first folder's namespace first for cold establishment.
        namespaces[..=index].rotate_right(1);
    }
    namespaces.retain(|ns| {
        ns.namespace != fallback
            || !ns.discovered.is_empty()
            || matches!(knowledge, NamespaceKnowledge::Unknown)
    });
    namespaces
}

fn folder_namespace(knowledge: &NamespaceKnowledge, entry: &FolderEntry) -> Option<NamespaceId> {
    let name = entry.name.as_str();
    if let Some(ns) = knowledge.foreign_root(name) {
        return Some(namespace_id(foreign_family(ns.other_user), &ns.root));
    }
    if let Some(root) = knowledge.personal_root(name) {
        return Some(namespace_id(PERSONAL, root));
    }
    let NamespaceKnowledge::Known { foreign, .. } = knowledge else {
        return None;
    };
    if name.eq_ignore_ascii_case("INBOX") {
        return None;
    }
    // An empty prefix cannot supply a shared owner or be enumerated separately.
    // A positively listed mailbox can still carry its unambiguous namespace.
    let delimiter = entry.listing().delimiter;
    let mut matching = foreign
        .iter()
        .filter(|ns| ns.root.prefix.is_empty() && ns.root.delimiter == delimiter);
    let first = matching.next()?;
    matching
        .all(|ns| ns.other_user == first.other_user)
        .then(|| namespace_id(foreign_family(first.other_user), &first.root))
}

async fn dav_namespace(
    account: &ImapAccount,
    delegate: Option<&dyn Account>,
    owner: DavScopeOwner,
    family: &str,
    scope: ErrorScope,
) -> (Option<RebaselineNamespace>, Vec<Warning>) {
    let skips: Vec<_> = account
        .discovery_skips
        .iter()
        .filter(|skip| skip.scope == scope)
        .cloned()
        .collect();
    let mut lane = evidence(namespace(family, "configured".into()), Vec::new(), false);
    let Some(delegate) = delegate else {
        return (
            (!skips.is_empty()).then(|| evidence(lane.namespace, skips, false)),
            Vec::new(),
        );
    };

    let mut stream = delegate.discover_topology();
    let mut warnings = Vec::new();
    let mut complete = false;
    let mut done = false;
    let mut gaps = skips;
    while let Some(event) = stream.next().await {
        match event {
            SyncEvent::Batch(batch) => {
                for item in batch.items {
                    match item {
                        TopologyDiscovery::Namespace(ns) if ns.namespace == lane.namespace => {
                            lane.discovered.extend(ns.discovered);
                            complete = matches!(&ns.disposition, NamespaceDisposition::Complete);
                            if let NamespaceDisposition::Incomplete(skips) = ns.disposition {
                                gaps.extend(skips);
                            }
                        }
                        TopologyDiscovery::Unclassified(scope) => {
                            lane.discovered.push(scope);
                            gaps.push(unavailable(ErrorScope::Account));
                        }
                        _ => {}
                    }
                }
            }
            SyncEvent::Done(_) => {
                done = true;
                break;
            }
            SyncEvent::Warning(warning) => warnings.push(warning),
            SyncEvent::Terminated(error) => {
                warnings.push(Warning::skipped(None, error.clone()));
                gaps.push(SkippedScope {
                    scope: scope.clone(),
                    error,
                });
                break;
            }
            _ => {}
        }
    }
    lane.discovered.retain(|scope| match scope {
        CursorScope::Folder(folder) => account.dav_scopes.owner(folder) == Some(owner),
        _ => true,
    });
    lane.disposition = evidence(lane.namespace.clone(), gaps, done && complete).disposition;
    (Some(lane), warnings)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bifrost_types::{FolderId, ScopePresence, TopologyEvidence};

    use super::*;
    use crate::account::folder_registry::FolderRegistry;
    use crate::account::test_support::{scripted_account_config, scripted_account_parts};
    use crate::connection::test_support::{
        driver_pair, preauth_greeting, read_line, respond, tag_of,
    };
    use crate::types::{MailboxInfo, MailboxName};

    fn folder(name: &str) -> CursorScope {
        CursorScope::Folder(FolderId(name.into()))
    }

    fn listed(name: &str) -> MailboxInfo {
        MailboxInfo {
            name: MailboxName::new(name).unwrap(),
            delimiter: Some('/'),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn topology_preserves_open_time_namespace_authority_and_dav_gap() {
        let (conn, mut peer) = driver_pair(&preauth_greeting("IMAP4rev1 NAMESPACE ACL")).await;
        let script = tokio::spawn(async move {
            let command = read_line(&mut peer).await;
            assert!(command.contains("NAMESPACE"), "{command}");
            respond(
                &mut peer,
                &format!(
                    "* NAMESPACE ((\"INBOX.\" \".\")) ((\"Other/\" \"/\")) \
                     ((\"Denied/\" \"/\")(\"Empty/\" \"/\")(\"Echo/\" \"/\")(\"\" NIL))\r\n{} OK done\r\n",
                    tag_of(&command),
                ),
            )
            .await;
            let command = read_line(&mut peer).await;
            assert!(command.contains("Other/*"), "{command}");
            respond(
                &mut peer,
                &format!(
                    "* LIST () \"/\" Other/Team\r\n{} OK done\r\n",
                    tag_of(&command)
                ),
            )
            .await;
            let command = read_line(&mut peer).await;
            assert!(command.contains("MYRIGHTS"), "{command}");
            respond(
                &mut peer,
                &format!("{} NO unavailable\r\n", tag_of(&command)),
            )
            .await;
            let command = read_line(&mut peer).await;
            assert!(command.contains("Denied/*"), "{command}");
            respond(&mut peer, &format!("{} NO denied\r\n", tag_of(&command))).await;
            let command = read_line(&mut peer).await;
            assert!(command.contains("Empty/*"), "{command}");
            respond(&mut peer, &format!("{} OK done\r\n", tag_of(&command))).await;
            let command = read_line(&mut peer).await;
            assert!(command.contains("Echo/*"), "{command}");
            respond(
                &mut peer,
                &format!(
                    "* LIST (\\Noselect) \"/\" Ignored\r\n{} OK done\r\n",
                    tag_of(&command)
                ),
            )
            .await;
            peer
        });

        let shared = super::super::factory::discover_shared_folders(
            &conn,
            &scripted_account_config(1),
            &conn.server_profile(),
        )
        .await;
        let mut parts = scripted_account_parts(conn, 1);
        parts.folders = Arc::new(FolderRegistry::from_discovery(
            vec![
                listed("INBOX"),
                listed("INBOX.Archive"),
                MailboxInfo {
                    delimiter: None,
                    ..listed("Public")
                },
            ],
            shared.entries,
            shared.namespaces,
        ));
        parts.discovery_skips = shared.skipped_scopes;
        parts
            .discovery_skips
            .push(unavailable(ErrorScope::ContactCollection));
        parts.topology_probe_skips = shared.probe_skips;
        let account = ImapAccount::new(parts);
        let events = account.discover_topology().collect::<Vec<_>>().await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("unexpected topology {events:?}");
        };
        let mut topology = TopologyEvidence::default();
        for item in &batch.items {
            match item {
                TopologyDiscovery::Namespace(ns) => topology.namespaces.push(ns.clone()),
                TopologyDiscovery::Families {
                    authoritative,
                    complete,
                } => {
                    topology.authoritative_families.clone_from(authoritative);
                    topology.families_complete = *complete;
                }
                _ => panic!("unexpected topology item {item:?}"),
            }
        }

        let personal = namespace_id(
            PERSONAL,
            &NamespaceRoot {
                prefix: "INBOX.".into(),
                delimiter: Some('.'),
            },
        );
        let foreign = |family, prefix: &str, delimiter| {
            namespace_id(
                family,
                &NamespaceRoot {
                    prefix: prefix.into(),
                    delimiter,
                },
            )
        };
        assert_eq!(topology.namespaces[0].discovered[0], folder("INBOX"));
        assert_eq!(topology.binding(&folder("INBOX")), Some(&personal));
        assert_eq!(topology.binding(&folder("INBOX.Archive")), Some(&personal));
        assert_eq!(
            topology.binding(&folder("Public")),
            Some(&foreign(SHARED, "", None))
        );
        let other = foreign(OTHER, "Other/", Some('/'));
        assert_eq!(topology.binding(&folder("Other/Team")), Some(&other));
        for (namespace, presence) in [
            (personal, ScopePresence::Absent),
            (other, ScopePresence::Unknown),
            (
                foreign(SHARED, "Denied/", Some('/')),
                ScopePresence::Unknown,
            ),
            (foreign(SHARED, "Empty/", Some('/')), ScopePresence::Absent),
            (foreign(SHARED, "Empty/", None), ScopePresence::Unknown),
            (foreign(SHARED, "Echo/", Some('/')), ScopePresence::Unknown),
            (foreign(SHARED, "", None), ScopePresence::Unknown),
            (
                namespace("carddav", "configured".into()),
                ScopePresence::Unknown,
            ),
            (
                namespace("caldav", "configured".into()),
                ScopePresence::Absent,
            ),
        ] {
            assert_eq!(
                topology.presence(&folder("historical"), &namespace),
                presence,
                "{namespace:?}"
            );
        }
        assert_eq!(topology.namespaces.len(), 7);
        for (namespace, scope) in [
            (
                foreign(OTHER, "Other/", Some('/')),
                ErrorScope::Cursor(folder("Other/Team")),
            ),
            (
                foreign(SHARED, "Denied/", Some('/')),
                ErrorScope::Namespace {
                    prefix: "Denied/".into(),
                },
            ),
        ] {
            assert!(
                topology
                    .namespaces
                    .iter()
                    .any(|ns| ns.namespace == namespace
                        && matches!(&ns.disposition, NamespaceDisposition::Incomplete(skips)
                    if skips.iter().any(|skip| skip.scope == scope)))
            );
        }
        assert!(!topology.families_complete);
        assert!(
            !topology
                .authoritative_families
                .contains(&NamespaceFamily(OTHER.into()))
        );
        let _peer = script.await.unwrap();
    }
}

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use bifrost_types::{
    AccessErrorKind, AccountError, AccountErrorKind, AccountOperation, Batch, Checkpoint,
    CursorScope, FolderId, MembershipScope, ObjectType, PageBoundary, ScopeLifecycle, SyncEvent,
    Warning,
};

use super::GraphAccount;
use super::foreign::{encode_foreign, owner_tag, parse_folder};
use super::graph_error::{GraphErrorContext, into_account_error};

#[derive(Debug, Default, Clone)]
pub(crate) struct CursorIndex {
    scopes: Vec<CursorScope>,
}

impl CursorIndex {
    pub(crate) fn replace(&mut self, scopes: Vec<CursorScope>) {
        self.scopes = scopes;
    }

    pub(crate) fn scopes(&self) -> Vec<CursorScope> {
        self.scopes.clone()
    }
}

#[derive(Debug, Default, Clone)]
pub(crate) struct FolderTree {
    parents: HashMap<String, Option<String>>,
}

impl FolderTree {
    pub(crate) fn replace_mail_folders<I>(&mut self, folders: I)
    where
        I: IntoIterator<Item = (String, Option<String>)>,
    {
        self.parents.clear();
        for (id, parent) in folders {
            self.parents.insert(id, parent);
        }
    }
}

pub(crate) async fn discover_cursor_scope_events(
    account: GraphAccount,
) -> Vec<SyncEvent<CursorScope>> {
    // Discovery walks the folder tree with an unbounded number of
    // requests - one per mailbox plus recursive child pages - all of
    // which land in this single Final batch.
    let (metered, tally) = account.metered();
    match discover_cursor_scopes_inner(&metered).await {
        Ok((scopes, warnings)) => {
            account.cursor_index.write().await.replace(scopes.clone());
            let mut events: Vec<SyncEvent<CursorScope>> =
                warnings.into_iter().map(SyncEvent::Warning).collect();
            events.push(batch(scopes, Some(PageBoundary::Final), tally.take()));
            events.push(SyncEvent::Done(None));
            events
        }
        Err(error) => vec![SyncEvent::Terminated(error), SyncEvent::Done(None)],
    }
}

pub(crate) async fn discover_membership_events(
    account: GraphAccount,
) -> Vec<SyncEvent<MembershipScope>> {
    let (metered, tally) = account.metered();
    match discover_memberships_inner(&metered).await {
        Ok(memberships) => vec![
            batch(memberships, Some(PageBoundary::Final), tally.take()),
            SyncEvent::Done(None),
        ],
        Err(error) => vec![SyncEvent::Terminated(error), SyncEvent::Done(None)],
    }
}

pub(crate) fn scope_lifecycle_events() -> Vec<ScopeLifecycle> {
    // Graph does not expose a change-notification resource for
    // mail-folder lifecycle. The eventual polling loop belongs here;
    // until the engine wires its adaptive cadence into protocol
    // lifecycle streams, a quiet stream is the least surprising
    // behavior and discovery can be re-run on account reopen.
    Vec::new()
}

pub(crate) fn batch<T>(
    items: Vec<T>,
    page_boundary: Option<PageBoundary>,
    bytes_in: u64,
) -> SyncEvent<T> {
    SyncEvent::Batch(Batch {
        items,
        page_boundary: page_boundary.unwrap_or(PageBoundary::Page),
        server_latency: Duration::default(),
        bytes_in,
        checkpoint: None::<Checkpoint>,
    })
}

async fn discover_cursor_scopes_inner(
    account: &GraphAccount,
) -> Result<(Vec<CursorScope>, Vec<Warning>), AccountError> {
    // Primary mailbox: a list failure here is account-fatal (the whole
    // account cannot be discovered), so propagate it.
    //
    // `open` already walked this hierarchy to seed `folder_tree` and left
    // the listing in `open_folder_seed`. Consume it rather than repeating
    // the walk: the engine calls discovery moments after open, so the
    // second walk answered identically and re-seeded the tree with the
    // same data. The slot is one-shot, so a discovery re-run - the pass
    // that exists to notice folders created since open - lists for real.
    let seeded = account.open_folder_seed.write().await.take();
    let (mail_folders, from_seed) = match seeded {
        Some(folders) => (folders, true),
        None => {
            let folders = account
                .mailboxes
                .primary()
                .list_mail_folders_recursive()
                .await
                .map_err(|error| {
                    into_account_error(
                        error,
                        GraphErrorContext::graph(AccountOperation::DiscoverCursorScopes),
                    )
                })?;
            (folders, false)
        }
    };
    if !from_seed {
        account.folder_tree.write().await.replace_mail_folders(
            mail_folders
                .iter()
                .map(|folder| (folder.id.clone(), folder.parent_folder_id.clone())),
        );
    }

    // The order is the establishment preference the engine follows on cold
    // start (`Account::discover_cursor_scopes`): an Outlook user expects
    // Inbox to fill first, and the listing returns folders by display name.
    // Inbox's id is only known by asking; the answer reorders ids already
    // listed and nothing else, and a lookup that fails or stalls leaves the
    // listing order, since a ranking must never hold discovery up.
    let inbox = primary_inbox_id(account).await;
    let mut mail_folders = mail_folders;
    if let Some(inbox) = inbox
        && let Some(position) = mail_folders.iter().position(|folder| folder.id == inbox)
    {
        let folder = mail_folders.remove(position);
        mail_folders.insert(0, folder);
    }
    let mut scopes = Vec::new();
    for folder in mail_folders {
        scopes.push(CursorScope::FolderType {
            folder: FolderId(folder.id),
            ty: ObjectType::Email,
        });
    }

    // Foreign (shared/delegate) mailboxes: each is independent. A
    // per-mailbox permission denial means that shared mailbox is no
    // longer accessible - skip it with a scoped Warning rather than
    // failing the whole discovery (the primary and other shared
    // mailboxes still sync).
    let mut warnings = Vec::new();
    for (mailbox, client) in account.mailboxes.shared() {
        match client.list_mail_folders_recursive().await {
            Ok(folders) => {
                for folder in folders {
                    scopes.push(CursorScope::FolderType {
                        folder: encode_foreign(mailbox, &folder.id),
                        ty: ObjectType::Email,
                    });
                }
            }
            Err(error) => {
                let account_error = into_account_error(
                    error,
                    GraphErrorContext::graph(AccountOperation::DiscoverCursorScopes),
                );
                if matches!(
                    account_error.kind(),
                    AccountErrorKind::Authorization(AccessErrorKind::PermissionDenied)
                ) {
                    warnings.push(Warning::skipped(
                        Some(bifrost_types::ErrorScope::Owner {
                            id: bifrost_types::PrincipalId(mailbox.clone()),
                        }),
                        account_error,
                    ));
                } else {
                    return Err(account_error);
                }
            }
        }
    }

    // Primary calendars and contact books. An Outlook user expects calendars
    // and contacts to sync like mail, so each REST collection becomes a
    // typed scope the engine drives through the calendarView and contact
    // delta lanes. Only the primary mailbox: shared non-mail collections are
    // refused at admission (`GraphScope::parse`), and public calendars and
    // books are typed read-only doors, so the REST-only listers are used. A
    // token without Calendars.Read or Contacts.Read is a permanent state,
    // not an outage: that type is skipped with a warning and mail still
    // syncs, matching the shared-mailbox rule above. Any other listing
    // failure fails discovery like the primary mail listing does, because a
    // discovery that silently dropped every calendar would read as the
    // calendars being gone.
    //
    // `/calendars` also returns calendars other users shared into this
    // mailbox (`isSharedWithMe`). Their reads would work, but `/events`
    // notifications do not cover shared folders, so a scope for one would
    // be reported push-covered while its changes never arrive. They stay on
    // the typed calendar doors only.
    match super::calendar::primary_calendars(account).await {
        Ok(calendars) => scopes.extend(
            calendars
                .into_iter()
                .filter(|calendar| calendar.is_shared_with_me != Some(true))
                .map(|calendar| CursorScope::FolderType {
                    folder: FolderId(calendar.id),
                    ty: ObjectType::CalendarEvent,
                }),
        ),
        Err(error) => warnings.push(skip_if_denied(error)?),
    }
    match super::contacts::primary_address_books(account).await {
        Ok(books) => scopes.extend(books.into_iter().map(|book| CursorScope::FolderType {
            folder: FolderId(book.native_id),
            ty: ObjectType::Contact,
        })),
        Err(error) => warnings.push(skip_if_denied(error)?),
    }

    // Public folders (opt-in via `with_public_folders`): browse the
    // Exchange public-folder hierarchy, seed each readable folder's
    // content-mailbox routing, and surface it as a `CursorScope::Folder`
    // synced by the no-delta-token poll strategy. Per-folder failures
    // skip with a scoped warning - the primary/shared mailboxes already
    // discovered above are unaffected.
    // Discovery seeds the whole readable hierarchy either way; only the
    // allowlisted folders come back as scopes.
    if let Some(policy) = account.public_folders.policy() {
        let (pf_scopes, pf_warnings) =
            super::public_folder::discover_public_folder_scopes(account, policy).await;
        scopes.extend(pf_scopes);
        warnings.extend(pf_warnings);
    }

    Ok((scopes, warnings))
}

/// How long discovery waits for the primary Inbox's id before keeping the
/// listing order.
const INBOX_LOOKUP_BOUND: Duration = Duration::from_secs(5);

/// The primary mailbox's Inbox folder id, resolved through its well-known
/// name; `None` when the lookup fails or outlasts [`INBOX_LOOKUP_BOUND`].
async fn primary_inbox_id(account: &GraphAccount) -> Option<String> {
    let client = account.mailboxes.primary();
    let path = format!("{}/mailFolders/inbox?$select=id", client.api_path_prefix());
    let value = tokio::time::timeout(
        INBOX_LOOKUP_BOUND,
        client.get_json::<serde_json::Value>(crate::client::Resource::Outlook, &path),
    )
    .await
    .ok()?
    .ok()?;
    value
        .get("id")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

/// A collection listing's permission denial becomes a skip warning; anything
/// else stays discovery-fatal.
fn skip_if_denied(error: AccountError) -> Result<Warning, AccountError> {
    if matches!(
        error.kind(),
        AccountErrorKind::Authorization(AccessErrorKind::PermissionDenied)
    ) {
        Ok(Warning::skipped(None, error))
    } else {
        Err(error)
    }
}

async fn discover_memberships_inner(
    account: &GraphAccount,
) -> Result<Vec<MembershipScope>, AccountError> {
    let scopes = {
        let cached = account.cursor_index.read().await.scopes();
        if cached.is_empty() {
            discover_cursor_scopes_inner(account).await?.0
        } else {
            cached
        }
    };
    let mut seen_folders = HashSet::new();
    let mut seen_owners = HashSet::new();
    let mut memberships = Vec::new();
    for scope in scopes {
        match scope {
            CursorScope::FolderType { folder, .. } if seen_folders.insert(folder.clone()) => {
                // A foreign folder also contributes its owner tag (the
                // shared-mailbox identity), which the engine's covering
                // rule cannot infer from opaque folder identities.
                if let Some(foreign) = parse_folder(&folder).foreign()
                    && seen_owners.insert(foreign.mailbox.clone())
                {
                    memberships.push(owner_tag(&foreign.mailbox));
                }
                memberships.push(MembershipScope::Folder(folder));
            }
            // A public folder contributes its content-mailbox owner tag
            // (the same A5a pattern) plus its folder membership.
            CursorScope::Folder(folder) if seen_folders.insert(folder.clone()) => {
                if let Some(native) = super::foreign::valid_public_folder_native(&folder.0)
                    && let Some(routing) = account
                        .public_folders
                        .public_folder_routing(&bifrost_types::FolderId(native.to_string()))
                        .await
                {
                    memberships.push(MembershipScope::Owner(bifrost_types::PrincipalId(
                        routing.anchor_mailbox,
                    )));
                }
                memberships.push(MembershipScope::Folder(folder));
            }
            _ => {}
        }
    }
    Ok(memberships)
}

#[cfg(test)]
mod tests {
    use bifrost_types::{FolderId, PrincipalId};

    use super::super::PushMode;
    use super::*;
    use crate::client::GraphClient;

    /// `open` walks the folder hierarchy to seed `folder_tree`, and the
    /// engine calls cursor-scope discovery moments later. Discovery used to
    /// walk the same hierarchy again and re-seed the same tree with the same
    /// answer - one full recursive listing of pure duplicate traffic per
    /// attach. It now consumes the listing `open` left behind. The slot is
    /// one-shot: a re-run lists for real, because noticing folders created
    /// since open is exactly what a second discovery is for.
    #[tokio::test]
    async fn discovery_reuses_the_listing_open_seeded_and_lists_again_on_re_run() {
        let client = GraphClient::new("token");
        // Exactly ONE mail listing response is scripted, between the two
        // empty calendar and contact-folder listings each pass makes. A
        // discovery that walked the mail hierarchy while the seed is present
        // would issue a mailFolders request, which the URL check below sees.
        let empty = || {
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                serde_json::json!({ "value": [] }),
            )
        };
        // Each pass also asks for the Inbox's id to rank it first; a
        // not-found answer leaves the listing order.
        let no_inbox = || {
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::NOT_FOUND,
                serde_json::json!({ "error": { "code": "ErrorItemNotFound", "message": "none" } }),
            )
        };
        client.script_rest([
            no_inbox(),
            empty(),
            empty(),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                serde_json::json!({ "value": [{ "id": "relisted", "displayName": "Relisted" }] }),
            ),
            no_inbox(),
            empty(),
            empty(),
        ]);
        let account = GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions);
        *account.open_folder_seed.write().await = Some(vec![crate::types::GraphMailFolder {
            id: "seeded".to_string(),
            display_name: Some("Seeded".to_string()),
            child_folder_count: Some(0),
            parent_folder_id: None,
        }]);

        let (scopes, _) = discover_cursor_scopes_inner(&account)
            .await
            .expect("discovery succeeds from the seeded listing");

        let contacts = CursorScope::FolderType {
            folder: FolderId(crate::account::contacts::DEFAULT_CONTACTS_ID.to_string()),
            ty: ObjectType::Contact,
        };
        assert_eq!(
            scopes,
            vec![
                CursorScope::FolderType {
                    folder: FolderId("seeded".to_string()),
                    ty: ObjectType::Email,
                },
                contacts.clone(),
            ],
            "the first discovery answers from open's listing"
        );
        assert!(
            client
                .take_rest_requests()
                .iter()
                .all(|request| !request.url.contains("mailFolders")
                    || request.url.contains("mailFolders/inbox?")),
            "the first discovery must issue no mail folder listing of its own"
        );
        assert!(
            account.open_folder_seed.read().await.is_none(),
            "the seed is one-shot"
        );

        let (scopes, _) = discover_cursor_scopes_inner(&account)
            .await
            .expect("a re-run lists for real");

        assert_eq!(
            scopes,
            vec![
                CursorScope::FolderType {
                    folder: FolderId("relisted".to_string()),
                    ty: ObjectType::Email,
                },
                contacts,
            ],
            "a second discovery walks the hierarchy so new folders are noticed"
        );
        assert!(
            client
                .take_rest_requests()
                .iter()
                .any(|request| request.url.contains("mailFolders")),
            "the re-run issues the listing"
        );
    }

    fn seeded_account(client: &GraphClient) -> GraphAccount {
        GraphAccount::new_for_tests(client.clone(), PushMode::GraphSubscriptions)
    }

    async fn seed_inbox(account: &GraphAccount) {
        *account.open_folder_seed.write().await = Some(vec![crate::types::GraphMailFolder {
            id: "inbox".to_string(),
            display_name: Some("Inbox".to_string()),
            child_folder_count: Some(0),
            parent_folder_id: None,
        }]);
    }

    /// Calendars and contact books are discovered alongside mail, so the
    /// engine drives the calendarView and contact delta lanes. Contact books
    /// nested below the first level are reached through `childFolders`.
    #[tokio::test]
    async fn discovery_emits_calendar_and_nested_contact_scopes() {
        let client = GraphClient::new("token");
        let json =
            |value| crate::client::ScriptedRestResponse::json(reqwest::StatusCode::OK, value);
        client.script_rest([
            json(serde_json::json!({ "id": "inbox" })),
            json(serde_json::json!({ "value": [
                { "id": "cal-default", "name": "Calendar", "isDefaultCalendar": true },
                { "id": "cal-team", "name": "Team" },
                { "id": "cal-boss", "name": "Boss", "isSharedWithMe": true }
            ] })),
            json(
                serde_json::json!({ "value": [{ "id": "customers", "displayName": "Customers" }] }),
            ),
            json(serde_json::json!({ "value": [{ "id": "europe", "displayName": "Europe" }] })),
            json(serde_json::json!({ "value": [] })),
        ]);
        let account = seeded_account(&client);
        seed_inbox(&account).await;

        let (scopes, warnings) = discover_cursor_scopes_inner(&account)
            .await
            .expect("discovery succeeds");

        let typed = |id: &str, ty| CursorScope::FolderType {
            folder: FolderId(id.to_string()),
            ty,
        };
        assert_eq!(
            scopes,
            vec![
                typed("inbox", ObjectType::Email),
                typed("cal-default", ObjectType::CalendarEvent),
                typed("cal-team", ObjectType::CalendarEvent),
                typed(
                    crate::account::contacts::DEFAULT_CONTACTS_ID,
                    ObjectType::Contact
                ),
                typed("customers", ObjectType::Contact),
                typed("europe", ObjectType::Contact),
            ]
        );
        assert!(warnings.is_empty(), "{warnings:?}");
        let requests = client.take_rest_requests();
        assert!(
            requests.iter().any(|request| request
                .url
                .contains("/contactFolders/customers/childFolders")),
            "{requests:?}"
        );
    }

    /// Discovery order is the engine's establishment preference, and the
    /// listing comes back by display name: the primary Inbox, whatever its id
    /// or position, is moved to the head, and nothing else moves.
    #[tokio::test]
    async fn discovery_puts_the_primary_inbox_first() {
        let client = GraphClient::new("token");
        let json =
            |value| crate::client::ScriptedRestResponse::json(reqwest::StatusCode::OK, value);
        client.script_rest([
            json(serde_json::json!({ "id": "AAMkInbox" })),
            json(serde_json::json!({ "value": [] })),
            json(serde_json::json!({ "value": [] })),
        ]);
        let account = seeded_account(&client);
        let folder = |id: &str| crate::types::GraphMailFolder {
            id: id.to_string(),
            display_name: None,
            child_folder_count: Some(0),
            parent_folder_id: None,
        };
        *account.open_folder_seed.write().await = Some(vec![
            folder("AAMkArchive"),
            folder("AAMkDrafts"),
            folder("AAMkInbox"),
            folder("AAMkOutbox"),
        ]);

        let (scopes, _) = discover_cursor_scopes_inner(&account)
            .await
            .expect("discovery succeeds");

        let mail: Vec<String> = scopes
            .iter()
            .filter_map(|scope| match scope {
                CursorScope::FolderType {
                    folder,
                    ty: ObjectType::Email,
                } => Some(folder.0.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(
            mail,
            ["AAMkInbox", "AAMkArchive", "AAMkDrafts", "AAMkOutbox"],
            "Inbox leads; the rest keep the listing order"
        );
    }

    /// A token without calendar consent must not cost the account its mail:
    /// the denied type is skipped with a warning. A non-permission failure
    /// stays fatal, so a transient outage never reads as calendars removed.
    #[tokio::test]
    async fn a_denied_collection_listing_skips_while_other_failures_stay_fatal() {
        let client = GraphClient::new("token");
        let inbox = || {
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                serde_json::json!({ "id": "inbox" }),
            )
        };
        client.script_rest([
            inbox(),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::FORBIDDEN,
                serde_json::json!({ "error": { "code": "ErrorAccessDenied", "message": "denied" } }),
            ),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::OK,
                serde_json::json!({ "value": [] }),
            ),
        ]);
        let account = seeded_account(&client);
        seed_inbox(&account).await;
        let (scopes, warnings) = discover_cursor_scopes_inner(&account)
            .await
            .expect("a denied calendar listing is not discovery-fatal");
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(scopes.iter().all(|scope| !matches!(
            scope,
            CursorScope::FolderType {
                ty: ObjectType::CalendarEvent,
                ..
            }
        )));
        assert!(scopes.contains(&CursorScope::FolderType {
            folder: FolderId("inbox".to_string()),
            ty: ObjectType::Email,
        }));

        client.script_rest([
            inbox(),
            crate::client::ScriptedRestResponse::json(
                reqwest::StatusCode::BAD_REQUEST,
                serde_json::json!({ "error": { "code": "BadRequest", "message": "bad" } }),
            ),
        ]);
        seed_inbox(&account).await;
        assert!(discover_cursor_scopes_inner(&account).await.is_err());
    }

    /// Each foreign folder contributes an owner tag the engine's covering
    /// rule cannot derive from opaque folder identities. The tag is per owner:
    /// a shared mailbox with forty discovered folders must still contribute
    /// exactly one `Owner` membership. The seed below therefore carries TWO
    /// folders in one shared mailbox, so the dedup is actually exercised
    /// rather than being satisfied trivially by a single foreign folder,
    /// plus a folder in a second mailbox so the dedup is proven to be
    /// keyed on the owner rather than collapsing all owners into one.
    #[tokio::test]
    async fn discover_emits_one_owner_membership_per_shared_mailbox() {
        let account = GraphAccount::new_for_tests_with_shared(
            GraphClient::new("token"),
            PushMode::GraphSubscriptions,
            &[
                "shared@contoso.com".to_string(),
                "ops@contoso.com".to_string(),
            ],
        );
        // Seed the cursor index directly so the membership pass does not
        // hit the network.
        let folder_scope = |folder: FolderId| CursorScope::FolderType {
            folder,
            ty: ObjectType::Email,
        };
        account.cursor_index.write().await.replace(vec![
            folder_scope(FolderId("inbox".to_string())),
            folder_scope(encode_foreign("shared@contoso.com", "AAMk")),
            folder_scope(encode_foreign("shared@contoso.com", "AAMkSent")),
            folder_scope(encode_foreign("ops@contoso.com", "AAMkOps")),
        ]);

        let memberships = discover_memberships_inner(&account)
            .await
            .expect("membership discovery succeeds");

        // Every folder is present, foreign ones in their encoded form.
        for folder in [
            FolderId("inbox".to_string()),
            encode_foreign("shared@contoso.com", "AAMk"),
            encode_foreign("shared@contoso.com", "AAMkSent"),
            encode_foreign("ops@contoso.com", "AAMkOps"),
        ] {
            assert!(
                memberships.contains(&MembershipScope::Folder(folder.clone())),
                "missing folder {folder:?} in {memberships:?}"
            );
        }

        // One owner tag per shared mailbox - not one per foreign folder,
        // and not one collapsed tag for both mailboxes. The primary
        // mailbox's folder contributes no owner tag at all.
        let owners: Vec<&PrincipalId> = memberships
            .iter()
            .filter_map(|m| match m {
                MembershipScope::Owner(id) => Some(id),
                _ => None,
            })
            .collect();
        assert_eq!(owners.len(), 2, "{memberships:?}");
        assert!(owners.contains(&&PrincipalId("shared@contoso.com".to_string())));
        assert!(owners.contains(&&PrincipalId("ops@contoso.com".to_string())));
    }

    #[test]
    fn scope_batch_has_final_boundary() {
        let event = batch(
            vec![MembershipScope::Folder(FolderId("f1".to_string()))],
            Some(PageBoundary::Final),
            0,
        );
        assert!(matches!(
            event,
            SyncEvent::Batch(Batch {
                page_boundary: PageBoundary::Final,
                ..
            })
        ));
    }
}

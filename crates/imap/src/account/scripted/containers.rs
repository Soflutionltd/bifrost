use super::test_support::*;

/// A container mutation must complete with a single-permit pool.
///
/// `container_create` holds its pooled checkout across the post-mutation
/// `refresh_folders` re-LIST. If that refresh acquired a second permit,
/// this deadlocks forever at `pool_cap = 1` even though CREATE already
/// committed server-side. The timeout turns that regression into a fast
/// failure instead of a hung suite.
#[tokio::test]
async fn container_create_completes_under_a_single_permit_pool() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);

    let script = tokio::spawn(async move {
        let create = read_line(&mut server).await;
        assert!(create.contains("CREATE"), "expected CREATE, got {create}");
        respond(
            &mut server,
            &format!("{} OK CREATE done\r\n", tag_of(&create)),
        )
        .await;

        // The re-LIST must arrive on the same connection the CREATE used.
        let list = read_line(&mut server).await;
        assert!(list.contains("LIST"), "expected LIST, got {list}");
        respond(
            &mut server,
            &format!(
                "* LIST (\\HasNoChildren) \".\" INBOX\r\n\
                 * LIST (\\HasNoChildren) \".\" Archive\r\n\
                 {} OK LIST done\r\n",
                tag_of(&list)
            ),
        )
        .await;
        server
    });

    let created = tokio::time::timeout(
        Duration::from_secs(5),
        crate::account::containers::container_create(
            account.clone(),
            ContainerKind::Folder,
            "Archive".to_owned(),
            None,
            None,
        ),
    )
    .await
    .expect("container_create must not deadlock on the pool permit")
    .expect("scripted CREATE + LIST succeed");

    assert_eq!(created.id().expect("the id is the local name").0, "Archive");
    // The refresh landed: the re-LIST replaced the personal snapshot.
    assert!(account.folders.get(&created_name()).is_some());
    let _server = script.await.unwrap();
}

/// A tagged OK to CREATE is the result the user sees, even when the re-LIST
/// after it fails: the folder exists, and an error would invite a retry that
/// hits ALREADYEXISTS. The failed re-LIST leaves the registry stale, and the
/// next folder listing re-LISTs before it answers, so the new folder appears
/// without the edit being repeated.
#[tokio::test]
async fn container_create_succeeds_when_the_relist_fails_and_the_next_list_catches_up() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);

    let script = tokio::spawn(async move {
        let create = read_line(&mut server).await;
        assert!(create.contains("CREATE"), "expected CREATE, got {create}");
        respond(
            &mut server,
            &format!("{} OK CREATE done\r\n", tag_of(&create)),
        )
        .await;
        let list = read_line(&mut server).await;
        assert!(list.contains("LIST"), "expected LIST, got {list}");
        respond(
            &mut server,
            &format!("{} NO [UNAVAILABLE] try later\r\n", tag_of(&list)),
        )
        .await;

        // The lazy re-LIST behind the next folder listing.
        let list = read_line(&mut server).await;
        assert!(list.contains("LIST"), "expected LIST, got {list}");
        respond(
            &mut server,
            &format!(
                "* LIST (\\HasNoChildren) \".\" INBOX\r\n\
                 * LIST (\\HasNoChildren) \".\" Archive\r\n\
                 {} OK LIST done\r\n",
                tag_of(&list)
            ),
        )
        .await;
        server
    });

    let created = crate::account::containers::container_create(
        account.clone(),
        ContainerKind::Folder,
        "Archive".to_owned(),
        None,
        None,
    )
    .await
    .expect("a committed CREATE is a success even when the re-LIST fails");
    assert_eq!(created.id().expect("the id is the local name").0, "Archive");
    assert!(account.folders.personal_stale());
    assert!(account.folders.get(&created_name()).is_none());

    let listed = crate::account::containers::containers_list(account.clone())
        .await
        .expect("the lazy re-LIST succeeds");
    assert!(
        listed
            .containers
            .iter()
            .any(|container| container.id.0 == "Archive"),
        "the next listing shows the folder the failed re-LIST missed"
    );
    assert!(!account.folders.personal_stale());
    let _server = script.await.unwrap();
}

/// A caller that leaves once CREATE is on the wire does not lose the
/// re-LIST: the write and its refresh run on an account-owned task, so the
/// registry still learns of the folder the server created.
#[tokio::test]
async fn container_create_refreshes_after_its_caller_leaves() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);

    let door = tokio::spawn(crate::account::containers::container_create(
        account.clone(),
        ContainerKind::Folder,
        "Archive".to_owned(),
        None,
        None,
    ));
    let create = read_line(&mut server).await;
    assert!(create.contains("CREATE"), "expected CREATE, got {create}");
    door.abort();
    let _ = door.await;
    respond(
        &mut server,
        &format!("{} OK CREATE done\r\n", tag_of(&create)),
    )
    .await;
    let list = read_line(&mut server).await;
    assert!(list.contains("LIST"), "expected LIST, got {list}");
    respond(
        &mut server,
        &format!(
            "* LIST (\\HasNoChildren) \".\" INBOX\r\n\
             * LIST (\\HasNoChildren) \".\" Archive\r\n\
             {} OK LIST done\r\n",
            tag_of(&list)
        ),
    )
    .await;

    tokio::time::timeout(Duration::from_secs(5), async {
        while account.folders.get(&created_name()).is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the account-owned task publishes the re-LIST");
}

/// DELETE must not be sent on a pooled connection that still has its target
/// selected. IMAP4rev2 provides UNSELECT, so this transcript proves the
/// affinity-free checkout explicitly deselects before STATUS/DELETE rather
/// than relying on a server accepting the selected-mailbox operation.
#[tokio::test]
async fn container_delete_deselects_a_target_left_selected_in_the_pool() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev2")).await;
    let account = scripted_account(conn, 1);
    let folder = crate::types::MailboxName::new("Archive").unwrap();

    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(select.contains("SELECT"), "expected SELECT, got {select}");
        respond(
            &mut server,
            &format!(
                "* FLAGS (\\Answered \\Flagged \\Deleted \\Seen \\Draft)\r\n\
                 * 0 EXISTS\r\n\
                 * LIST () \"/\" Archive\r\n\
                 * OK [UIDVALIDITY 1] selected\r\n\
                 {} OK [READ-WRITE] SELECT done\r\n",
                tag_of(&select)
            ),
        )
        .await;

        let unselect = read_line(&mut server).await;
        assert!(
            unselect.contains("UNSELECT"),
            "expected UNSELECT before DELETE, got {unselect}"
        );
        respond(
            &mut server,
            &format!("{} OK UNSELECT done\r\n", tag_of(&unselect)),
        )
        .await;

        let status = read_line(&mut server).await;
        assert!(status.contains("STATUS"), "expected STATUS, got {status}");
        respond(
            &mut server,
            &format!(
                "* STATUS Archive (MESSAGES 0)\r\n{} OK STATUS done\r\n",
                tag_of(&status)
            ),
        )
        .await;

        let delete = read_line(&mut server).await;
        assert!(delete.contains("DELETE"), "expected DELETE, got {delete}");
        respond(
            &mut server,
            &format!("{} OK DELETE done\r\n", tag_of(&delete)),
        )
        .await;

        let list = read_line(&mut server).await;
        assert!(list.contains("LIST"), "expected LIST, got {list}");
        respond(&mut server, &format!("{} OK LIST done\r\n", tag_of(&list))).await;
        server
    });

    let mut pooled = account.pool.checkout_any().await.unwrap();
    account
        .select_folder(&mut pooled, &folder, crate::account::SelectPurpose::Mutate)
        .await
        .unwrap();
    drop(pooled);

    crate::account::containers::container_delete(
        account.clone(),
        ContainerId("Archive".to_owned()),
    )
    .await
    .expect("selected target must be deselected before delete");
    let _server = script.await.unwrap();
}

/// A mailbox that still holds messages refuses deletion as a precondition the
/// user can resolve by emptying it, not as a malformed request, and no DELETE
/// is written.
#[tokio::test]
async fn container_delete_of_a_non_empty_mailbox_is_a_precondition_failure() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev2")).await;
    let account = scripted_account(conn, 1);

    let script = tokio::spawn(async move {
        let status = read_line(&mut server).await;
        assert!(status.contains("STATUS"), "expected STATUS, got {status}");
        respond(
            &mut server,
            &format!(
                "* STATUS Archive (MESSAGES 3)\r\n{} OK STATUS done\r\n",
                tag_of(&status)
            ),
        )
        .await;
        server
    });

    let error = crate::account::containers::container_delete(
        account.clone(),
        ContainerId("Archive".to_owned()),
    )
    .await
    .expect_err("a non-empty mailbox must not be deleted");
    assert_eq!(
        error.kind(),
        &AccountErrorKind::Request(bifrost_types::RequestErrorKind::PreconditionFailed)
    );
    assert_eq!(error.operation(), Some(AccountOperation::ContainerDelete));
    let _server = script.await.unwrap();
}

#[tokio::test]
async fn container_create_returns_oldname_mapping_even_when_relist_fails() {
    let created = create_rev2_with_failed_relist(true).await;
    assert_eq!(created.id(), Some(&ContainerId("Stored".into())));
}

#[tokio::test]
async fn container_create_rev2_without_identity_succeeds_with_warning() {
    let created = create_rev2_with_failed_relist(false).await;
    assert!(created.id().is_none());
    assert_eq!(
        created.warnings()[0].kind,
        bifrost_types::WarningKind::CreatedWithoutIdentity
    );
}

async fn create_rev2_with_failed_relist(named: bool) -> bifrost_types::Created<ContainerId> {
    use bifrost_types::Account;

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev2")).await;
    let account = scripted_account(conn, 1);
    let script = async {
        let create = read_line(&mut server).await;
        assert!(create.contains("CREATE \"Requested\""), "{create}");
        if named {
            respond(
                &mut server,
                "* LIST () \"/\" Stored (\"OLDNAME\" (\"Requested\"))\r\n",
            )
            .await;
        }
        respond(&mut server, &format!("{} OK created\r\n", tag_of(&create))).await;
        let list = read_line(&mut server).await;
        assert!(list.contains("LIST"), "{list}");
        respond(
            &mut server,
            &format!("{} NO [UNAVAILABLE] later\r\n", tag_of(&list)),
        )
        .await;
    };
    let (created, ()) = tokio::join!(
        account.container_create(ContainerKind::Folder, "Requested".into(), None, None),
        script
    );
    assert!(account.folders.personal_stale());
    created.unwrap()
}

#[tokio::test]
async fn container_rename_refreshes_the_shared_subtree() {
    rename_shared_subtree(false).await;
}

#[tokio::test]
async fn shared_rename_descendant_probes_survive_failed_list() {
    rename_shared_subtree(true).await;
}

async fn rename_shared_subtree(fail_first: bool) {
    use crate::account::folder_registry::{NamespaceKnowledge, SharedFolderEntry};
    use crate::types::response::NamespaceDescriptor;
    use crate::types::{MailboxInfo, MailboxName, NamespaceResponse};
    use bifrost_types::Account;

    let shared_entry = |name| SharedFolderEntry {
        info: MailboxInfo {
            name: MailboxName::new(name).unwrap(),
            delimiter: Some('/'),
            ..Default::default()
        },
        owner: bifrost_types::PrincipalId("Shared/".into()),
        rights: Some(crate::types::MailboxRights::parse("lr")),
        namespace_prefix: "Shared/".into(),
    };
    let namespaces = NamespaceKnowledge::from_response(&NamespaceResponse {
        shared: vec![NamespaceDescriptor {
            prefix: "Shared/".into(),
            delimiter: Some('/'),
            ..Default::default()
        }],
        ..Default::default()
    });
    let folders = FolderRegistry::from_discovery(
        Vec::new(),
        vec![
            shared_entry("Shared/Old"),
            shared_entry("Shared/Old/Child"),
            shared_entry("Shared/Old/Child/Grandchild"),
            shared_entry("Shared/Other"),
        ],
        namespaces,
    );
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_sync_account(conn, 1, false, None, folders);
    let other = MailboxName::new("Shared/Other").unwrap();
    let retained = account.folders.get(&other).unwrap();
    let script = tokio::spawn(async move {
        let rename = read_line(&mut server).await;
        assert!(
            rename.contains("RENAME \"Shared/Old\" \"Shared/New%\""),
            "{rename}"
        );
        respond(&mut server, &format!("{} OK renamed\r\n", tag_of(&rename))).await;
        if fail_first {
            let first = read_line(&mut server).await;
            assert!(first.contains("LIST \"\" \"*\""), "{first}");
            respond(
                &mut server,
                &format!("{} NO failed refresh\r\n", tag_of(&first)),
            )
            .await;
        }
        let list = read_line(&mut server).await;
        assert!(list.contains("LIST \"\" \"*\""), "{list}");
        respond(&mut server, &format!("{} OK personal\r\n", tag_of(&list))).await;
        let new = read_line(&mut server).await;
        assert!(new.contains("LIST \"\" \"Shared/New%\""), "{new}");
        respond(
            &mut server,
            &format!(
                "* LIST () \"/\" \"Shared/New%\"\r\n{} OK shared\r\n",
                tag_of(&new)
            ),
        )
        .await;
        let new_children = read_line(&mut server).await;
        assert!(
            new_children.contains("LIST \"\" \"Shared/New%/*\""),
            "{new_children}"
        );
        respond(
            &mut server,
            &format!(
                "* LIST () \"/\" \"Shared/New%/Child\"\r\n\
                 * LIST () \"/\" \"Shared/New%/Child/Grandchild\"\r\n\
                 * LIST () \"/\" \"Shared/NewSibling/Phantom\"\r\n{} OK listed\r\n",
                tag_of(&new_children)
            ),
        )
        .await;
        let old = read_line(&mut server).await;
        assert!(old.contains("LIST \"\" \"Shared/Old\""), "{old}");
        respond(&mut server, &format!("{} OK absent\r\n", tag_of(&old))).await;
        let old_children = read_line(&mut server).await;
        assert!(
            old_children.contains("LIST \"\" \"Shared/Old/*\""),
            "{old_children}"
        );
        respond(
            &mut server,
            &format!("{} OK absent\r\n", tag_of(&old_children)),
        )
        .await;
        server
    });
    account
        .container_rename(ContainerId("Shared/Old".into()), "New%".into(), None)
        .await
        .unwrap();
    if fail_first {
        assert!(account.folders.personal_stale());
    }
    let listed = account.containers_list().await.unwrap();
    let mut names: Vec<_> = listed
        .containers
        .iter()
        .map(|row| {
            assert!(row.owner.is_some());
            row.id.0.as_str()
        })
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "Shared/New%",
            "Shared/New%/Child",
            "Shared/New%/Child/Grandchild",
            "Shared/Other"
        ]
    );
    let _server = script.await.unwrap();
    assert!(Arc::ptr_eq(
        &retained,
        &account.folders.get(&other).unwrap()
    ));
}

#[tokio::test]
async fn cursor_discovery_reconciles_stale_folders_before_emitting_scopes() {
    use crate::types::{MailboxInfo, MailboxName};
    use bifrost_types::{Account, SyncEvent};
    use futures::StreamExt as _;

    let folders = FolderRegistry::from_list(vec![MailboxInfo {
        name: MailboxName::new("Old").unwrap(),
        ..Default::default()
    }]);
    folders.mark_personal_stale();
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_sync_account(conn, 1, false, None, folders);
    let script = async {
        // Exit if discovery finishes without reconciling so the test detects
        // the old behavior without waiting for a command that will never come.
        let list = read_line(&mut server).await;
        assert!(list.contains("LIST"), "{list}");
        respond(
            &mut server,
            &format!("* LIST () \"/\" New\r\n{} OK listed\r\n", tag_of(&list)),
        )
        .await;
    };
    let discovery = account.discover_cursor_scopes().collect::<Vec<_>>();
    tokio::pin!(discovery);
    let events = tokio::select! {
        events = &mut discovery => events,
        () = script => discovery.await,
    };
    let scopes: Vec<_> = events
        .into_iter()
        .flat_map(|event| match event {
            SyncEvent::Batch(batch) => batch.items,
            SyncEvent::Done(_) => Vec::new(),
            other => panic!("unexpected discovery event: {other:?}"),
        })
        .collect();
    assert_eq!(scopes, vec![push_folder("New")]);
}

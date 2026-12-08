use super::test_support::*;

/// Every page call re-runs the search. Resuming by offset into the fresh
/// result skipped the boundary survivor when an earlier result was expunged
/// between pages; the cursor is a position, so the survivor is returned.
#[tokio::test]
async fn search_messages_returns_the_boundary_survivor_after_an_earlier_expunge() {
    use bifrost_types::{SearchFilter, SearchRequest};
    let inbox = crate::types::MailboxName::new("INBOX").unwrap();
    let request = |cursor: Option<bifrost_types::PageCursor>| {
        let mut request = SearchRequest::filter(SearchFilter::In(ContainerId("INBOX".to_owned())));
        request.limit = Some(2);
        request.page_cursor = cursor;
        request
    };
    let ids = |uids: &[u32]| {
        uids.iter()
            .map(|uid| {
                crate::account::encode_object_id(
                    &inbox,
                    crate::types::UidValidity::new(7).expect("nonzero epoch"),
                    crate::types::Uid::new(*uid).expect("nonzero test UID"),
                )
            })
            .collect::<Vec<_>>()
    };

    let first = search_page_against("* SEARCH 101 102 103 104", |account| {
        crate::account::search::search_messages(account, request(None))
    })
    .await;
    assert_eq!(first.items, ids(&[101, 102]));

    // 101 is expunged before page two.
    let cursor = first.next_cursor.clone();
    let second = search_page_against("* SEARCH 102 103 104", move |account| {
        crate::account::search::search_messages(account, request(cursor))
    })
    .await;
    assert_eq!(second.items, ids(&[103, 104]));
    assert_eq!(second.next_cursor, None);
}

/// Thread search pages by each thread's lowest member UID, not by the
/// server's thread order, so the same expunge cannot skip a thread.
#[tokio::test]
async fn thread_search_pages_by_lowest_member_uid() {
    use bifrost_types::{SearchFilter, SearchRequest};
    let inbox = crate::types::MailboxName::new("INBOX").unwrap();
    let request = |cursor: Option<bifrost_types::PageCursor>| {
        let mut request = SearchRequest::filter(SearchFilter::In(ContainerId("INBOX".to_owned())));
        request.limit = Some(1);
        request.page_cursor = cursor;
        request
    };

    let first = search_page_against("* THREAD (104)(102 105)(101)(103)", |account| {
        crate::account::search::search(account, request(None))
    })
    .await;
    assert_eq!(
        first.items,
        vec![crate::account::encode_thread_id(
            &inbox,
            crate::types::UidValidity::new(7).expect("nonzero epoch"),
            &crate::types::set::UidSet::from_numbers([101])
        )]
    );

    // Thread 101 is expunged; an offset of 1 would land past thread 102.
    let cursor = first.next_cursor.clone();
    let second = search_page_against("* THREAD (104)(102 105)(103)", move |account| {
        crate::account::search::search(account, request(cursor))
    })
    .await;
    assert_eq!(
        second.items,
        vec![crate::account::encode_thread_id(
            &inbox,
            crate::types::UidValidity::new(7).expect("nonzero epoch"),
            &crate::types::set::UidSet::from_numbers([102, 105])
        )]
    );
}

#[tokio::test]
async fn account_wide_search_reconciles_stale_folders_before_selecting() {
    use bifrost_types::{Account, SearchRequest};

    for op in [AccountOperation::Search, AccountOperation::SearchMessages] {
        let folders = FolderRegistry::from_list(vec![crate::types::MailboxInfo {
            name: crate::types::MailboxName::new("Old").unwrap(),
            ..Default::default()
        }]);
        folders.mark_personal_stale();
        let (conn, mut server) =
            driver_pair(&preauth_greeting("IMAP4rev1 THREAD=REFERENCES")).await;
        let mut parts = scripted_account_parts(conn, 1);
        parts.folders = Arc::new(folders);
        parts.capabilities.pim_methods.search = true;
        parts.capabilities.pim_methods.search_messages = true;
        let account = ImapAccount::new(parts);
        let script = async {
            let list = read_line(&mut server).await;
            assert!(list.contains("LIST \"\" \"*\""), "{list}");
            respond(
                &mut server,
                &format!("{} NO refresh refused\r\n", tag_of(&list)),
            )
            .await;
        };
        let search = async {
            match op {
                AccountOperation::Search => {
                    account.search(SearchRequest::default()).await.unwrap_err()
                }
                _ => account
                    .search_messages(SearchRequest::default())
                    .await
                    .unwrap_err(),
            }
        };
        tokio::pin!(search);
        let error = tokio::select! {
            error = &mut search => error,
            () = script => search.await,
        };
        assert_eq!(error.operation(), Some(op));
        assert_eq!(
            error.recovery(),
            &bifrost_types::RecoveryClass::ProviderRefused
        );
        assert!(account.folders.personal_stale());
    }
}

#[tokio::test]
async fn folder_search_missing_response_keeps_healthy_results() {
    use bifrost_types::{
        Account, AccountErrorKind, AttachmentFilter, ErrorScope, ProtocolErrorKind, SearchFilter,
        SearchRequest,
    };

    for op in [AccountOperation::Search, AccountOperation::SearchMessages] {
        let (conn, mut server) =
            driver_pair(&preauth_greeting("IMAP4rev1 UNSELECT THREAD=REFERENCES")).await;
        let bad = crate::types::MailboxName::new("Broken").unwrap();
        let healthy = crate::types::MailboxName::new("Healthy").unwrap();
        let mut parts = scripted_account_parts(conn, 1);
        parts.folders = Arc::new(FolderRegistry::from_list(
            [bad.clone(), healthy.clone()]
                .into_iter()
                .map(|name| crate::types::MailboxInfo {
                    name,
                    ..Default::default()
                })
                .collect(),
        ));
        parts.capabilities.pim_methods.search = true;
        parts.capabilities.pim_methods.search_messages = true;
        let account = ImapAccount::new(parts);

        let script = async {
            let (command, answer) = if op == AccountOperation::Search {
                ("UID THREAD", "* THREAD (1)\r\n")
            } else {
                ("UID SEARCH", "* SEARCH 1\r\n")
            };
            for folder in [&bad, &healthy] {
                if folder == &healthy {
                    let unselect = read_line(&mut server).await;
                    assert!(unselect.contains("UNSELECT"), "{unselect}");
                    respond(&mut server, &format!("{} OK done\r\n", tag_of(&unselect))).await;
                }
                let select = read_line(&mut server).await;
                assert!(
                    select.contains("EXAMINE") && select.contains(folder.as_str()),
                    "{select}"
                );
                respond(
                    &mut server,
                    &format!(
                        "* FLAGS (\\Seen)\r\n* 1 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 1] valid\r\n{} OK [READ-ONLY] selected\r\n",
                        tag_of(&select)
                    ),
                )
                .await;
                let search = read_line(&mut server).await;
                assert!(search.contains(command), "{search}");
                respond(
                    &mut server,
                    &format!("{answer}{} OK done\r\n", tag_of(&search)),
                )
                .await;
                let fetch = read_line(&mut server).await;
                assert!(fetch.contains("BODYSTRUCTURE"), "{fetch}");
                let data = if folder == &bad {
                    "FLAGS (\\Seen)"
                } else {
                    r#"BODYSTRUCTURE ("TEXT" "PLAIN" NIL NIL NIL "7BIT" 5 1)"#
                };
                respond(
                    &mut server,
                    &format!("* 1 FETCH (UID 1 {data})\r\n{} OK done\r\n", tag_of(&fetch)),
                )
                .await;
                if folder == &healthy && op == AccountOperation::Search {
                    let thread = read_line(&mut server).await;
                    assert!(thread.contains("UID THREAD"), "{thread}");
                    respond(
                        &mut server,
                        &format!("{answer}{} OK done\r\n", tag_of(&thread)),
                    )
                    .await;
                }
            }
        };
        let search = async {
            let request = SearchRequest::filter(SearchFilter::Not(Box::new(
                SearchFilter::Attachment(AttachmentFilter::Any),
            )));
            if op == AccountOperation::Search {
                let page = account.search(request).await.unwrap();
                assert!(page.unplaced.is_empty());
                let page = page.page;
                assert_eq!(
                    page.items,
                    [crate::account::encode_thread_id(
                        &healthy,
                        crate::types::UidValidity::new(1).unwrap(),
                        &crate::types::set::UidSet::from_numbers([1]),
                    )]
                );
                (page.skipped_scopes, page.estimated_total)
            } else {
                let page = account.search_messages(request).await.unwrap();
                assert_eq!(
                    page.items,
                    [crate::account::encode_object_id(
                        &healthy,
                        crate::types::UidValidity::new(1).unwrap(),
                        crate::types::Uid::new(1).unwrap(),
                    )]
                );
                (page.skipped_scopes, page.estimated_total)
            }
        };
        tokio::pin!(search);
        let (skips, total) = tokio::select! {
            page = &mut search => page,
            () = script => search.await,
        };
        assert_eq!(total, None);
        assert_eq!(skips.len(), 1);
        assert_eq!(
            skips[0].scope,
            ErrorScope::Cursor(crate::account::folder_scope(&bad))
        );
        assert_eq!(
            skips[0].error.kind(),
            &AccountErrorKind::Protocol(ProtocolErrorKind::MissingField)
        );
        assert_eq!(skips[0].error.operation(), Some(op));
    }
}

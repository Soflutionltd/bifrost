use super::test_support::*;

#[tokio::test]
async fn mutation_flushes_at_target_buffer_boundary_before_input_closes() {
    use bifrost_types::{FlagOp, SyncEvent};
    use futures::StreamExt;

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(
            select.contains("SELECT \"INBOX\""),
            "expected SELECT, got {select}"
        );
        respond(&mut server, &format!(
            "* FLAGS (\\Seen)\r\n* 256 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [UIDNEXT 257] ok\r\n{} OK [READ-WRITE] done\r\n",
            tag_of(&select),
        )).await;
        let store = read_line(&mut server).await;
        assert!(
            store.contains("UID STORE"),
            "expected bounded-window STORE, got {store}"
        );
        respond(&mut server, &format!("{} OK done\r\n", tag_of(&store))).await;
    });

    let (input_tx, input_rx) = tokio::sync::mpsc::channel(257);
    for uid in 1..=crate::account::TARGET_BUFFER_ITEMS {
        input_tx
            .send(crate::account::encode_object_id(
                &crate::types::MailboxName::new("INBOX").unwrap(),
                crate::types::UidValidity::new(5).expect("nonzero epoch"),
                crate::types::Uid::new(u32::try_from(uid).unwrap()).unwrap(),
            ))
            .await
            .unwrap();
    }
    let ids = Box::pin(futures::stream::unfold(input_rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }));
    let mut output = crate::account::mutate::mutation_stream(
        account,
        ids,
        crate::account::mutate::MutationKind::Flags(FlagOp::Add(bifrost_types::FlagSet::from([
            "$flagged".to_owned(),
        ]))),
    );
    let first = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("the full mutation buffer must flush before input closes")
        .expect("one output batch");
    assert!(
        matches!(&first, SyncEvent::Batch(batch) if batch.items.iter().all(|item| !matches!(item, bifrost_types::ItemOutcome::Uncertain(_)))),
        "SELECT failed before the boundary STORE: {first:?}"
    );
    drop(input_tx);
    script.await.unwrap();
}

/// A folder-level mutation failure raised before any outcome was minted -
/// here a refused SELECT - is `Failed`, because the mutation command was
/// never sent. The SELECT's acknowledged attempt is restamped `Unsent` for
/// the operation, and every requested id still receives exactly one result.
#[tokio::test]
async fn mutation_select_failure_reports_every_id_failed_once_as_unsent() {
    use bifrost_types::{FlagOp, ItemOutcome, SyncEvent};
    use futures::StreamExt;

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let first_id = crate::account::encode_object_id(
        &folder,
        crate::types::UidValidity::new(5).expect("nonzero epoch"),
        crate::types::Uid::new(3).expect("valid protocol test value"),
    );
    let second_id = crate::account::encode_object_id(
        &folder,
        crate::types::UidValidity::new(5).expect("nonzero epoch"),
        crate::types::Uid::new(4).expect("valid protocol test value"),
    );

    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(
            select.contains("SELECT \"INBOX\""),
            "expected SELECT, got {select}"
        );
        respond(
            &mut server,
            &format!("{} NO [UNAVAILABLE] busy\r\n", tag_of(&select)),
        )
        .await;
        server
    });

    let ids: bifrost_types::AccountStream<bifrost_types::ObjectId> =
        Box::pin(futures::stream::iter(vec![
            first_id.clone(),
            second_id.clone(),
        ]));
    let mut output = crate::account::mutate::mutation_stream(
        account,
        ids,
        crate::account::mutate::MutationKind::Flags(FlagOp::Add(bifrost_types::FlagSet::from([
            "$flagged".to_owned(),
        ]))),
    );

    let mut failed = Vec::new();
    let mut other = Vec::new();
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("stream must make progress")
    {
        match event {
            SyncEvent::Batch(batch) => {
                for outcome in batch.items {
                    match outcome {
                        ItemOutcome::Failed(item) => failed.push((item.item.0.clone(), item.error)),
                        ItemOutcome::Uncertain(item) => other.push(item.item.0.clone()),
                        ItemOutcome::Succeeded(item) => other.push(item.item.0.clone()),
                    }
                }
            }
            SyncEvent::Done(_) => break,
            unexpected => panic!("unexpected event: {unexpected:?}"),
        }
    }

    failed.sort_by(|left, right| left.0.cmp(&right.0));
    let mut expected = vec![first_id.0.clone(), second_id.0.clone()];
    expected.sort();
    assert_eq!(
        failed.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(),
        expected,
        "every requested id owes exactly one failed outcome"
    );
    assert!(other.is_empty(), "no id may reach a second lane: {other:?}");
    for (_, error) in failed {
        assert_eq!(
            error.operation(),
            Some(bifrost_types::AccountOperation::UpdateFlags)
        );
        assert!(
            error.chain().iter().any(|cause| matches!(
                cause,
                bifrost_types::Cause::Attempt(attempt)
                    if attempt.transmission_state == bifrost_types::TransmissionState::Unsent
            )),
            "the mutation was never sent: {error:?}"
        );
    }
    let _server = script.await.unwrap();
}

/// A shared-folder SELECT denial is a scoped revocation, not an account
/// authorization loss. Keep answering later ids, including the id beyond the
/// first target window, so the stream's per-id accounting remains complete.
#[tokio::test]
async fn shared_folder_select_denial_is_scoped_and_later_mutation_targets_continue() {
    use bifrost_types::{
        AccountErrorKind, CursorScope, ErrorScope, FlagOp, FolderId, ItemOutcome, PrincipalId,
        SyncEvent, SyncStateErrorKind,
    };
    use futures::StreamExt;

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let shared = crate::types::MailboxName::new("Shared/Denied").unwrap();
    let personal = crate::types::MailboxName::new("Work").unwrap();
    let folders = FolderRegistry::from_lists(
        vec![crate::types::MailboxInfo {
            name: personal.clone(),
            ..Default::default()
        }],
        vec![crate::account::folder_registry::SharedFolderEntry {
            info: crate::types::MailboxInfo {
                name: shared.clone(),
                ..Default::default()
            },
            owner: PrincipalId("alice".to_owned()),
            rights: None,
            namespace_prefix: "Shared/".to_owned(),
        }],
    );
    let account = scripted_sync_account(conn, 1, false, None, folders);
    let shared_id = crate::account::encode_object_id(
        &shared,
        crate::types::UidValidity::new(5).expect("nonzero epoch"),
        crate::types::Uid::new(3).expect("valid protocol test value"),
    );
    let personal_ids: Vec<_> = (1..=crate::account::TARGET_BUFFER_ITEMS)
        .map(|uid| {
            crate::account::encode_object_id(
                &personal,
                crate::types::UidValidity::new(5).expect("nonzero epoch"),
                crate::types::Uid::new(u32::try_from(uid).unwrap()).expect("nonzero test UID"),
            )
        })
        .collect();
    let mut submitted = vec![shared_id.clone()];
    submitted.extend(personal_ids.iter().cloned());
    let mut expected_ids: Vec<_> = submitted.iter().map(|id| id.0.clone()).collect();

    let script = tokio::spawn(async move {
        let denied_select = read_line(&mut server).await;
        assert!(
            denied_select.contains("SELECT \"Shared/Denied\""),
            "expected shared-folder SELECT, got {denied_select}"
        );
        respond(
            &mut server,
            &format!("{} NO [NOPERM] access revoked\r\n", tag_of(&denied_select)),
        )
        .await;

        for expected_uids in ["1:255", "256"] {
            let select = read_line(&mut server).await;
            assert!(
                select.contains("SELECT \"Work\""),
                "expected later personal-folder SELECT, got {select}"
            );
            respond(
                &mut server,
                &format!(
                    "* FLAGS (\\Seen)\r\n\
                     * 1 EXISTS\r\n\
                     * 0 RECENT\r\n\
                     * OK [UIDVALIDITY 5] valid\r\n\
                     * OK [UIDNEXT 257] next\r\n\
                     {} OK [READ-WRITE] selected\r\n",
                    tag_of(&select)
                ),
            )
            .await;

            let store = read_line(&mut server).await;
            assert!(
                store.contains("UID STORE"),
                "expected UID STORE, got {store}"
            );
            assert!(
                store.contains(expected_uids),
                "expected STORE for {expected_uids}, got {store}"
            );
            respond(&mut server, &format!("{} OK stored\r\n", tag_of(&store))).await;
        }
        server
    });

    let mut output = crate::account::mutate::mutation_stream(
        account,
        Box::pin(futures::stream::iter(submitted)),
        crate::account::mutate::MutationKind::Flags(FlagOp::Add(bifrost_types::FlagSet::from([
            "$flagged".to_owned(),
        ]))),
    );

    let mut seen_ids = Vec::new();
    let mut revoked = 0;
    let mut succeeded = 0;
    let mut saw_done = false;
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("mutation stream must continue after the shared denial")
    {
        match event {
            SyncEvent::Batch(batch) => {
                for outcome in batch.items {
                    match outcome {
                        ItemOutcome::Failed(failure) => {
                            seen_ids.push(failure.item.0.clone());
                            assert_eq!(
                                failure.error.kind(),
                                &AccountErrorKind::SyncState(SyncStateErrorKind::ScopeRevoked)
                            );
                            assert_eq!(
                                failure.error.scope(),
                                Some(&ErrorScope::Cursor(CursorScope::Folder(FolderId(
                                    shared.as_str().to_owned()
                                ))))
                            );
                            revoked += 1;
                        }
                        ItemOutcome::Succeeded(success) => {
                            seen_ids.push(success.item.0.clone());
                            succeeded += 1;
                        }
                        ItemOutcome::Uncertain(item) => {
                            panic!("preparation and completed STOREs are not uncertain: {item:?}")
                        }
                    }
                }
            }
            SyncEvent::Done(_) => {
                saw_done = true;
                break;
            }
            SyncEvent::Terminated(error) => {
                panic!("shared-folder revocation must not terminate siblings: {error:?}")
            }
            other => panic!("unexpected mutation event: {other:?}"),
        }
    }

    seen_ids.sort();
    expected_ids.sort();
    assert_eq!(
        seen_ids, expected_ids,
        "every submitted id is answered once"
    );
    assert_eq!(revoked, 1, "the denied shared-folder target is scoped");
    assert_eq!(succeeded, crate::account::TARGET_BUFFER_ITEMS);
    assert!(saw_done, "the stream completes after all target windows");
    let _server = script.await.unwrap();
}

/// A bulk move whose destination fails our own request validation rejects
/// every target without touching the wire. Those rejections must ride the
/// same buffering window the grouped path flushes on: emitting one
/// single-item batch per id costs one channel send per target, which is
/// unbounded in the size of the caller's target set.
#[tokio::test]
async fn invalid_move_destination_batches_its_rejections() {
    let (conn, _server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let target_count = account.config.mutation_batch_size.max(1) * 2 + 5;
    let ids: Vec<bifrost_types::ObjectId> = (1..=target_count)
        .map(|uid| {
            crate::account::encode_object_id(
                &folder,
                crate::types::UidValidity::new(5).expect("nonzero epoch"),
                crate::types::Uid::new(u32::try_from(uid).unwrap()).expect("nonzero test UID"),
            )
        })
        .collect();
    let expected: Vec<String> = ids.iter().map(|id| id.0.clone()).collect();

    let output = crate::account::mutate::mutation_stream(
        account,
        Box::pin(futures::stream::iter(ids)),
        // Not a folder scope, so `validated_move_destination` refuses it
        // before any source folder is opened.
        crate::account::mutate::MutationKind::Move(bifrost_types::MembershipScope::Label(
            bifrost_types::LabelId("important".to_owned()),
        )),
    );

    let batches = drain_mutation_batches(output).await;
    // Ceiling of target_count / mutation_batch_size: three windows here.
    assert_batched_exactly_once(&batches, &expected, 3);
}

/// Ids that fail to decode never reach a folder group, but they must not be
/// emitted one batch at a time either: they accumulate against the same
/// window and ride one batch per flush.
#[tokio::test]
async fn undecodable_ids_ride_one_batch_per_window() {
    let (conn, _server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let target_count = account.config.mutation_batch_size.max(1) + 7;
    let ids: Vec<bifrost_types::ObjectId> = (1..=target_count)
        .map(|n| bifrost_types::ObjectId(format!("not-an-imap-object-id-{n}")))
        .collect();
    let expected: Vec<String> = ids.iter().map(|id| id.0.clone()).collect();

    let output = crate::account::mutate::mutation_stream(
        account,
        Box::pin(futures::stream::iter(ids)),
        crate::account::mutate::MutationKind::Flags(bifrost_types::FlagOp::Add(
            bifrost_types::FlagSet::from(["$flagged".to_owned()]),
        )),
    );

    let batches = drain_mutation_batches(output).await;
    assert_batched_exactly_once(&batches, &expected, 2);
}

/// `add_to_container` and `message_hydrate` read their `pim_methods` flag like
/// every sibling primitive: a false flag refuses before any wire work. The
/// server half is dropped, so a method that reached the pool would surface a
/// transport error instead of `Unsupported`.
#[tokio::test]
async fn add_to_container_and_message_hydrate_honour_their_capability_flags() {
    use bifrost_types::{AccountErrorKind, AccountOperation, MutationTarget};

    let (conn, server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    drop(server);
    let caps = crate::account::test_support::stub_capabilities();
    assert!(!caps.pim_methods.add_to_container);
    assert!(!caps.pim_methods.message_hydrate);
    let account = ImapAccount::new(ImapAccountParts {
        capabilities: caps,
        ..scripted_account_parts(conn, 1)
    });
    // A well-formed id, so a missing gate proceeds toward the wire rather
    // than failing id decode first.
    let id = crate::account::encode_object_id(
        &crate::types::MailboxName::new("INBOX").unwrap(),
        crate::types::UidValidity::new(5).expect("nonzero epoch"),
        crate::types::Uid::new(3).expect("valid protocol test value"),
    );

    let err = tokio::time::timeout(
        Duration::from_secs(5),
        crate::account::mail_actions::add_to_container(
            account.clone(),
            MutationTarget::Message(id.clone()),
            ContainerId("Archive".to_owned()),
        ),
    )
    .await
    .expect("must not hang")
    .expect_err("a false add_to_container flag refuses");
    assert_eq!(
        err.kind(),
        &AccountErrorKind::Unsupported(AccountOperation::AddToContainer)
    );

    let err = tokio::time::timeout(
        Duration::from_secs(5),
        crate::account::message::message_hydrate(
            account,
            id,
            bifrost_types::hydration::HydrationProjection::Headers,
        ),
    )
    .await
    .expect("must not hang")
    .expect_err("a false message_hydrate flag refuses");
    assert_eq!(
        err.kind(),
        &AccountErrorKind::Unsupported(AccountOperation::HydrateMessage)
    );
}

/// A tagged `NO` to the SELECT that PREPARES a mutation is the server's answer
/// to the SELECT, not to the mutation: the COPY was never sent. The error must
/// not carry the SELECT's `Acknowledged` evidence for the non-idempotent
/// operation, or recovery would reconcile a copy that never happened.
#[tokio::test]
async fn a_refused_preflight_select_leaves_the_mutation_unsent() {
    use bifrost_types::{AccountOperation, Cause, MutationTarget, TransmissionState};

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let mut caps = crate::account::test_support::stub_capabilities();
    caps.pim_methods.add_to_container = true;
    let account = ImapAccount::new(ImapAccountParts {
        capabilities: caps,
        ..scripted_account_parts(conn, 1)
    });
    let inbox = crate::types::MailboxName::new("INBOX").unwrap();

    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(
            select.contains("SELECT \"INBOX\""),
            "expected SELECT, got {select}"
        );
        respond(
            &mut server,
            &format!("{} NO mailbox busy\r\n", tag_of(&select)),
        )
        .await;
        server
    });

    let err = tokio::time::timeout(
        Duration::from_secs(5),
        crate::account::mail_actions::add_to_container(
            account,
            MutationTarget::Message(crate::account::encode_object_id(
                &inbox,
                crate::types::UidValidity::new(5).expect("nonzero epoch"),
                crate::types::Uid::new(3).expect("valid protocol test value"),
            )),
            ContainerId("Archive".to_owned()),
        ),
    )
    .await
    .expect("add_to_container must not hang")
    .expect_err("a refused SELECT fails the copy");
    let _server = script.await.unwrap();

    assert_eq!(err.operation(), Some(AccountOperation::AddToContainer));
    let attempts: Vec<TransmissionState> = err
        .chain()
        .iter()
        .filter_map(|cause| match cause {
            Cause::Attempt(a) => Some(a.transmission_state),
            _ => None,
        })
        .collect();
    assert_eq!(
        attempts,
        vec![TransmissionState::Unsent],
        "the COPY was never sent: {err:?}"
    );
}

/// Mutation SELECT must not carry the cached QRESYNC baseline or refresh the
/// guard from that baseline before the STORE tests the consumer's stale view.
#[tokio::test]
async fn mutation_select_omits_qresync_baseline_and_keeps_cached_store_guard() {
    use bifrost_types::FlagOp;

    let (conn, mut server) =
        driver_pair(&preauth_greeting("IMAP4rev1 ENABLE CONDSTORE QRESYNC")).await;
    let (enabled, ()) = tokio::join!(
        crate::account::pool::enable_qresync(&conn, Duration::from_secs(5)),
        async {
            let enable = read_line(&mut server).await;
            respond(
                &mut server,
                &format!("* ENABLED QRESYNC\r\n{} OK enabled\r\n", tag_of(&enable)),
            )
            .await;
        }
    );
    enabled.unwrap();
    let account = scripted_sync_account(conn, 1, true, None, inbox_registry());
    let entry = account.folders.get(&inbox()).unwrap();
    entry.set_cursor(FolderCursor::QResync {
        uidvalidity: crate::types::UidValidity::new(5).expect("nonzero epoch"),
        modseq: crate::types::ModSeq::new(100).expect("valid protocol test value"),
        baseline: crate::account::envelope::UidBaseline::Complete(UidSet::from_ranges(vec![
            crate::types::UidRange::range(1, 4000000000),
        ])),
    });
    entry
        .record_modseq(
            crate::types::UidValidity::new(5).expect("valid protocol test value"),
            2,
            crate::types::ModSeq::new(100).expect("positive test MODSEQ"),
        )
        .unwrap();
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(
            select.contains("SELECT ") && !select.contains("QRESYNC"),
            "{select}"
        );
        respond(
            &mut server,
            &format!(
                "{SELECT_PREAMBLE}* 1 EXISTS\r\n* OK [UIDVALIDITY 5] ok\r\n\
             * OK [UIDNEXT 3] ok\r\n* OK [HIGHESTMODSEQ 200] ok\r\n\
             {} OK [READ-WRITE] selected\r\n",
                tag_of(&select)
            ),
        )
        .await;
        let store = read_line(&mut server).await;
        assert!(
            store.contains("UID STORE 2 (UNCHANGEDSINCE 100)"),
            "{store}"
        );
        respond(&mut server, &format!("{} OK stored\r\n", tag_of(&store))).await;
        server
    });
    let output = crate::account::mutate::mutation_stream(
        account,
        Box::pin(futures::stream::iter([crate::account::encode_object_id(
            &inbox(),
            crate::types::UidValidity::new(5).expect("nonzero epoch"),
            crate::types::Uid::new(2).expect("valid protocol test value"),
        )])),
        crate::account::mutate::MutationKind::Flags(FlagOp::Add(bifrost_types::FlagSet::from([
            "$flagged".to_owned(),
        ]))),
    );
    assert_eq!(
        drain_mutation_batches(output).await,
        vec![vec![id(
            crate::types::UidValidity::new(5).expect("valid protocol test value"),
            2
        )]]
    );
    let _server = script.await.unwrap();
}

/// A cache that has advanced beyond the consumer cannot replace its guard.
#[tokio::test]
async fn caller_modseq_rejects_stale_flags_while_absent_keeps_cached_guard() {
    use bifrost_types::{
        Account, AccountErrorKind, FlagOp, ItemOutcome, MailMutationTarget, ServerVersion,
        SyncEvent,
    };
    use futures::StreamExt;

    for expected in [Some(100), None] {
        let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 CONDSTORE")).await;
        let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
        account
            .folders
            .get(&inbox())
            .unwrap()
            .record_modseq(
                crate::types::UidValidity::new(5).expect("valid protocol test value"),
                2,
                crate::types::ModSeq::new(900).expect("positive test MODSEQ"),
            )
            .unwrap();
        let script = tokio::spawn(async move {
            let select = read_line(&mut server).await;
            respond(&mut server, &format!(
                "{SELECT_PREAMBLE}* 1 EXISTS\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [UIDNEXT 3] ok\r\n* OK [HIGHESTMODSEQ 900] ok\r\n{} OK [READ-WRITE] selected\r\n",
                tag_of(&select))).await;
            let store = read_line(&mut server).await;
            assert!(
                store.contains(&format!(
                    "UID STORE 2 (UNCHANGEDSINCE {})",
                    expected.unwrap_or(900)
                )),
                "{store}"
            );
            let status = if expected.is_some() {
                "OK [MODIFIED 2] stale"
            } else {
                "OK stored"
            };
            respond(&mut server, &format!("{} {status}\r\n", tag_of(&store))).await;
            server
        });
        let events = Arc::new(account)
            .bulk_set_flags_if_version(
                Box::pin(futures::stream::iter([MailMutationTarget {
                    id: crate::account::encode_object_id(
                        &inbox(),
                        crate::types::UidValidity::new(5).expect("nonzero epoch"),
                        crate::types::Uid::new(2).expect("valid protocol test value"),
                    ),
                    expected_version: expected.map(ServerVersion::ModSeq),
                }])),
                bifrost_types::BulkStop::default(),
                FlagOp::Add(bifrost_types::FlagSet::from(["$flagged".into()])),
            )
            .collect::<Vec<_>>()
            .await;
        let [SyncEvent::Batch(batch), SyncEvent::Done(None)] = events.as_slice() else {
            panic!("{events:?}");
        };
        assert_eq!(batch.items.len(), 1);
        match (&batch.items[0], expected) {
            (
                bifrost_types::BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure)),
                Some(_),
            ) => {
                assert_eq!(failure.error.kind(), &AccountErrorKind::ConcurrencyConflict);
            }
            (bifrost_types::BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(_)), None) => {}
            other => panic!("unexpected result: {other:?}"),
        }
        let _server = script.await.unwrap();
    }
}

/// Caller-versioned flag targets share one folder open and one guarded STORE
/// per distinct caller MODSEQ, while a repeated message with a guard runs in a
/// later window, after the earlier write, never coalesced or reordered.
#[tokio::test]
async fn caller_modseq_targets_batch_by_value_and_repeats_keep_submission_order() {
    use bifrost_types::{Account, FlagOp, MailMutationTarget, ServerVersion, SyncEvent};
    use futures::StreamExt;

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 CONDSTORE")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let script = tokio::spawn(async move {
        let mut commands = Vec::new();
        let mut stores = 0;
        while stores < 3 {
            let line = read_line(&mut server).await;
            let reply = if line.contains("SELECT ") {
                format!(
                    "{SELECT_PREAMBLE}* 3 EXISTS\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [UIDNEXT 5] ok\r\n* OK [HIGHESTMODSEQ 900] ok\r\n{} OK [READ-WRITE] selected\r\n",
                    tag_of(&line)
                )
            } else {
                if line.contains("UID STORE") {
                    stores += 1;
                }
                format!("{} OK done\r\n", tag_of(&line))
            };
            commands.push(line);
            respond(&mut server, &reply).await;
        }
        commands
    });
    let target = |uid: u32, modseq: u64| MailMutationTarget {
        id: crate::account::encode_object_id(
            &inbox(),
            crate::types::UidValidity::new(5).expect("nonzero epoch"),
            crate::types::Uid::new(uid).expect("valid protocol test value"),
        ),
        expected_version: Some(ServerVersion::ModSeq(modseq)),
    };
    let events = Arc::new(account)
        .bulk_set_flags_if_version(
            Box::pin(futures::stream::iter([
                target(4, 200),
                target(2, 100),
                target(3, 100),
                target(4, 50),
            ])),
            bifrost_types::BulkStop::default(),
            FlagOp::Add(bifrost_types::FlagSet::from(["$flagged".into()])),
        )
        .collect::<Vec<_>>()
        .await;
    assert!(
        matches!(events.last(), Some(SyncEvent::Done(None))),
        "{events:?}"
    );
    let commands = script.await.unwrap();
    let stores: Vec<&String> = commands
        .iter()
        .filter(|line| line.contains("UID STORE"))
        .collect();
    assert_eq!(stores.len(), 3, "{commands:?}");
    assert!(
        stores[0].contains("UID STORE 4 (UNCHANGEDSINCE 200)"),
        "{stores:?}"
    );
    assert!(
        stores[1].contains("UID STORE 2:3 (UNCHANGEDSINCE 100)"),
        "{stores:?}"
    );
    assert!(
        stores[2].contains("UID STORE 4 (UNCHANGEDSINCE 50)"),
        "{stores:?}"
    );
    // One folder open serves both guard values of the first window.
    assert!(commands[0].contains("SELECT "), "{commands:?}");
    assert!(commands[1].contains("UNCHANGEDSINCE 200"), "{commands:?}");
    assert!(commands[2].contains("UNCHANGEDSINCE 100"), "{commands:?}");
    // The guarded repeat of UID 4 closed that window and opened its own.
    assert!(commands[3].contains("SELECT "), "{commands:?}");
}

/// Without CONDSTORE the caller-version door is unadvertised, so a ModSeq
/// target is refused locally before any command, not after a SELECT.
#[tokio::test]
async fn caller_modseq_without_condstore_is_refused_before_the_wire() {
    use bifrost_types::{
        Account, AccountErrorKind, FlagOp, ItemOutcome, MailMutationTarget, ServerVersion,
        SyncEvent,
    };
    use futures::StreamExt;
    use std::sync::atomic::{AtomicBool, Ordering};

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let saw_command = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&saw_command);
    let script = tokio::spawn(async move {
        // The account can log out once the worker that owns it finishes, so
        // only a SELECT counts as reaching the wire.
        let select = read_line(&mut server).await;
        if !select.contains("SELECT ") {
            return server;
        }
        seen.store(true, Ordering::SeqCst);
        respond(&mut server, &format!(
            "{SELECT_PREAMBLE}* 1 EXISTS\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [UIDNEXT 3] ok\r\n{} OK [READ-WRITE] selected\r\n",
            tag_of(&select))).await;
        server
    });
    let events = Arc::new(account)
        .bulk_set_flags_if_version(
            Box::pin(futures::stream::iter([MailMutationTarget {
                id: crate::account::encode_object_id(
                    &inbox(),
                    crate::types::UidValidity::new(5).expect("nonzero epoch"),
                    crate::types::Uid::new(2).expect("valid protocol test value"),
                ),
                expected_version: Some(ServerVersion::ModSeq(100)),
            }])),
            bifrost_types::BulkStop::default(),
            FlagOp::Add(bifrost_types::FlagSet::from(["$flagged".into()])),
        )
        .collect::<Vec<_>>()
        .await;
    let failed = events.iter().any(|event| {
        matches!(event, SyncEvent::Batch(batch) if matches!(
            batch.items.as_slice(),
            [bifrost_types::BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure))]
                if matches!(failure.error.kind(), AccountErrorKind::Unsupported(_))
        ))
    });
    assert!(failed, "{events:?}");
    assert!(
        !saw_command.load(Ordering::SeqCst),
        "the gate must refuse before SELECT"
    );
    script.abort();
}

/// A mutation against a non-canonical spelling reports its outcome under it.
#[tokio::test]
async fn mutation_answers_under_the_submitted_id_spelling() {
    use bifrost_types::{FlagOp, ItemOutcome, ObjectId, SyncEvent};
    use futures::StreamExt;

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        respond(&mut server, &format!(
            "* FLAGS (\\Seen)\r\n* 3 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [UIDNEXT 4] ok\r\n{} OK [READ-WRITE] done\r\n",
            tag_of(&select),
        )).await;
        let store = read_line(&mut server).await;
        assert!(store.contains("UID STORE"), "expected STORE, got {store}");
        respond(&mut server, &format!("{} OK done\r\n", tag_of(&store))).await;
        server
    });
    let submitted = ObjectId("imap4:5:INBOX:1:05:3".to_owned());
    let mut output = crate::account::mutate::mutation_stream(
        account,
        Box::pin(futures::stream::iter(vec![submitted.clone()])),
        crate::account::mutate::MutationKind::Flags(FlagOp::Add(bifrost_types::FlagSet::from([
            "$flagged".to_owned(),
        ]))),
    );
    let mut ids = Vec::new();
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("stream must make progress")
    {
        match event {
            SyncEvent::Batch(batch) => {
                for outcome in batch.items {
                    match outcome {
                        ItemOutcome::Succeeded(item) => ids.push(item.item.0),
                        other => panic!("unexpected outcome {other:?}"),
                    }
                }
            }
            SyncEvent::Done(_) => break,
            unexpected => panic!("unexpected event: {unexpected:?}"),
        }
    }
    assert_eq!(ids, vec![submitted.0]);
    let _server = script.await.unwrap();
}

/// A STORE answer naming a message outside its operand is another client's
/// change announced once on this session: the folder is woken. Rows for the
/// operand itself, and rows without a UID, wake nothing.
#[tokio::test]
async fn a_store_answer_naming_another_message_wakes_the_folder() {
    assert!(store_wakes("* 7 FETCH (UID 9 FLAGS (\\Seen))\r\n").await);
    assert!(!store_wakes("* 3 FETCH (UID 3 FLAGS (\\Flagged))\r\n").await);
    assert!(!store_wakes("* 7 FETCH (FLAGS (\\Seen))\r\n").await);
}

/// A destroy's `UID EXPUNGE` answer reporting a removal outside its operand
/// is another client's: the folder is woken. The operand's own VANISHED, an
/// EXPUNGE frame per operand UID, and a `VANISHED (EARLIER)` wake nothing.
#[tokio::test]
async fn a_destroy_expunge_naming_another_message_wakes_the_folder() {
    assert!(destroy_wakes("* VANISHED 3,9\r\n").await);
    assert!(destroy_wakes("* 3 EXPUNGE\r\n* 5 EXPUNGE\r\n").await);
    assert!(!destroy_wakes("* VANISHED 3\r\n").await);
    assert!(!destroy_wakes("* 3 EXPUNGE\r\n").await);
    assert!(!destroy_wakes("* VANISHED (EARLIER) 9\r\n").await);
}

/// Without UIDPLUS the destroy falls back to a plain `EXPUNGE` once `UID
/// SEARCH DELETED` shows no foreign UID marked. Every acknowledged plain
/// EXPUNGE wakes the folder: a message another client marked `\Deleted` in
/// the window may have gone with ours, and the frame count cannot show it
/// (another of ours may have vanished independently). A `UID SEARCH UID`
/// probe then settles each target: gone is a success, still present (another
/// client cleared its `\Deleted` in the window) is a concurrency conflict,
/// and a failed probe leaves every target uncertain.
#[tokio::test]
async fn a_plain_expunge_fallback_wakes_and_probes_each_target() {
    let one = &[3];
    let two = &[3, 4];
    let (outcomes, woke) = destroy_on(
        one,
        Some("* SEARCH 3\r\n"),
        "* 3 EXPUNGE\r\n",
        Some("* SEARCH\r\n"),
    )
    .await;
    assert_eq!(outcomes, vec!["succeeded"]);
    assert!(woke, "every plain EXPUNGE wakes the folder");

    let (outcomes, woke) = destroy_on(
        two,
        Some("* SEARCH 3 4\r\n"),
        "* 3 EXPUNGE\r\n",
        Some("* SEARCH 4\r\n"),
    )
    .await;
    assert_eq!(outcomes, vec!["succeeded", "conflict"]);
    assert!(woke);

    let (outcomes, _) = destroy_on(
        two,
        Some("* SEARCH 3 4\r\n"),
        "* 3 EXPUNGE\r\n* 3 EXPUNGE\r\n",
        None,
    )
    .await;
    assert_eq!(outcomes, vec!["uncertain", "uncertain"]);
}

/// The no-MOVE fallback's intermediate STORE rows reach the account: a row
/// naming a message outside the move wakes the source folder, and the moved
/// message's own echo does not.
#[tokio::test]
async fn a_move_fallback_store_row_naming_another_message_wakes_the_folder() {
    assert!(move_fallback_wakes("* 7 FETCH (UID 9 FLAGS (\\Seen))\r\n").await);
    assert!(!move_fallback_wakes("* 3 FETCH (UID 3 FLAGS (\\Deleted))\r\n").await);
}

/// The fallback's STORE succeeded and its `UID EXPUNGE` was refused: the
/// STORE's row for another message still wakes the folder, carried out of the
/// failed move in `MoveFallbackIncomplete`.
#[tokio::test]
async fn a_failed_move_fallback_keeps_its_store_rows() {
    assert!(
        move_fallback_wakes_on(
            "* 7 FETCH (UID 9 FLAGS (\\Seen))\r\n",
            "TAG NO [CANNOT] refused\r\n"
        )
        .await
    );
    assert!(
        !move_fallback_wakes_on(
            "* 3 FETCH (UID 3 FLAGS (\\Deleted))\r\n",
            "TAG NO [CANNOT] refused\r\n"
        )
        .await
    );
}

/// A native `UID MOVE` that reports a removal and is then refused surrenders
/// the removal; the driver attributes it to the selection it was read in, so
/// the folder is still woken.
#[tokio::test]
async fn a_refused_native_move_still_wakes_on_its_removals() {
    use bifrost_types::{Account, SyncEvent};
    use futures::{FutureExt, StreamExt};

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 MOVE UIDPLUS")).await;
    let account = scripted_account(conn, 1);
    let mut wakes = account
        .scope_wakes()
        .expect("IMAP always offers scope wakes");
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        respond(&mut server, &format!(
            "* FLAGS (\\Seen \\Deleted)\r\n* 7 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [UIDNEXT 10] ok\r\n{} OK [READ-WRITE] done\r\n",
            tag_of(&select),
        )).await;
        let moving = read_line(&mut server).await;
        assert!(
            moving.contains("UID MOVE 3 "),
            "expected MOVE, got {moving}"
        );
        respond(
            &mut server,
            &format!("* 5 EXPUNGE\r\n{} NO [CANNOT] refused\r\n", tag_of(&moving)),
        )
        .await;
        server
    });
    let mut output = crate::account::mutate::mutation_stream(
        account.clone(),
        Box::pin(futures::stream::iter(vec![
            crate::account::encode_object_id(
                &crate::types::MailboxName::new("INBOX").unwrap(),
                crate::types::UidValidity::new(5).expect("nonzero epoch"),
                crate::types::Uid::new(3).unwrap(),
            ),
        ])),
        crate::account::mutate::MutationKind::Move(bifrost_types::MembershipScope::Folder(
            bifrost_types::FolderId("Archive".into()),
        )),
    );
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("stream must make progress")
    {
        if matches!(event, SyncEvent::Done(_)) {
            break;
        }
    }
    let _server = script.await.unwrap();
    assert_eq!(
        wakes.next().now_or_never(),
        Some(Some(crate::account::folder_scope(
            &crate::types::MailboxName::new("INBOX").unwrap()
        )))
    );
}

/// Moves INBOX UID 3 to Archive on a UIDPLUS server without MOVE, answering
/// the fallback's STORE with `untagged` before its tagged OK; reports whether
/// INBOX was woken.
async fn move_fallback_wakes(untagged: &'static str) -> bool {
    move_fallback_wakes_on(untagged, "* 3 EXPUNGE\r\nTAG OK done\r\n").await
}

/// As `move_fallback_wakes`, with the fallback's `UID EXPUNGE` answered by
/// `expunged` (`TAG` stands for its tag).
async fn move_fallback_wakes_on(untagged: &'static str, expunged: &'static str) -> bool {
    use bifrost_types::{Account, SyncEvent};
    use futures::{FutureExt, StreamExt};

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 UIDPLUS")).await;
    let account = scripted_account(conn, 1);
    let mut wakes = account
        .scope_wakes()
        .expect("IMAP always offers scope wakes");
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        respond(&mut server, &format!(
            "* FLAGS (\\Seen \\Deleted)\r\n* 7 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [UIDNEXT 10] ok\r\n{} OK [READ-WRITE] done\r\n",
            tag_of(&select),
        )).await;
        let copy = read_line(&mut server).await;
        assert!(copy.contains("UID COPY 3 "), "expected COPY, got {copy}");
        respond(
            &mut server,
            &format!("{} OK [COPYUID 5 3 20] copied\r\n", tag_of(&copy)),
        )
        .await;
        let store = read_line(&mut server).await;
        assert!(
            store.contains("UID STORE 3 "),
            "expected STORE, got {store}"
        );
        respond(
            &mut server,
            &format!("{untagged}{} OK done\r\n", tag_of(&store)),
        )
        .await;
        let expunge = read_line(&mut server).await;
        assert!(
            expunge.contains("UID EXPUNGE 3"),
            "expected UID EXPUNGE, got {expunge}"
        );
        respond(&mut server, &expunged.replace("TAG", tag_of(&expunge))).await;
        server
    });
    let mut output = crate::account::mutate::mutation_stream(
        account.clone(),
        Box::pin(futures::stream::iter(vec![
            crate::account::encode_object_id(
                &crate::types::MailboxName::new("INBOX").unwrap(),
                crate::types::UidValidity::new(5).expect("nonzero epoch"),
                crate::types::Uid::new(3).unwrap(),
            ),
        ])),
        crate::account::mutate::MutationKind::Move(bifrost_types::MembershipScope::Folder(
            bifrost_types::FolderId("Archive".into()),
        )),
    );
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("stream must make progress")
    {
        if matches!(event, SyncEvent::Done(_)) {
            break;
        }
    }
    let _server = script.await.unwrap();
    match wakes.next().now_or_never() {
        None => false,
        Some(scope) => {
            assert_eq!(
                scope,
                Some(crate::account::folder_scope(
                    &crate::types::MailboxName::new("INBOX").unwrap()
                ))
            );
            true
        }
    }
}

/// Runs one destroy of INBOX UID 3 on a UIDPLUS server whose `UID EXPUNGE`
/// is answered with `untagged` before its tagged OK; reports whether INBOX
/// was woken.
async fn destroy_wakes(untagged: &'static str) -> bool {
    let (outcomes, woke) = destroy_on(&[3], None, untagged, None).await;
    assert_eq!(outcomes, vec!["succeeded"], "the destroy must succeed");
    woke
}

/// Runs one destroy of INBOX `uids`. With `deleted` unset the server offers
/// UIDPLUS and `UID EXPUNGE` is answered with `untagged`; with it set the
/// server lacks UIDPLUS, the fallback's `UID SEARCH DELETED` is answered
/// with `deleted`, its plain `EXPUNGE` with `untagged`, and the `UID SEARCH
/// UID` probe after it with `probe` (`None`: a tagged NO). Reports each UID's
/// outcome in submission order (`succeeded`, `conflict`, `uncertain` or
/// `failed`) and whether INBOX was woken.
async fn destroy_on(
    uids: &'static [u32],
    deleted: Option<&'static str>,
    untagged: &'static str,
    probe: Option<&'static str>,
) -> (Vec<&'static str>, bool) {
    use bifrost_types::{Account, ItemOutcome, SyncEvent};
    use futures::{FutureExt, StreamExt};

    let caps = if deleted.is_some() {
        "IMAP4rev1"
    } else {
        "IMAP4rev1 UIDPLUS"
    };
    let (conn, mut server) = driver_pair(&preauth_greeting(caps)).await;
    let account = scripted_account(conn, 1);
    let mut wakes = account
        .scope_wakes()
        .expect("IMAP always offers scope wakes");
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        respond(&mut server, &format!(
            "* FLAGS (\\Seen \\Deleted)\r\n* 7 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [UIDNEXT 10] ok\r\n{} OK [READ-WRITE] done\r\n",
            tag_of(&select),
        )).await;
        let store = read_line(&mut server).await;
        assert!(store.contains(" UID STORE "), "expected STORE, got {store}");
        respond(&mut server, &format!("{} OK done\r\n", tag_of(&store))).await;
        if let Some(deleted) = deleted {
            let search = read_line(&mut server).await;
            assert!(
                search.ends_with(" UID SEARCH DELETED\r\n"),
                "expected UID SEARCH DELETED, got {search}"
            );
            respond(
                &mut server,
                &format!("{deleted}{} OK done\r\n", tag_of(&search)),
            )
            .await;
        }
        let expunge = read_line(&mut server).await;
        if deleted.is_some() {
            assert_eq!(expunge, format!("{} EXPUNGE\r\n", tag_of(&expunge)));
        } else {
            assert!(
                expunge.contains(" UID EXPUNGE "),
                "expected UID EXPUNGE, got {expunge}"
            );
        }
        respond(
            &mut server,
            &format!("{untagged}{} OK done\r\n", tag_of(&expunge)),
        )
        .await;
        if deleted.is_some() {
            let search = read_line(&mut server).await;
            assert!(
                search.contains(" UID SEARCH UID "),
                "expected the removal probe, got {search}"
            );
            let answer = match probe {
                Some(rows) => format!("{rows}{} OK done\r\n", tag_of(&search)),
                None => format!("{} NO busy\r\n", tag_of(&search)),
            };
            respond(&mut server, &answer).await;
        }
        server
    });
    let mut output = crate::account::mutate::mutation_stream(
        account.clone(),
        Box::pin(futures::stream::iter(
            uids.iter()
                .map(|uid| {
                    crate::account::encode_object_id(
                        &crate::types::MailboxName::new("INBOX").unwrap(),
                        crate::types::UidValidity::new(5).expect("nonzero epoch"),
                        crate::types::Uid::new(*uid).unwrap(),
                    )
                })
                .collect::<Vec<_>>(),
        )),
        crate::account::mutate::MutationKind::Destroy,
    );
    let mut outcomes = Vec::new();
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("stream must make progress")
    {
        if let SyncEvent::Batch(batch) = &event {
            for item in &batch.items {
                outcomes.push(match item {
                    ItemOutcome::Succeeded(_) => "succeeded",
                    ItemOutcome::Uncertain(_) => "uncertain",
                    ItemOutcome::Failed(failed)
                        if matches!(
                            failed.error.kind(),
                            bifrost_types::AccountErrorKind::ConcurrencyConflict
                        ) =>
                    {
                        "conflict"
                    }
                    ItemOutcome::Failed(failed)
                        if bifrost_types::Application::from_leaf(&failed.error)
                            == bifrost_types::Application::Uncertain =>
                    {
                        "uncertain"
                    }
                    _ => "failed",
                });
            }
        }
        if matches!(event, SyncEvent::Done(_)) {
            break;
        }
    }
    assert_eq!(outcomes.len(), uids.len(), "one outcome per destroyed UID");
    let _server = script.await.unwrap();
    let woke = match wakes.next().now_or_never() {
        None => false,
        Some(scope) => {
            assert_eq!(
                scope,
                Some(crate::account::folder_scope(
                    &crate::types::MailboxName::new("INBOX").unwrap()
                ))
            );
            true
        }
    };
    (outcomes, woke)
}

/// Runs one flag mutation on INBOX UID 3 whose STORE is answered with
/// `untagged` before its tagged OK; reports whether INBOX was woken.
async fn store_wakes(untagged: &'static str) -> bool {
    use bifrost_types::{Account, FlagOp, SyncEvent};
    use futures::{FutureExt, StreamExt};

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let mut wakes = account
        .scope_wakes()
        .expect("IMAP always offers scope wakes");
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        respond(&mut server, &format!(
            "* FLAGS (\\Seen)\r\n* 7 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [UIDNEXT 10] ok\r\n{} OK [READ-WRITE] done\r\n",
            tag_of(&select),
        )).await;
        let store = read_line(&mut server).await;
        assert!(
            store.contains("UID STORE 3 "),
            "expected STORE, got {store}"
        );
        respond(
            &mut server,
            &format!("{untagged}{} OK done\r\n", tag_of(&store)),
        )
        .await;
        server
    });
    let mut output = crate::account::mutate::mutation_stream(
        account.clone(),
        Box::pin(futures::stream::iter(vec![
            crate::account::encode_object_id(
                &crate::types::MailboxName::new("INBOX").unwrap(),
                crate::types::UidValidity::new(5).expect("nonzero epoch"),
                crate::types::Uid::new(3).unwrap(),
            ),
        ])),
        crate::account::mutate::MutationKind::Flags(FlagOp::Add(bifrost_types::FlagSet::from([
            "$flagged".to_owned(),
        ]))),
    );
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("stream must make progress")
    {
        if matches!(event, SyncEvent::Done(_)) {
            break;
        }
    }
    let _server = script.await.unwrap();
    match wakes.next().now_or_never() {
        None => false,
        Some(scope) => {
            assert_eq!(
                scope,
                Some(crate::account::folder_scope(
                    &crate::types::MailboxName::new("INBOX").unwrap()
                ))
            );
            true
        }
    }
}

#[tokio::test]
async fn bulk_stop_drains_committed_move_and_skips_the_next_folder() {
    bulk_stop_during_move("IMAP4rev1 MOVE", false).await;
}

#[tokio::test]
async fn bulk_stop_allows_copy_fallback_to_finish_its_own_legs() {
    bulk_stop_during_move("IMAP4rev1 UIDPLUS", true).await;
}

async fn bulk_stop_during_move(capabilities: &str, fallback: bool) {
    use bifrost_types::{
        Account, BulkMutationOutcome, BulkStop, FolderId, ItemOutcome, MembershipScope, SyncEvent,
    };
    use futures::{FutureExt, StreamExt};

    let (conn, mut server) = driver_pair(&preauth_greeting(capabilities)).await;
    let account = scripted_account(conn, 1);
    let stop = BulkStop::default();
    let epoch = crate::types::UidValidity::new(5).unwrap();
    let uid = crate::types::Uid::new(3).unwrap();
    let first = crate::account::encode_object_id(&inbox(), epoch, uid);
    let second = crate::account::encode_object_id(
        &crate::types::MailboxName::new("Later").unwrap(),
        epoch,
        uid,
    );
    let mut output = account.bulk_move(
        Box::pin(futures::stream::iter([second.clone(), first.clone()])),
        stop.clone(),
        MembershipScope::Folder(FolderId("Archive".into())),
    );
    let script = async {
        let select = read_line(&mut server).await;
        assert!(select.contains("SELECT \"INBOX\""), "{select}");
        respond(&mut server, &format!(
            "* FLAGS (\\Seen \\Deleted)\r\n* 3 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [UIDNEXT 4] ok\r\n{} OK [READ-WRITE] done\r\n",
            tag_of(&select),
        )).await;
        let first_leg = read_line(&mut server).await;
        let expected = if fallback {
            "UID COPY 3 "
        } else {
            "UID MOVE 3 "
        };
        assert!(first_leg.contains(expected), "{first_leg}");
        stop.stop();
        respond(
            &mut server,
            &format!("{} OK [COPYUID 5 3 20] done\r\n", tag_of(&first_leg)),
        )
        .await;
        if fallback {
            let store = read_line(&mut server).await;
            assert!(store.contains("UID STORE 3 "), "{store}");
            respond(&mut server, &format!("{} OK done\r\n", tag_of(&store))).await;
            let expunge = read_line(&mut server).await;
            assert!(expunge.contains("UID EXPUNGE 3"), "{expunge}");
            respond(
                &mut server,
                &format!("* 3 EXPUNGE\r\n{} OK done\r\n", tag_of(&expunge)),
            )
            .await;
        }
    };
    let ((), events) = tokio::join!(script, async {
        let mut events = Vec::new();
        while let Some(event) = output.next().await {
            events.push(event);
        }
        events
    });
    assert!(
        matches!(events.as_slice(),
            [SyncEvent::Batch(applied), SyncEvent::Batch(stopped), SyncEvent::Done(None)]
                if matches!(applied.items.as_slice(),
                    [BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(success))] if success.item == first)
                && matches!(stopped.items.as_slice(),
                    [BulkMutationOutcome::StoppedBeforeDispatch(id)] if id == &second)
        ),
        "{events:?}"
    );
    assert!(
        read_line(&mut server).now_or_never().is_none(),
        "the next folder was opened"
    );
}

#[tokio::test]
async fn bulk_close_stops_a_partial_window_parked_on_input() {
    use bifrost_types::{Account, BulkMutationOutcome, BulkStop, FlagOp, FlagSet, SyncEvent};
    use futures::StreamExt;

    let (conn, _server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let id = crate::account::encode_object_id(
        &inbox(),
        crate::types::UidValidity::new(5).unwrap(),
        crate::types::Uid::new(3).unwrap(),
    );
    let (pending_tx, pending_rx) = tokio::sync::oneshot::channel();
    let input = futures::stream::iter([id.clone()]).chain(futures::stream::once(async move {
        let _ = pending_tx.send(());
        std::future::pending().await
    }));
    let output = account.bulk_set_flags(
        Box::pin(input),
        BulkStop::default(),
        FlagOp::Add(FlagSet::from(["$flagged".into()])),
    );
    let ((), events) = tokio::join!(
        async {
            pending_rx.await.unwrap();
            // Close admission is synchronous. Leave pool teardown unpolled so
            // only the submission stop can wake the pending target stream.
            drop(account.close());
        },
        output.collect::<Vec<_>>()
    );
    assert!(
        matches!(events.as_slice(),
            [SyncEvent::Batch(stopped), SyncEvent::Done(None)]
                if matches!(stopped.items.as_slice(),
                    [BulkMutationOutcome::StoppedBeforeDispatch(stopped)] if stopped == &id)
        ),
        "{events:?}"
    );
}

#[tokio::test]
async fn bulk_stop_while_select_is_pending_refuses_the_write() {
    use bifrost_types::{Account, BulkMutationOutcome, BulkStop, FlagOp, FlagSet, SyncEvent};
    use futures::StreamExt;

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let stop = BulkStop::default();
    let id = crate::account::encode_object_id(
        &inbox(),
        crate::types::UidValidity::new(5).unwrap(),
        crate::types::Uid::new(3).unwrap(),
    );
    let output = account.bulk_set_flags(
        Box::pin(futures::stream::iter([id.clone()])),
        stop.clone(),
        FlagOp::Add(FlagSet::from(["$flagged".into()])),
    );
    let script = async {
        let select = read_line(&mut server).await;
        assert!(select.contains("SELECT \"INBOX\""), "{select}");
        stop.stop();
    };
    let ((), events) = tokio::join!(script, output.collect::<Vec<_>>());
    assert!(
        matches!(events.as_slice(),
            [SyncEvent::Batch(stopped), SyncEvent::Done(None)]
                if matches!(stopped.items.as_slice(),
                    [BulkMutationOutcome::StoppedBeforeDispatch(stopped)] if stopped == &id)
        ),
        "{events:?}"
    );
}

#[tokio::test]
async fn bulk_versioned_move_answers_a_target_taken_as_stop_trips() {
    use bifrost_types::{
        Account, BulkMutationOutcome, BulkStop, FolderId, MembershipScope, SyncEvent,
    };
    use futures::StreamExt;

    let (conn, _server) = driver_pair(&preauth_greeting("IMAP4rev1 MOVE")).await;
    let account = std::sync::Arc::new(scripted_account(conn, 1));
    let stop = BulkStop::default();
    let id = crate::account::encode_object_id(
        &inbox(),
        crate::types::UidValidity::new(5).unwrap(),
        crate::types::Uid::new(3).unwrap(),
    );
    let stopped = stop.clone();
    let handed_off = id.clone();
    let input = futures::stream::once(async move {
        stopped.stop();
        handed_off.into()
    });
    let events = account
        .bulk_move_if_version(
            Box::pin(input),
            stop,
            MembershipScope::Folder(FolderId("Archive".into())),
        )
        .collect::<Vec<_>>()
        .await;
    assert!(
        matches!(events.as_slice(),
            [SyncEvent::Batch(batch), SyncEvent::Done(None)]
                if matches!(batch.items.as_slice(),
                    [BulkMutationOutcome::StoppedBeforeDispatch(stopped)] if stopped == &id)
        ),
        "{events:?}"
    );
}

#[tokio::test]
async fn bulk_stop_publishes_store_conflict_before_expunge_verdict() {
    use bifrost_types::{Account, BulkMutationOutcome, BulkStop, ItemOutcome, SyncEvent};
    use futures::StreamExt;

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 CONDSTORE UIDPLUS")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let stop = BulkStop::default();
    let epoch = crate::types::UidValidity::new(5).unwrap();
    let entry = account.folders.get(&inbox()).unwrap();
    for uid in [1, 2] {
        entry
            .record_modseq(epoch, uid, crate::types::ModSeq::new(99).unwrap())
            .unwrap();
    }
    let [applied, conflict] = [1, 2].map(|uid| {
        crate::account::encode_object_id(&inbox(), epoch, crate::types::Uid::new(uid).unwrap())
    });
    let mut output = account.bulk_destroy(
        Box::pin(futures::stream::iter([applied.clone(), conflict.clone()])),
        stop.clone(),
    );
    let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
    let script = async {
        let select = read_line(&mut server).await;
        respond(&mut server, &format!(
            "{SELECT_PREAMBLE}* 2 EXISTS\r\n* OK [UIDVALIDITY 5] ok\r\n* OK [HIGHESTMODSEQ 100] ok\r\n{} OK [READ-WRITE] selected\r\n",
            tag_of(&select),
        )).await;
        let store = read_line(&mut server).await;
        assert!(
            store.contains("UID STORE 1:2 (UNCHANGEDSINCE 99)"),
            "{store}"
        );
        stop.stop();
        respond(
            &mut server,
            &format!("{} OK [MODIFIED 2] partial\r\n", tag_of(&store)),
        )
        .await;
        let expunge = read_line(&mut server).await;
        assert!(expunge.contains("UID EXPUNGE 1\r\n"), "{expunge}");
        seen_rx.await.unwrap();
        respond(
            &mut server,
            &format!("* 1 EXPUNGE\r\n{} OK done\r\n", tag_of(&expunge)),
        )
        .await;
    };
    let ((), events) = tokio::join!(script, async {
        let first = output.next().await;
        assert!(
            matches!(first,
                Some(SyncEvent::Batch(batch)) if matches!(batch.items.as_slice(),
                    [BulkMutationOutcome::Outcome(ItemOutcome::Failed(failure))] if failure.item == conflict)
            ),
            "the STORE conflict is final before EXPUNGE answers"
        );
        seen_tx.send(()).unwrap();
        output.collect::<Vec<_>>().await
    });
    assert!(
        matches!(events.as_slice(),
            [SyncEvent::Batch(batch), SyncEvent::Done(None)] if matches!(batch.items.as_slice(),
                [BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(success))] if success.item == applied)
        ),
        "{events:?}"
    );
}

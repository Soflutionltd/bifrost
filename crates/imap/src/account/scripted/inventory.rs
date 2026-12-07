use super::test_support::*;
use bifrost_types::{Account, InventoryEvent};
use futures::StreamExt;

/// The generation every script below selects INBOX under (`UIDVALIDITY 5`).
fn epoch_five() -> bifrost_types::IdentityGeneration {
    bifrost_types::IdentityGeneration(5u32.to_be_bytes().to_vec())
}

async fn bounded_inventory(uidnext: Option<u32>, fail_last: bool, split: bool) {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let observed = account.clone();
    let (first_seen, mut first_page) = tokio::sync::oneshot::channel();
    let mut first_seen = Some(first_seen);
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(select.contains("EXAMINE"), "{select}");
        let next = uidnext
            .map(|n| format!("* OK [UIDNEXT {n}] next\r\n"))
            .unwrap_or_default();
        respond(&mut server, &format!("* FLAGS (\\Seen)\r\n* 2 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] epoch\r\n{next}{} OK selected\r\n", tag_of(&select))).await;
        if uidnext.is_none() {
            let search = read_line(&mut server).await;
            assert!(search.contains("UID SEARCH ALL"), "{search}");
            respond(
                &mut server,
                &format!("* SEARCH 1 65537\r\n{} OK found\r\n", tag_of(&search)),
            )
            .await;
        }
        // The band 2:65537 goes out as contiguous FETCH commands of 8,192
        // UIDs from the top, the first holding UID 65537 and the others
        // finding nothing. Then band 1.
        let mut top = 65_537_u32;
        loop {
            let fetch = read_line(&mut server).await;
            assert!(fetch.contains("UID FETCH "), "{fetch}");
            if top >= 2 {
                let bottom = top.saturating_sub(8_191).max(2);
                assert!(
                    fetch.contains(&format!("UID FETCH {bottom}:{top} ")),
                    "{fetch}"
                );
                top = bottom - 1;
            }
            let uid = if fetch.contains("UID FETCH 1 ") {
                1
            } else if fetch.contains(":65537 ") {
                65537
            } else {
                respond(&mut server, &format!("{} OK fetched\r\n", tag_of(&fetch))).await;
                continue;
            };
            assert!(
                observed
                    .folders
                    .get(&crate::types::MailboxName::new("INBOX").unwrap())
                    .unwrap()
                    .cursor()
                    .is_none()
            );
            if uid == 1 {
                (&mut first_page).await.unwrap();
            }
            if fail_last && uid == 1 {
                respond(&mut server, &format!("{} NO refused\r\n", tag_of(&fetch))).await;
            } else {
                let extra = if split && uid == 65537 {
                    "* 2 FETCH (UID 1 FLAGS (\\Seen))\r\n* 1 FETCH (UID 65537 RFC822.SIZE 123)\r\n"
                } else {
                    ""
                };
                respond(
                    &mut server,
                    &format!(
                        "* 1 FETCH (UID {uid} FLAGS (\\Seen))\r\n{extra}{} OK fetched\r\n",
                        tag_of(&fetch)
                    ),
                )
                .await;
            }
            if uid == 1 {
                break;
            }
        }
        server
    });
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let mut stream = account.inventory_stream(crate::account::folder_scope(&folder));
    let mut pages = 0;
    let mut done = false;
    let mut terminated = false;
    while let Some(event) = stream.next().await {
        match event {
            InventoryEvent::Batch(page) => {
                pages += 1;
                // Every page names the selection it was read on, and that is
                // the generation its ids classify to.
                assert_eq!(page.identity, Some(epoch_five()));
                for item in &page.items {
                    assert_eq!(
                        account.identity_generation(&item.id),
                        Some((crate::account::membership_scope(&folder), epoch_five()))
                    );
                }
                assert_eq!(page.items.len(), 1);
                if pages == 1 {
                    if split {
                        assert_eq!(page.items[0].fingerprint.size, Some(123));
                    }
                    assert_eq!(
                        page.items[0].id,
                        crate::account::encode_object_id(&folder, nz(5), nz(65537),)
                    );
                    assert!(page.checkpoint.offered().is_none());
                    assert!(account.folders.get(&folder).unwrap().cursor().is_none());
                    first_seen.take().unwrap().send(()).unwrap();
                } else {
                    assert!(page.checkpoint.offered().is_some());
                }
            }
            InventoryEvent::Done(completion) => {
                assert!(completion.checkpoint.offered().is_some());
                assert_eq!(completion.identity, Some(epoch_five()));
                let Some(bifrost_types::Checkpoint::Change(cursor)) =
                    completion.checkpoint.offered()
                else {
                    panic!("a full walk ends on a change cursor");
                };
                assert_eq!(account.cursor_identity(cursor), Some(epoch_five()));
                done = true;
            }
            InventoryEvent::Terminated(_) => terminated = true,
            _ => {}
        }
    }
    let _server = script.await.unwrap();
    assert_eq!(done, !fail_last);
    assert_eq!(terminated, fail_last);
    assert_eq!(pages, if fail_last { 1 } else { 2 });
    let cursor = account.folders.get(&folder).unwrap().cursor();
    assert_eq!(cursor.is_some(), !fail_last);
    if let Some(crate::account::FolderCursor::Basic { known_uids, .. }) = cursor {
        assert_eq!(known_uids, crate::account::UidSet::from_numbers([1, 65537]));
    }
}

/// A MODSEQ folder's walk checkpoints each band it completes, carrying the
/// band's position; an interrupted walk resumed from that checkpoint walks
/// only the bands below it, and ends on the ORIGINAL selection's cursor with
/// every UID either pass walked, so the first changes pass reads the walked
/// prefix's changes from where the walk began.
#[tokio::test]
async fn an_interrupted_modseq_walk_resumes_below_its_acknowledged_band() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 CONDSTORE")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let script = tokio::spawn(async move {
        let mut fetches = Vec::new();
        // First walk: band 2:65537 answers (UID 65537 in its top FETCH, the
        // band's other FETCH commands find nothing), band 1 is refused.
        // Resumed walk: only band 1, under a newer MODSEQ.
        for (modseq, refuse_band_one) in [(10, true), (12, false)] {
            loop {
                let line = read_line(&mut server).await;
                if line.contains("EXAMINE") || line.contains("SELECT") {
                    respond(&mut server, &format!("* FLAGS (\\Seen)\r\n* 2 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT 65538] next\r\n* OK [HIGHESTMODSEQ {modseq}] modseq\r\n{} OK selected\r\n", tag_of(&line))).await;
                    continue;
                }
                assert!(line.contains("UID FETCH"), "{line}");
                fetches.push(line.clone());
                let band_one = line.contains("UID FETCH 1 ");
                let answer = if band_one && refuse_band_one {
                    None
                } else if band_one {
                    Some(1)
                } else if line.contains(":65537 ") {
                    Some(65537)
                } else {
                    respond(&mut server, &format!("{} OK fetched\r\n", tag_of(&line))).await;
                    continue;
                };
                match answer {
                    Some(uid) => {
                        respond(
                            &mut server,
                            &format!(
                                "* 1 FETCH (UID {uid} FLAGS (\\Seen) MODSEQ (3))\r\n{} OK fetched\r\n",
                                tag_of(&line)
                            ),
                        )
                        .await;
                    }
                    None => {
                        respond(&mut server, &format!("{} NO refused\r\n", tag_of(&line))).await;
                    }
                }
                if band_one {
                    break;
                }
            }
        }
        fetches
    });

    let mut stream = account.inventory_stream(crate::account::folder_scope(&folder));
    let mut position = None;
    while let Some(event) = stream.next().await {
        match event {
            InventoryEvent::Batch(page) => {
                if let Some(bifrost_types::Checkpoint::Change(cursor)) = page.checkpoint.offered() {
                    position = Some(cursor.clone());
                }
            }
            InventoryEvent::Done(_) => panic!("the walk was refused before its last band"),
            _ => {}
        }
    }
    let position = position.expect("the completed band offers a resume position");
    assert!(account.is_inventory_cursor(&position));
    assert_eq!(account.cursor_identity(&position), Some(epoch_five()));
    assert!(account.folders.get(&folder).unwrap().cursor().is_none());

    let mut resumed = account
        .inventory_resume_stream(position)
        .expect("a MODSEQ position resumes");
    let mut finished = None;
    while let Some(event) = resumed.next().await {
        if let InventoryEvent::Done(completion) = event {
            finished = completion.checkpoint.offered().cloned();
        }
    }
    let fetches = script.await.unwrap();
    // The resumed walk asks for band 1 alone.
    let band_one = fetches
        .iter()
        .position(|fetch| fetch.contains("UID FETCH 1 "))
        .expect("the first walk reached band 1");
    assert_eq!(fetches.len(), band_one + 2, "{fetches:?}");
    assert!(
        fetches[band_one + 1].contains("UID FETCH 1 "),
        "{fetches:?}"
    );
    let Some(bifrost_types::Checkpoint::Change(cursor)) = finished else {
        panic!("the resumed walk ends on a change cursor");
    };
    assert_eq!(
        crate::account::envelope::decode_cursor(&cursor).expect("a change cursor"),
        crate::account::FolderCursor::Condstore {
            uidvalidity: crate::types::UidValidity::new(5).unwrap(),
            modseq: crate::types::ModSeq::new(10).unwrap(),
            known_uids: crate::account::UidSet::from_numbers([1, 65537]),
        },
        "the original selection's MODSEQ, and both passes' UIDs"
    );
}

/// On a one-session account, a user's open queued while a backfill walk's
/// FETCH is on the wire gets the session before the walk's next FETCH; the
/// walk then takes it back, reselects, and finishes on its original cursor.
#[tokio::test]
async fn a_backfill_walk_hands_its_only_session_to_a_queued_open() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 CONDSTORE")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let served = std::sync::Arc::new(AtomicBool::new(false));
    let script_served = std::sync::Arc::clone(&served);
    let (first_fetch, first_fetch_seen) = tokio::sync::oneshot::channel();
    let (open_queued, mut open_queued_seen) = tokio::sync::oneshot::channel::<()>();
    let script = tokio::spawn(async move {
        let mut first_fetch = Some(first_fetch);
        let mut fetches = 0;
        // The reselection after the handoff reports a newer MODSEQ, which
        // the walk's cursor must not adopt.
        let mut modseq = 10;
        loop {
            let line = read_line(&mut server).await;
            if line.contains("EXAMINE") || line.contains("SELECT") {
                respond(&mut server, &format!("* FLAGS (\\Seen)\r\n* 2 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT 65538] next\r\n* OK [HIGHESTMODSEQ {modseq}] modseq\r\n{} OK selected\r\n", tag_of(&line))).await;
                modseq = 12;
                continue;
            }
            assert!(line.contains("UID FETCH"), "{line}");
            fetches += 1;
            if let Some(seen) = first_fetch.take() {
                seen.send(()).unwrap();
                (&mut open_queued_seen).await.unwrap();
            } else if fetches == 2 {
                assert!(
                    script_served.load(Ordering::SeqCst),
                    "the walk sent its next FETCH before the queued open ran"
                );
            }
            let row = if line.contains(":65537 ") {
                "* 1 FETCH (UID 65537 FLAGS (\\Seen) MODSEQ (3))\r\n"
            } else if line.contains("UID FETCH 1 ") {
                "* 2 FETCH (UID 1 FLAGS (\\Seen) MODSEQ (3))\r\n"
            } else {
                ""
            };
            respond(
                &mut server,
                &format!("{row}{} OK fetched\r\n", tag_of(&line)),
            )
            .await;
            if line.contains("UID FETCH 1 ") {
                return server;
            }
        }
    });
    let stream = {
        let _walk = bifrost_types::WorkClass::Backfill.enter();
        account.inventory_stream(crate::account::folder_scope(&folder))
    };
    let events = tokio::spawn(stream.collect::<Vec<_>>());
    first_fetch_seen.await.unwrap();
    let pool = std::sync::Arc::clone(&account.pool);
    let open = tokio::spawn(async move { pool.checkout_any().await });
    while !account.pool.interactive_waiting() {
        tokio::task::yield_now().await;
    }
    open_queued.send(()).unwrap();
    let opened = open.await.unwrap().expect("the open is handed the session");
    served.store(true, Ordering::SeqCst);
    drop(opened);
    let events = events.await.unwrap();
    let _server = script.await.unwrap();
    let Some(InventoryEvent::Done(completion)) = events.last() else {
        panic!("the walk finished: {events:?}");
    };
    let Some(bifrost_types::Checkpoint::Change(cursor)) = completion.checkpoint.offered() else {
        panic!("a full walk ends on a change cursor");
    };
    assert_eq!(
        crate::account::envelope::decode_cursor(cursor).expect("a change cursor"),
        crate::account::FolderCursor::Condstore {
            uidvalidity: crate::types::UidValidity::new(5).unwrap(),
            modseq: crate::types::ModSeq::new(10).unwrap(),
            known_uids: crate::account::UidSet::from_numbers([1, 65537]),
        },
    );
}

#[tokio::test]
async fn inventory_descending_bands_delay_cursor_until_complete() {
    bounded_inventory(Some(65538), false, false).await;
}

#[tokio::test]
async fn inventory_descending_bands_search_for_missing_uidnext() {
    bounded_inventory(None, false, false).await;
}

#[tokio::test]
async fn inventory_descending_bands_failure_never_commits_partial_cursor() {
    bounded_inventory(Some(65538), true, false).await;
}

#[tokio::test]
async fn sticky_inventory_folds_split_rows_and_rejects_another_bands_uid() {
    bounded_inventory(Some(65538), false, true).await;
}

async fn partition_inventory(epoch: u32, sticky: bool, uidnext: bool, fail: bool) {
    use bifrost_types::{CoverageDomain, InventoryPartition, InventoryPartitioning, UidWindow};
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let scope = crate::account::folder_scope(&folder);
    assert_eq!(
        account.inventory_partitioning(&scope),
        InventoryPartitioning::Full
    );
    let prior = crate::account::FolderCursor::Basic {
        uidvalidity: nz(5),
        uidnext: Some(nz(100)),
        known_uids: crate::account::UidSet::from_numbers([1, 99]),
    };
    account.folders.set_cursor(&folder, prior.clone());
    let partition = InventoryPartition::Uid(UidWindow::new(epoch, 90, 100).unwrap());
    let domain = CoverageDomain::for_partition(scope.clone(), &partition);
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(select.contains("EXAMINE"), "{select}");
        let next = if uidnext {
            "* OK [UIDNEXT 101] next\r\n"
        } else {
            ""
        };
        let nonsticky = if sticky {
            ""
        } else {
            "* OK [UIDNOTSTICKY] temporary\r\n"
        };
        respond(&mut server, &format!("* FLAGS (\\Seen)\r\n* 2 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] epoch\r\n{next}{nonsticky}{} OK selected\r\n", tag_of(&select))).await;
        if epoch == 5 && sticky {
            let fetch = read_line(&mut server).await;
            assert!(fetch.contains("UID FETCH 90:99 "), "{fetch}");
            let status = if fail { "NO refused" } else { "OK fetched" };
            respond(&mut server, &format!("* 1 FETCH (UID 1 FLAGS ())\r\n* 2 FETCH (UID 99 FLAGS (\\Seen))\r\n{} {status}\r\n", tag_of(&fetch))).await;
        }
        server
    });
    let mut stream = account.inventory_partition_stream(scope.clone(), partition);
    let mut done = false;
    let mut terminated = false;
    let mut ids = Vec::new();
    while let Some(event) = stream.next().await {
        match event {
            InventoryEvent::Batch(page) => {
                assert_eq!(page.coverage.domain, domain);
                assert!(page.checkpoint.offered().is_none());
                ids.extend(page.items.into_iter().map(|item| item.id));
            }
            InventoryEvent::Done(completion) => {
                assert_eq!(completion.coverage.domain, domain);
                assert!(completion.checkpoint.offered().is_none());
                done = true;
            }
            InventoryEvent::Terminated(error) => {
                if epoch != 5 || !sticky {
                    assert!(matches!(
                        error.kind(),
                        bifrost_types::AccountErrorKind::SyncState(_)
                    ));
                }
                terminated = true;
            }
            _ => {}
        }
    }
    let _server = script.await.unwrap();
    let success = epoch == 5 && sticky && !fail;
    assert_eq!(done, success);
    assert_eq!(terminated, !success);
    assert_eq!(account.folders.get(&folder).unwrap().cursor(), Some(prior));
    assert_eq!(ids.len(), usize::from(success));
    assert_eq!(
        account.inventory_partitioning(&scope),
        if sticky && uidnext {
            InventoryPartitioning::UidRange {
                max_uid: Some(100),
                uid_validity: 5,
            }
        } else {
            InventoryPartitioning::Full
        }
    );
}

#[tokio::test]
async fn inventory_partition_window_does_not_commit_cursor() {
    partition_inventory(5, true, true, false).await;
}

#[tokio::test]
async fn inventory_partition_epoch_mismatch_is_refused() {
    partition_inventory(6, true, true, false).await;
}

#[tokio::test]
async fn inventory_partition_nonsticky_is_refused_and_plans_full() {
    partition_inventory(5, false, true, false).await;
}

#[tokio::test]
async fn inventory_partition_missing_uidnext_plans_full() {
    partition_inventory(5, true, false, false).await;
}

#[tokio::test]
async fn inventory_partition_failed_fetch_has_no_completion() {
    partition_inventory(5, true, true, true).await;
}

#[tokio::test]
async fn inventory_partition_empty_windows_validate_epoch_without_fetch() {
    use bifrost_types::{InventoryPartition, UidWindow};
    for (from, to) in [(0, 0), (0, 1), (100, 100), (4294967296, 4294967296)] {
        let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
        let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
        let script = tokio::spawn(async move {
            let select = read_line(&mut server).await;
            respond(&mut server, &format!("* FLAGS ()\r\n* 0 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT 1] next\r\n{} OK selected\r\n", tag_of(&select))).await;
            server
        });
        let scope = crate::account::folder_scope(&crate::types::MailboxName::new("INBOX").unwrap());
        let events = account
            .inventory_partition_stream(
                scope.clone(),
                InventoryPartition::Uid(UidWindow::new(5, from, to).unwrap()),
            )
            .collect::<Vec<_>>()
            .await;
        let _server = script.await.unwrap();
        assert_eq!(events.len(), 1);
        // An empty walk still names its selection on the completion.
        let InventoryEvent::Done(completion) = &events[0] else {
            panic!("an empty window completes");
        };
        assert_eq!(completion.identity, Some(epoch_five()));
        assert_eq!(
            account.inventory_partitioning(&scope),
            bifrost_types::InventoryPartitioning::UidRange {
                max_uid: Some(0),
                uid_validity: 5
            }
        );
    }
}

/// A non-sticky walk's baseline comes from `UID SEARCH ALL`; an ESEARCH
/// answer carrying a result option the client does not model (`PARTIAL`
/// naming UID 65537, which the `ALL` omits) is not complete membership, so
/// the walk fails before any FETCH instead of publishing a baseline missing
/// a live message.
#[tokio::test]
async fn inventory_nonsticky_walk_refuses_a_search_answer_with_an_unmodelled_option() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let scope = crate::account::folder_scope(&folder);
    let script = async {
        let select = read_line(&mut server).await;
        respond(
            &mut server,
            &format!(
                "* FLAGS (\\Seen)\r\n* 2 EXISTS\r\n* 0 RECENT\r\n\
                 * OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT 65538] next\r\n\
                 * NO [UIDNOTSTICKY] temporary\r\n{} OK selected\r\n",
                tag_of(&select)
            ),
        )
        .await;
        let search = read_line(&mut server).await;
        assert!(search.contains("UID SEARCH ALL"), "{search}");
        respond(
            &mut server,
            &format!(
                "* ESEARCH UID ALL 1 COUNT 1 PARTIAL (1:1 65537)\r\n{} OK found\r\n",
                tag_of(&search)
            ),
        )
        .await;
        let unexpected = read_line(&mut server).await;
        panic!("an incomplete membership answer was acted on: {unexpected}");
    };
    let events = tokio::select! {
        events = account.inventory_stream(scope).collect::<Vec<_>>() => events,
        () = script => unreachable!("server script awaits any unexpected command"),
    };
    assert!(
        matches!(events.as_slice(), [InventoryEvent::Terminated(_)]),
        "expected the walk to fail without a page, got {events:?}"
    );
}

#[tokio::test]
async fn inventory_full_nonsticky_walk_fetches_all_uids_in_one_selection() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let scope = crate::account::folder_scope(&folder);
    let script = async {
        let select = read_line(&mut server).await;
        assert!(select.contains("EXAMINE"), "{select}");
        respond(
            &mut server,
            &format!(
                "* FLAGS (\\Seen)\r\n* 2 EXISTS\r\n* 0 RECENT\r\n\
                 * OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT 65538] next\r\n\
                 * NO [UIDNOTSTICKY] temporary\r\n{} OK selected\r\n",
                tag_of(&select)
            ),
        )
        .await;
        let search = read_line(&mut server).await;
        assert!(search.contains("UID SEARCH ALL"), "{search}");
        respond(
            &mut server,
            &format!("* SEARCH 1 65537\r\n{} OK found\r\n", tag_of(&search)),
        )
        .await;
        let fetch = read_line(&mut server).await;
        assert!(fetch.contains("UID FETCH 1,65537 "), "{fetch}");
        respond(
            &mut server,
            &format!(
                "* 1 FETCH (UID 1 FLAGS ())\r\n* 2 FETCH (UID 65537 FLAGS (\\Seen))\r\n{} OK fetched\r\n",
                tag_of(&fetch)
            ),
        )
        .await;
        let unexpected = read_line(&mut server).await;
        panic!("full inventory sent an extra command: {unexpected}");
    };
    let events = tokio::select! {
        events = account.inventory_stream(scope).collect::<Vec<_>>() => events,
        () = script => unreachable!("server script awaits any unexpected command"),
    };
    let [
        InventoryEvent::Batch(page),
        InventoryEvent::Done(completion),
    ] = events.as_slice()
    else {
        panic!("expected one page and completion, got {events:?}");
    };
    // No retained slot at a single-session cap: the walk runs on its own
    // selection and mints under a one-shot generation, never the wire epoch,
    // so no later selection of the folder (sticky or not) admits its ids.
    let decoded: Vec<_> = page
        .items
        .iter()
        .map(|item| {
            crate::account::decode_object_id(&item.id, bifrost_types::AccountOperation::Hydrate)
                .unwrap()
        })
        .collect();
    assert_eq!(
        decoded.iter().map(|id| id.uid.get()).collect::<Vec<_>>(),
        [65537, 1]
    );
    assert!(
        decoded
            .iter()
            .all(|id| id.held.is_some() && id.uidvalidity == nz(5))
    );
    assert_ne!(completion.identity, Some(epoch_five()));
    let Some(bifrost_types::Checkpoint::Change(cursor)) = completion.checkpoint.offered() else {
        panic!("a full walk ends on a change cursor");
    };
    assert_eq!(completion.identity, account.cursor_identity(cursor));
    assert!(account.folders.get(&folder).unwrap().cursor().is_some());
}

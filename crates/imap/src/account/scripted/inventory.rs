use super::test_support::*;
use bifrost_types::{Account, InventoryEvent};
use futures::StreamExt;

/// The generation every script below selects INBOX under (`UIDVALIDITY 5`).
/// An inventory position or rebaseline cursor of another message view (here
/// the unknown view of state written before views were recorded) is refused
/// with a scoped restart before any command: resuming or repairing it would
/// keep the old view's ids under a same-generation repair, where a fresh walk
/// announces the new view's generation and retires them. The position stays
/// recognised as a position, so the engine keeps routing it as inventory.
#[tokio::test]
async fn positions_and_repairs_of_another_view_restart_without_wire_io() {
    use crate::account::envelope::{
        InventoryProgress, encode_cursor_in, encode_inventory_progress,
    };
    let (conn, server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    drop(server);
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let scope = crate::account::folder_scope(&inbox());
    let base = crate::account::FolderCursor::Condstore {
        uidvalidity: nz(5),
        modseq: crate::types::ModSeq::new(9).unwrap(),
        known_uids: crate::account::UidSet::from_numbers([1]),
    };
    let restarts = |error: &bifrost_types::AccountError| {
        matches!(
            error.recovery(),
            bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(_))
        )
    };
    let position = encode_inventory_progress(
        scope.clone(),
        &InventoryProgress {
            view: None,
            base: base.clone(),
            next_ceiling: 1,
        },
    );
    assert!(account.is_inventory_cursor(&position));
    let events = tokio::time::timeout(
        Duration::from_secs(5),
        account
            .inventory_resume_stream(position)
            .expect("still a position")
            .collect::<Vec<_>>(),
    )
    .await
    .expect("the refusal needs no wire");
    assert!(
        matches!(events.as_slice(), [InventoryEvent::Terminated(error)] if restarts(error)),
        "{events:?}"
    );
    let repair = encode_cursor_in(scope, None, &base);
    let error = account
        .rebaseline_domain(&repair)
        .expect_err("a cursor of unknown view is not repaired");
    assert!(restarts(&error), "{error:?}");
    let events = tokio::time::timeout(
        Duration::from_secs(5),
        account.rebaseline_stream(&repair).collect::<Vec<_>>(),
    )
    .await
    .expect("the refusal needs no wire");
    assert!(
        matches!(events.as_slice(), [InventoryEvent::Terminated(error)] if restarts(error)),
        "{events:?}"
    );
}

/// UIDVALIDITY 5 in the Legacy view scripted accounts negotiate: the 0xFE
/// marker, the view code, then the UIDVALIDITY big-endian.
fn epoch_five() -> bifrost_types::IdentityGeneration {
    let mut bytes = vec![0xfe, 1];
    bytes.extend_from_slice(&5u32.to_be_bytes());
    bifrost_types::IdentityGeneration(bytes)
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

/// A consumer that reads one page and then awaits a background checkout
/// (a hydration) before polling the walk again gets the only session: the
/// walk gives it back as soon as a page meets a full channel, whatever
/// class is queued.
#[tokio::test]
async fn a_walk_blocked_on_its_consumer_gives_its_only_session_to_background_work() {
    // More pages than the 64-page channel holds besides the one consumed.
    const LAST: u32 = 12_000;
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 CONDSTORE")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let script = tokio::spawn(async move {
        loop {
            let line = read_line(&mut server).await;
            if line.contains("EXAMINE") || line.contains("SELECT") {
                respond(&mut server, &format!("* FLAGS (\\Seen)\r\n* {LAST} EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT {}] next\r\n* OK [HIGHESTMODSEQ 10] modseq\r\n{} OK selected\r\n", LAST + 1, tag_of(&line))).await;
                continue;
            }
            assert!(line.contains("UID FETCH "), "{line}");
            let range = line
                .split_whitespace()
                .skip_while(|word| *word != "FETCH")
                .nth(1)
                .expect("a UID range");
            let (lo, hi) = range.split_once(':').expect("a UID range");
            let (lo, hi): (u32, u32) = (lo.parse().unwrap(), hi.parse().unwrap());
            let mut rows = String::new();
            for uid in lo..=hi {
                rows.push_str(&format!(
                    "* {uid} FETCH (UID {uid} FLAGS (\\Seen) MODSEQ (3))\r\n"
                ));
            }
            respond(
                &mut server,
                &format!("{rows}{} OK fetched\r\n", tag_of(&line)),
            )
            .await;
            if lo == 1 {
                return server;
            }
        }
    });
    let mut stream = {
        let _walk = bifrost_types::WorkClass::Backfill.enter();
        account.inventory_stream(crate::account::folder_scope(&folder))
    };
    assert!(matches!(
        stream.next().await,
        Some(InventoryEvent::Batch(_))
    ));
    // The consumer now awaits a hydration's checkout without draining.
    let pool = std::sync::Arc::clone(&account.pool);
    let mut hydration = Box::pin(
        bifrost_types::WorkClass::Backfill.scope(async move { pool.checkout_any().await }),
    );
    let mut granted = None;
    for _ in 0..100_000 {
        if let std::task::Poll::Ready(result) = futures::poll!(&mut hydration) {
            granted = Some(result);
            break;
        }
        tokio::task::yield_now().await;
    }
    let held = granted
        .expect("the hydration was handed the walk's session")
        .expect("checkout succeeds");
    drop(held);
    let events = stream.collect::<Vec<_>>().await;
    let _server = script.await.unwrap();
    let rows: usize = events
        .iter()
        .map(|event| match event {
            InventoryEvent::Batch(page) => page.items.len(),
            _ => 0,
        })
        .sum();
    assert_eq!(rows + 128, LAST as usize);
    assert!(matches!(events.last(), Some(InventoryEvent::Done(_))));
}

/// The one-shot UIDNOTSTICKY walk cannot give its selection up, so it never
/// waits on its consumer holding it: what the channel cannot take is kept,
/// the session goes back after the last FETCH, and a stalled consumer's
/// hydration gets it then, with every row still delivered in order.
#[tokio::test]
async fn a_one_shot_walk_spills_rather_than_hold_its_session_for_its_consumer() {
    const LAST: u32 = 12_000;
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(select.contains("EXAMINE"), "{select}");
        respond(&mut server, &format!("* FLAGS (\\Seen)\r\n* {LAST} EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT {}] next\r\n* NO [UIDNOTSTICKY] temporary\r\n{} OK selected\r\n", LAST + 1, tag_of(&select))).await;
        let search = read_line(&mut server).await;
        assert!(search.contains("UID SEARCH ALL"), "{search}");
        let listed: Vec<String> = (1..=LAST).map(|uid| uid.to_string()).collect();
        respond(
            &mut server,
            &format!(
                "* SEARCH {}\r\n{} OK found\r\n",
                listed.join(" "),
                tag_of(&search)
            ),
        )
        .await;
        loop {
            let line = read_line(&mut server).await;
            assert!(line.contains("UID FETCH "), "{line}");
            let range = line
                .split_whitespace()
                .skip_while(|word| *word != "FETCH")
                .nth(1)
                .expect("a UID range");
            let (lo, hi) = range.split_once(':').expect("a UID range");
            let (lo, hi): (u32, u32) = (lo.parse().unwrap(), hi.parse().unwrap());
            let mut rows = String::new();
            for uid in lo..=hi {
                rows.push_str(&format!("* {uid} FETCH (UID {uid} FLAGS (\\Seen))\r\n"));
            }
            respond(
                &mut server,
                &format!("{rows}{} OK fetched\r\n", tag_of(&line)),
            )
            .await;
            if lo == 1 {
                return server;
            }
        }
    });
    let mut stream = {
        let _walk = bifrost_types::WorkClass::Backfill.enter();
        account.inventory_stream(crate::account::folder_scope(&folder))
    };
    let first = stream.next().await;
    let Some(InventoryEvent::Batch(first)) = first else {
        panic!("a first page: {first:?}");
    };
    let pool = std::sync::Arc::clone(&account.pool);
    let mut hydration = Box::pin(
        bifrost_types::WorkClass::Backfill.scope(async move { pool.checkout_any().await }),
    );
    let mut granted = None;
    for _ in 0..100_000 {
        if let std::task::Poll::Ready(result) = futures::poll!(&mut hydration) {
            granted = Some(result);
            break;
        }
        tokio::task::yield_now().await;
    }
    drop(
        granted
            .expect("the hydration was handed the walk's session")
            .expect("checkout succeeds"),
    );
    let mut uids: Vec<u32> = first.items.iter().map(|item| uid_of(&item.id)).collect();
    let events = stream.collect::<Vec<_>>().await;
    let _server = script.await.unwrap();
    for event in &events {
        if let InventoryEvent::Batch(page) = event {
            uids.extend(page.items.iter().map(|item| uid_of(&item.id)));
        }
    }
    assert!(matches!(events.last(), Some(InventoryEvent::Done(_))));
    assert_eq!(uids, (1..=LAST).rev().collect::<Vec<_>>());
}

/// An account SELECT on a session still selected on another mailbox, on a
/// server that does not promise `[CLOSED]`, leaves that mailbox first.
#[tokio::test]
async fn an_account_select_unselects_the_previous_mailbox_on_a_legacy_server() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 UNSELECT")).await;
    let selecting = conn.select("Archive", std::time::Duration::from_secs(5));
    let answer = async {
        let line = read_line(&mut server).await;
        respond(&mut server, &format!("* FLAGS ()\r\n* 0 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 7] v\r\n{} OK selected\r\n", tag_of(&line))).await;
    };
    let (selected, ()) = tokio::join!(selecting, answer);
    selected.unwrap();
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let script = tokio::spawn(async move {
        let unselect = read_line(&mut server).await;
        assert!(unselect.contains("UNSELECT"), "{unselect}");
        respond(&mut server, &format!("{} OK done\r\n", tag_of(&unselect))).await;
        let select = read_line(&mut server).await;
        assert!(select.contains("EXAMINE"), "{select}");
        respond(&mut server, &format!("* FLAGS (\\Seen)\r\n* 0 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT 1] next\r\n{} OK selected\r\n", tag_of(&select))).await;
        server
    });
    let events = account
        .inventory_stream(crate::account::folder_scope(&folder))
        .collect::<Vec<_>>()
        .await;
    let _server = script.await.unwrap();
    assert!(
        matches!(events.last(), Some(InventoryEvent::Done(_))),
        "{events:?}"
    );
}

fn uid_of(id: &bifrost_types::ObjectId) -> u32 {
    crate::account::decode_object_id(id, bifrost_types::AccountOperation::Hydrate)
        .unwrap()
        .message
        .uid
        .get()
}

#[tokio::test]
async fn inventory_descending_bands_delay_cursor_until_complete() {
    bounded_inventory(Some(65538), false, false).await;
}

#[tokio::test]
async fn inventory_descending_bands_search_for_missing_uidnext() {
    bounded_inventory(None, false, false).await;
}

async fn inventory_esearch_ceiling(answer: &str, fallback: bool, expected_uid: Option<u32>) {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 ESEARCH")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let walk = account
        .inventory_stream(crate::account::folder_scope(&folder))
        .collect::<Vec<_>>();
    let script = async {
        let select = read_line(&mut server).await;
        assert!(select.contains("EXAMINE"), "{select}");
        respond(
            &mut server,
            &format!(
                "{SELECT_PREAMBLE}* {} EXISTS\r\n* OK [UIDVALIDITY 5] epoch\r\n{} OK selected\r\n",
                u8::from(expected_uid.is_some()),
                tag_of(&select),
            ),
        )
        .await;
        let search = read_line(&mut server).await;
        let tag = tag_of(&search);
        assert_eq!(
            search.trim_end(),
            format!("{tag} UID SEARCH RETURN (MAX) ALL")
        );
        respond(
            &mut server,
            &format!("* ESEARCH (TAG \"{tag}\") UID{answer}\r\n{tag} OK found\r\n"),
        )
        .await;
        if fallback {
            let search = read_line(&mut server).await;
            let tag = tag_of(&search);
            assert_eq!(search.trim_end(), format!("{tag} UID SEARCH ALL"));
            respond(&mut server, &format!("* SEARCH 7\r\n{tag} OK found\r\n")).await;
        }
        if let Some(uid) = expected_uid {
            let fetch = read_line(&mut server).await;
            assert!(
                fetch.starts_with(&format!("{} UID FETCH 1:{uid} ", tag_of(&fetch))),
                "{fetch}"
            );
            respond(
                &mut server,
                &format!(
                    "* 1 FETCH (UID {uid} FLAGS (\\Seen))\r\n{} OK fetched\r\n",
                    tag_of(&fetch)
                ),
            )
            .await;
        }
        let unexpected = read_line(&mut server).await;
        panic!("unexpected command after establishing the inventory ceiling: {unexpected}");
    };
    let events = tokio::select! {
        biased;
        () = script => unreachable!(),
        events = walk => events,
    };
    assert!(
        matches!(events.last(), Some(InventoryEvent::Done(_))),
        "{events:?}"
    );
    let uids: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            InventoryEvent::Batch(page) => Some(&page.items),
            _ => None,
        })
        .flatten()
        .map(|item| uid_of(&item.id))
        .collect();
    assert_eq!(uids.as_slice(), expected_uid.as_slice());
}

#[tokio::test]
async fn inventory_esearch_max_sets_the_missing_uidnext_ceiling() {
    inventory_esearch_ceiling(" MAX 11", false, Some(11)).await;
}

#[tokio::test]
async fn inventory_esearch_empty_max_needs_no_fallback_or_fetch() {
    inventory_esearch_ceiling("", false, None).await;
}

#[tokio::test]
async fn inventory_esearch_contradictory_max_falls_back_to_plain_search() {
    inventory_esearch_ceiling(" MAX 11 COUNT 0", true, Some(7)).await;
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
    let partition =
        InventoryPartition::Uid(UidWindow::new(account.wire_view(), epoch, 90, 100).unwrap());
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
                view: account.wire_view(),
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
                InventoryPartition::Uid(UidWindow::new(account.wire_view(), 5, from, to).unwrap()),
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
                view: account.wire_view(),
                uid_validity: 5
            }
        );
    }
}

/// A UID window planned in another message view is refused before any wire
/// command, as a folder-scoped restart: under one UIDVALIDITY a view may hide
/// mail another view shows (RFC 6855 Section 7), so running it here could
/// complete its range while omitting messages the planning view saw.
#[tokio::test]
async fn inventory_partition_of_another_view_is_refused_before_select() {
    use bifrost_types::{ImapMessageView, InventoryPartition, UidWindow};
    let (conn, server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    // No server: a walk that reached the wire would fail with a transport
    // error, not the restart asserted below.
    drop(server);
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let own = account.wire_view();
    let other = [
        ImapMessageView::Legacy,
        ImapMessageView::Rev2,
        ImapMessageView::Accept,
    ]
    .into_iter()
    .find(|view| *view != own)
    .unwrap();
    let scope = crate::account::folder_scope(&crate::types::MailboxName::new("INBOX").unwrap());
    let events = account
        .inventory_partition_stream(
            scope.clone(),
            InventoryPartition::Uid(UidWindow::new(other, 5, 1, 100).unwrap()),
        )
        .collect::<Vec<_>>()
        .await;
    let [InventoryEvent::Terminated(error)] = events.as_slice() else {
        panic!("expected one refusal, got {events:?}");
    };
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::SyncState(
            bifrost_types::SyncStateErrorKind::CursorInvalid
        )
    );
    assert_eq!(
        error.scope(),
        Some(&bifrost_types::ErrorScope::Cursor(scope))
    );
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

/// UID 2 arrives after S0, is staged by repair, and disappears before live
/// polling. Only a continuation based on R can remove the staged sighting.
#[tokio::test]
async fn rebaseline_replays_deletion_of_new_sighting() {
    use bifrost_types::{Checkpoint, PageCheckpoint};

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(select.contains("EXAMINE"), "{select}");
        respond(&mut server, &format!(
            "{SELECT_PREAMBLE}* 2 EXISTS\r\n* OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT 3] next\r\n{} OK selected\r\n",
            tag_of(&select),
        )).await;
        let fetch = read_line(&mut server).await;
        assert!(fetch.contains("UID FETCH 1:2 "), "{fetch}");
        respond(&mut server, &format!(
            "* 1 FETCH (UID 1 FLAGS ())\r\n* 2 FETCH (UID 2 FLAGS (\\Seen))\r\n{} OK fetched\r\n",
            tag_of(&fetch),
        )).await;

        // The live selection, issued only after repair Done, sees the
        // expunge. UIDNEXT stays at 3 because UIDs cannot be reused.
        let select = read_line(&mut server).await;
        assert!(select.contains("EXAMINE"), "{select}");
        respond(&mut server, &format!(
            "{SELECT_PREAMBLE}* 1 EXISTS\r\n* OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT 3] next\r\n{} OK selected\r\n",
            tag_of(&select),
        )).await;
        let search = read_line(&mut server).await;
        assert!(search.contains("UID SEARCH ALL"), "{search}");
        respond(
            &mut server,
            &format!("* SEARCH 1\r\n{} OK found\r\n", tag_of(&search)),
        )
        .await;
        server
    });

    let installed = cursor_for(&crate::account::FolderCursor::Basic {
        uidvalidity: nz(5),
        uidnext: crate::types::Uid::new(2),
        known_uids: crate::account::UidSet::from_numbers([1]),
    });
    let domain = account.rebaseline_domain(&installed).unwrap();
    assert_eq!(
        domain,
        bifrost_types::RebaselineDomain::ImapFolder {
            folder: bifrost_types::FolderId(inbox().account_id()),
            generation: epoch_five(),
        }
    );
    let events = account
        .rebaseline_stream(&installed)
        .collect::<Vec<_>>()
        .await;
    let seen = crate::account::encode_object_id(&inbox(), nz(5), nz(2));
    assert!(
        events.iter().any(|event| matches!(
            event,
            InventoryEvent::Batch(page) if page.items.iter().any(|entry| entry.id == seen)
        )),
        "{events:?}"
    );
    for event in &events {
        if let InventoryEvent::Batch(page) = event {
            assert_eq!(page.checkpoint, PageCheckpoint::None);
            assert_eq!(page.identity, Some(epoch_five()));
        }
    }
    let Some(InventoryEvent::Done(done)) = events.last() else {
        panic!("repair did not finish: {events:?}");
    };
    assert_eq!(done.identity, Some(epoch_five()));
    let PageCheckpoint::Advance(Checkpoint::Change(rebased)) = &done.checkpoint else {
        panic!("repair did not offer a change cursor: {done:?}");
    };
    assert_eq!(account.rebaseline_domain(rebased).unwrap(), domain);

    let events = collect_changes(account, rebased.clone()).await;
    let survivor = crate::account::encode_object_id(&inbox(), nz(5), nz(1));
    let labels = change_labels(&events);
    assert!(labels.contains(&(seen.0, "removed")), "{events:?}");
    assert!(labels.contains(&(survivor.0, "updated")), "{events:?}");
    assert!(matches!(
        events.last(),
        Some(
            bifrost_types::SyncEvent::Done(Some(_))
                | bifrost_types::SyncEvent::CaughtUp {
                    checkpoint: Some(_),
                    ..
                }
        )
    ));
    let _server = script.await.unwrap();
}
/// A member expunged before its FETCH can no longer be accounted for at
/// SELECT, so this walk cannot certify a complete repair.
#[tokio::test]
async fn rebaseline_refuses_torn_membership() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_sync_account(conn, 1, false, None, inbox_registry());
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(select.contains("EXAMINE"), "{select}");
        respond(&mut server, &format!(
            "{SELECT_PREAMBLE}* 2 EXISTS\r\n* OK [UIDVALIDITY 5] epoch\r\n* OK [UIDNEXT 3] next\r\n{} OK selected\r\n",
            tag_of(&select),
        )).await;
        let fetch = read_line(&mut server).await;
        assert!(fetch.contains("UID FETCH 1:2 "), "{fetch}");
        respond(
            &mut server,
            &format!(
                "* 1 FETCH (UID 1 FLAGS ())\r\n{} OK fetched\r\n",
                tag_of(&fetch),
            ),
        )
        .await;
        server
    });
    let installed = cursor_for(&crate::account::FolderCursor::Basic {
        uidvalidity: nz(5),
        uidnext: crate::types::Uid::new(2),
        known_uids: crate::account::UidSet::from_numbers([1]),
    });
    let events = account
        .rebaseline_stream(&installed)
        .collect::<Vec<_>>()
        .await;
    assert!(
        matches!(events.as_slice(), [InventoryEvent::Terminated(_)]),
        "{events:?}"
    );
    let _server = script.await.unwrap();
}

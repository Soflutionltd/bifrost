//! A folder whose UIDs are not sticky is served from a retained selection:
//! walked, polled, read and expired there, without the reselection that would
//! renumber it.

use super::test_support::*;
use bifrost_types::{Account, Change, ChangeCursor, InventoryEvent, ObjectId, SyncEvent};
use futures::StreamExt;

const CAPS: &str = "IMAP4rev1 UNSELECT";

/// One session's server end, serving any folder as a mailbox that renumbers
/// at every SELECT or EXAMINE: each answers a new UIDVALIDITY and
/// `NO [UIDNOTSTICKY]`. Within a selection the mailbox holds `messages`
/// (UID and flag list), which the test may change between polls. Every
/// command line is recorded.
#[derive(Clone)]
struct Renumbering {
    lines: Arc<std::sync::Mutex<Vec<String>>>,
    messages: Arc<std::sync::Mutex<Vec<(u32, &'static str)>>>,
    epoch: Arc<std::sync::atomic::AtomicU32>,
    /// Answer UID FETCH with rows that carry no UID.
    unattributed: Arc<std::sync::atomic::AtomicBool>,
    /// Follow each solicited row with a FLAGS-only row for the same UID and
    /// an unsolicited one for a UID nobody asked for.
    extra_rows: Arc<std::sync::atomic::AtomicBool>,
    /// Refuse read-write SELECT (the account may read the folder only).
    read_only: Arc<std::sync::atomic::AtomicBool>,
    sticky: Arc<std::sync::atomic::AtomicBool>,
    missing: Arc<std::sync::atomic::AtomicBool>,
    oversized_search: Arc<std::sync::atomic::AtomicBool>,
    unselect_gate: Option<Arc<tokio::sync::Notify>>,
}

impl Renumbering {
    fn new() -> Self {
        Self {
            lines: Arc::default(),
            messages: Arc::new(std::sync::Mutex::new(vec![(1, "\\Seen"), (2, "")])),
            epoch: Arc::new(std::sync::atomic::AtomicU32::new(10)),
            unattributed: Arc::default(),
            extra_rows: Arc::default(),
            read_only: Arc::default(),
            sticky: Arc::default(),
            missing: Arc::default(),
            oversized_search: Arc::default(),
            unselect_gate: None,
        }
    }

    fn serve(&self, mut server: tokio::io::DuplexStream) -> tokio::task::JoinHandle<()> {
        let this = self.clone();
        tokio::spawn(async move {
            loop {
                let Some(line) = line_or_eof(&mut server).await else {
                    return;
                };
                this.lines.lock().unwrap().push(line.clone());
                let tag = tag_of(&line).to_owned();
                let reply = if line.contains(" SELECT ")
                    && this.read_only.load(std::sync::atomic::Ordering::SeqCst)
                {
                    format!("{tag} NO [NOPERM] read access only\r\n")
                } else if line.contains(" SELECT ") || line.contains(" EXAMINE ") {
                    if this.missing.load(std::sync::atomic::Ordering::SeqCst) {
                        format!("{tag} NO [NONEXISTENT] mailbox gone\r\n")
                    } else {
                        let epoch = this.epoch.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let count = this.messages.lock().unwrap().len();
                        let marker = if this.sticky.load(std::sync::atomic::Ordering::SeqCst) {
                            ""
                        } else {
                            "* NO [UIDNOTSTICKY] renumbered\r\n"
                        };
                        let next = if this
                            .oversized_search
                            .load(std::sync::atomic::Ordering::SeqCst)
                        {
                            ""
                        } else {
                            "* OK [UIDNEXT 9] next\r\n"
                        };
                        format!(
                            "{SELECT_PREAMBLE}* {count} EXISTS\r\n* OK [UIDVALIDITY {epoch}] epoch\r\n\
                             {next}{marker}{tag} OK selected\r\n"
                        )
                    }
                } else if line.contains(" UID SEARCH ") {
                    let oversized = this
                        .oversized_search
                        .load(std::sync::atomic::Ordering::SeqCst);
                    if oversized && line.contains(" UID SEARCH ALL") {
                        format!(
                            "* ESEARCH (TAG \"{tag}\") UID ALL 1:1000001\r\n{tag} OK searched\r\n"
                        )
                    } else {
                        let band = oversized.then(|| {
                            let (_, tail) = line.split_once(" UID SEARCH UID ").unwrap();
                            let (lo, hi) = tail.trim().split_once(':').unwrap();
                            lo.parse::<u32>().unwrap()..=hi.parse::<u32>().unwrap()
                        });
                        let uids: Vec<String> = this
                            .messages
                            .lock()
                            .unwrap()
                            .iter()
                            .filter(|(uid, _)| band.as_ref().is_none_or(|band| band.contains(uid)))
                            .map(|(uid, _)| uid.to_string())
                            .collect();
                        let ids = uids.join(" ");
                        let space = if ids.is_empty() { "" } else { " " };
                        format!("* SEARCH{space}{ids}\r\n{tag} OK searched\r\n")
                    }
                } else if line.contains(" UID FETCH ") {
                    let mut out = String::new();
                    let bare = this.unattributed.load(std::sync::atomic::Ordering::SeqCst);
                    for (seq, (uid, flags)) in this.messages.lock().unwrap().iter().enumerate() {
                        if bare {
                            out.push_str(&format!("* {} FETCH (FLAGS ({flags}))\r\n", seq + 1));
                        } else {
                            out.push_str(&format!(
                                "* {} FETCH (UID {uid} FLAGS ({flags}))\r\n",
                                seq + 1
                            ));
                        }
                        if this.extra_rows.load(std::sync::atomic::Ordering::SeqCst) {
                            out.push_str(&format!(
                                "* {} FETCH (UID {uid} FLAGS ({flags}))\r\n",
                                seq + 1
                            ));
                        }
                    }
                    if this.extra_rows.load(std::sync::atomic::Ordering::SeqCst) {
                        out.push_str("* 9 FETCH (UID 99 FLAGS (\\Seen))\r\n");
                    }
                    format!("{out}{tag} OK fetched\r\n")
                } else if line.contains(" AUTHENTICATE ") {
                    format!("{tag} OK [CAPABILITY {CAPS}] done\r\n")
                } else if line.contains(" UNSELECT") {
                    if let Some(gate) = &this.unselect_gate {
                        gate.notified().await;
                    }
                    format!("{tag} OK unselected\r\n")
                } else if line.contains(" LOGOUT") {
                    respond(&mut server, &format!("* BYE bye\r\n{tag} OK out\r\n")).await;
                    return;
                } else {
                    format!("{tag} OK done\r\n")
                };
                respond(&mut server, &reply).await;
            }
        })
    }

    fn selections(&self) -> usize {
        self.lines
            .lock()
            .unwrap()
            .iter()
            .filter(|line| line.contains(" SELECT ") || line.contains(" EXAMINE "))
            .count()
    }

    fn saw(&self, needle: &str) -> bool {
        self.lines
            .lock()
            .unwrap()
            .iter()
            .any(|line| line.contains(needle))
    }
}

/// One CRLF-terminated line, or `None` once the account closed its end.
async fn line_or_eof(server: &mut tokio::io::DuplexStream) -> Option<String> {
    use tokio::io::AsyncReadExt;
    let mut line = Vec::new();
    loop {
        match server.read_u8().await {
            Ok(byte) => {
                line.push(byte);
                if line.ends_with(b"\r\n") {
                    return Some(String::from_utf8_lossy(&line).into_owned());
                }
            }
            Err(_) => return None,
        }
    }
}

fn mailboxes(names: &[&str]) -> Vec<crate::types::MailboxInfo> {
    names
        .iter()
        .map(|folder| crate::types::MailboxInfo {
            name: name(folder),
            delimiter: Some('/'),
            ..Default::default()
        })
        .collect()
}

/// An account with `pool_cap` sessions (no push), so `pool_cap - 1` retained
/// slots, whose primed session and any dialed one are served by `server`.
async fn account(pool_cap: usize, folders: &[&str], server: &Renumbering) -> ImapAccount {
    let (conn, peer) = driver_pair(&preauth_greeting(CAPS)).await;
    server.serve(peer);
    let (connector, mut dials) =
        crate::account::test_support::scripted_connector(vec![SESSION_GREETING.to_vec(); 4]);
    let dialed = server.clone();
    tokio::spawn(async move {
        while let Some(peer) = dials.servers.recv().await {
            dialed.serve(peer);
        }
    });
    let mut parts = crate::account::test_support::scripted_account_parts_from(
        conn,
        crate::account::test_support::scripted_account_config(pool_cap),
        connector,
    );
    parts.folders = Arc::new(FolderRegistry::from_list(mailboxes(folders)));
    ImapAccount::new(parts)
}

async fn inventory(account: &ImapAccount, folder: &str) -> (Vec<ObjectId>, ChangeCursor) {
    let scope = crate::account::folder_scope(&crate::types::MailboxName::new(folder).unwrap());
    let events = tokio::time::timeout(
        Duration::from_secs(5),
        account.inventory_stream(scope).collect::<Vec<_>>(),
    )
    .await
    .expect("inventory must finish");
    let mut ids = Vec::new();
    let mut cursor = None;
    for event in events {
        match event {
            InventoryEvent::Batch(page) => ids.extend(page.items.into_iter().map(|item| item.id)),
            InventoryEvent::Done(completion) => {
                let Some(bifrost_types::Checkpoint::Change(change)) =
                    completion.checkpoint.offered()
                else {
                    panic!("a full walk ends on a change cursor");
                };
                assert_eq!(
                    completion.identity,
                    account.cursor_identity(change),
                    "the completion is stamped with its cursor's generation"
                );
                cursor = Some(change.clone());
            }
            other => panic!("unexpected inventory event: {other:?}"),
        }
    }
    (ids, cursor.expect("a completion"))
}

async fn changes(account: &ImapAccount, cursor: ChangeCursor) -> Vec<SyncEvent<Change>> {
    tokio::time::timeout(
        Duration::from_secs(5),
        account.changes_stream(cursor).collect::<Vec<_>>(),
    )
    .await
    .expect("changes must finish")
}

fn done_cursor(events: &[SyncEvent<Change>]) -> ChangeCursor {
    events
        .iter()
        .find_map(|event| match event {
            SyncEvent::Done(Some(bifrost_types::Checkpoint::Change(cursor))) => {
                Some(cursor.clone())
            }
            _ => None,
        })
        .unwrap_or_else(|| panic!("expected a completed poll, got {events:?}"))
}

/// The whole point of retention: a folder that renumbers at every selection
/// is walked once, then polled and read across operations in that same
/// selection. Its ids and cursor keep one generation, so the engine's
/// lineage does not begin again on each poll, and a message the walk handed
/// out can still be opened.
#[tokio::test]
async fn a_renumbering_folder_is_walked_polled_and_read_in_one_retained_selection() {
    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    let (ids, cursor) = inventory(&account, "INBOX").await;
    assert_eq!(ids.len(), 2);
    assert!(
        ids.iter().all(|id| id.0.starts_with("imap3:")),
        "the walk mints held ids: {ids:?}"
    );
    let generation = account.cursor_identity(&cursor).expect("a held generation");
    for id in &ids {
        assert_eq!(
            account.identity_generation(id).map(|(_, g)| g),
            Some(generation.clone())
        );
    }
    // The ordinary EXAMINE discovered the renumbering; the retained SELECT
    // replaced it before anything was minted.
    let after_walk = server.selections();
    assert_eq!(after_walk, 2);

    // A flag change elsewhere surfaces as an update of the same id.
    server.messages.lock().unwrap()[1].1 = "\\Flagged";
    let events = changes(&account, cursor).await;
    let updated: Vec<&ObjectId> = events
        .iter()
        .filter_map(|event| match event {
            SyncEvent::Batch(batch) => Some(batch.items.iter()),
            _ => None,
        })
        .flatten()
        .map(|change| match change {
            Change::ObjectChange(change) => &change.id,
            other => panic!("only the flag change is a delta: {other:?}"),
        })
        .collect();
    let uid_two = ids
        .iter()
        .find(|id| id.0.ends_with(":2"))
        .expect("the walk delivered UID 2");
    assert_eq!(updated, vec![uid_two]);
    let next = done_cursor(&events);
    assert_eq!(account.cursor_identity(&next), Some(generation.clone()));

    // The next poll, with nothing changed, is empty and keeps the generation.
    let quiet = changes(&account, next).await;
    assert_eq!(
        account.cursor_identity(&done_cursor(&quiet)),
        Some(generation)
    );

    // A message the walk handed out opens in the same selection.
    let hydrated = crate::account::get::get_stream(
        account.clone(),
        Box::pin(futures::stream::iter([ids[0].clone()])),
        bifrost_types::Projection::FlagsOnly,
    )
    .collect::<Vec<_>>()
    .await;
    assert!(
        hydrated.iter().any(|event| matches!(
            event,
            SyncEvent::Batch(batch)
                if batch.items.iter().any(|item| matches!(item, bifrost_types::ItemOutcome::Succeeded(_)))
        )),
        "the held id hydrates: {hydrated:?}"
    );
    assert_eq!(
        server.selections(),
        after_walk,
        "polls and reads never reselect the folder"
    );
    account.close().await.unwrap();
}

/// Expiry ends a generation for good: the poll that held its cursor asks for
/// a restart, and an id it minted is refused as stale rather than read from
/// whatever a new selection numbers the same.
#[tokio::test]
async fn imap_mechanical_expired_generation_restarts_even_if_mailbox_is_gone() {
    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    let (ids, cursor) = inventory(&account, "INBOX").await;
    account.retained.barrier(&inbox(), Some('/')).await;
    assert!(
        server.saw(" UNSELECT"),
        "expiry brings the session off the folder"
    );
    assert!(
        account
            .retained
            .current(&inbox(), account.folders.get(&inbox()).as_ref())
            .is_none()
    );
    let events = changes(&account, cursor).await;
    let [SyncEvent::Terminated(error)] = events.as_slice() else {
        panic!("expected a stale-generation termination, got {events:?}");
    };
    assert_eq!(
        error.recovery(),
        &bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(
            crate::account::folder_scope(&inbox())
        ))
    );
    server
        .missing
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let selects = server.selections();
    let outcomes = hydrate_flags(&account, vec![ids[0].clone()]).await;
    let [bifrost_types::ItemOutcome::Failed(failure)] = outcomes.as_slice() else {
        panic!("an expired id has a known failure: {outcomes:?}");
    };
    assert_eq!(failure.item, ids[0]);
    assert_eq!(
        failure.error.recovery(),
        &bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(
            crate::account::folder_scope(&inbox())
        ))
    );
    assert_eq!(server.selections(), selects);
    account.close().await.unwrap();
}

async fn hydrate_flags(
    account: &ImapAccount,
    ids: Vec<ObjectId>,
) -> Vec<bifrost_types::ItemOutcome<bifrost_types::HydratedObject>> {
    crate::account::get::get_stream(
        account.clone(),
        Box::pin(futures::stream::iter(ids)),
        bifrost_types::Projection::FlagsOnly,
    )
    .flat_map(|event| match event {
        SyncEvent::Batch(batch) => futures::stream::iter(batch.items),
        SyncEvent::Done(_) => futures::stream::iter(Vec::new()),
        other => panic!("unexpected hydration event: {other:?}"),
    })
    .collect()
    .await
}

fn wire_id(epoch: u32) -> ObjectId {
    crate::account::envelope::encode_object_id(
        &inbox(),
        crate::types::UidValidity::new(epoch).unwrap(),
        crate::types::Uid::new(1).unwrap(),
    )
}

#[tokio::test]
async fn imap_mechanical_stale_wire_id_skips_selection() {
    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    inventory(&account, "INBOX").await;
    let selects = server.selections();
    let outcomes = hydrate_flags(&account, vec![wire_id(10)]).await;
    assert!(
        matches!(outcomes.as_slice(), [bifrost_types::ItemOutcome::Failed(failure)]
            if matches!(failure.error.kind(), bifrost_types::AccountErrorKind::SyncState(
                bifrost_types::SyncStateErrorKind::CursorInvalid))),
        "{outcomes:?}"
    );
    assert_eq!(server.selections(), selects);
    account.close().await.unwrap();
}

#[tokio::test]
async fn imap_mechanical_stale_wire_partition_skips_selection() {
    use bifrost_types::{InventoryPartition, UidWindow};

    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    inventory(&account, "INBOX").await;
    let selects = server.selections();
    let scope = crate::account::folder_scope(&inbox());
    let events = account
        .inventory_partition_stream(
            scope.clone(),
            InventoryPartition::Uid(UidWindow::new(account.wire_view(), 10, 1, 3).unwrap()),
        )
        .collect::<Vec<_>>()
        .await;
    let [InventoryEvent::Terminated(error)] = events.as_slice() else {
        panic!("stale partition must fail: {events:?}");
    };
    assert_eq!(
        error.recovery(),
        &bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(scope))
    );
    assert_eq!(server.selections(), selects);
    account.close().await.unwrap();
}

async fn mixed_ids(account: &ImapAccount, server: &Renumbering) -> Vec<ObjectId> {
    let (ids, _) = inventory(account, "INBOX").await;
    server
        .sticky
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut conn = account.checkout_for_folder(&inbox()).await.unwrap();
    let selected = account
        .select_folder(&mut conn, &inbox(), crate::account::SelectPurpose::Read)
        .await
        .unwrap();
    assert!(!selected.mailbox.uid_not_sticky);
    let uidvalidity = selected.mailbox.uid_validity.unwrap().get();
    drop(conn);
    // Allow an ordinary SELECT to reuse the UIDVALIDITY the sticky
    // mailbox just reported, as a sticky mailbox does across selections.
    server
        .epoch
        .store(uidvalidity, std::sync::atomic::Ordering::SeqCst);
    vec![ids[0].clone(), wire_id(uidvalidity)]
}

#[tokio::test]
async fn imap_mechanical_live_held_and_wire_ids_both_hydrate() {
    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    let expected = mixed_ids(&account, &server).await;
    let outcomes = hydrate_flags(&account, expected.clone()).await;
    let actual: Vec<_> = outcomes
        .into_iter()
        .map(|outcome| match outcome {
            bifrost_types::ItemOutcome::Succeeded(success) => success.item,
            other => panic!("both generations can be read: {other:?}"),
        })
        .collect();
    assert_eq!(actual, expected);
    account.close().await.unwrap();
}

#[tokio::test]
async fn imap_mechanical_live_held_and_wire_ids_both_mutate() {
    use bifrost_types::{FlagOp, FlagSet, ItemOutcome};

    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    let expected = mixed_ids(&account, &server).await;
    let actual = account
        .bulk_set_flags(
            Box::pin(futures::stream::iter(expected.clone())),
            bifrost_types::BulkStop::default(),
            FlagOp::Add(FlagSet::from(["\\Seen".into()])),
        )
        .flat_map(|event| match event {
            SyncEvent::Batch(batch) => futures::stream::iter(batch.items),
            SyncEvent::Done(_) => futures::stream::iter(Vec::new()),
            other => panic!("unexpected mutation event: {other:?}"),
        })
        .map(|outcome| match outcome {
            bifrost_types::BulkMutationOutcome::Outcome(ItemOutcome::Succeeded(success)) => {
                success.item
            }
            other => panic!("both generations can be updated: {other:?}"),
        })
        .collect::<Vec<_>>()
        .await;
    assert_eq!(actual, expected);
    account.close().await.unwrap();
}

#[tokio::test]
async fn imap_mechanical_oversized_esearch_recovers_inventory_and_held_poll() {
    use std::sync::atomic::Ordering;

    for (pool_cap, sticky) in [(2, false), (1, false), (1, true)] {
        let server = Renumbering::new();
        server.oversized_search.store(true, Ordering::SeqCst);
        server.sticky.store(sticky, Ordering::SeqCst);
        let account = account(pool_cap, &["INBOX"], &server).await;
        // The compact result can exceed the expansion limit even when
        // messages disappear before the subsequent band searches.
        let (ids, cursor) = inventory(&account, "INBOX").await;
        assert_eq!(ids.len(), 2);
        assert!(server.saw(" UID SEARCH UID "));
        if pool_cap == 2 {
            server.messages.lock().unwrap().pop();
            let events = changes(&account, cursor).await;
            done_cursor(&events);
            assert!(
                events.iter().any(|event| matches!(event,
                    SyncEvent::Batch(batch) if batch.items.iter().any(|change| matches!(change,
                        Change::ScopeChange(bifrost_types::ScopeChange {
                            kind: bifrost_types::ScopeChangeKind::Removed, ..
                        })
                    ))
                )),
                "{events:?}"
            );
        }
        account.close().await.unwrap();
    }
}

/// Capacity is first come: a second renumbering folder that finds no free
/// slot is walked the way it was before retention, and never takes the
/// first folder's selection away.
#[tokio::test]
async fn a_folder_without_a_free_slot_does_not_evict_a_retained_one() {
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX"], &server).await;
    let (inbox_ids, inbox_cursor) = inventory(&account, "INBOX").await;
    let held = account.cursor_identity(&inbox_cursor);
    let (archive_ids, archive_cursor) = inventory(&account, "Archive").await;
    let archive = crate::types::MailboxName::new("Archive").unwrap();
    assert!(
        account
            .retained
            .current(&archive, account.folders.get(&archive).as_ref())
            .is_none(),
        "no slot: Archive is not retained"
    );
    assert_ne!(
        account.cursor_identity(&archive_cursor),
        held,
        "the fallback walk never mints under the retained generation: {archive_ids:?}"
    );
    assert!(inbox_ids.iter().all(|id| id.0.starts_with("imap3:")));
    let events = changes(&account, inbox_cursor).await;
    assert_eq!(account.cursor_identity(&done_cursor(&events)), held);
    account.close().await.unwrap();
}

/// A folder the account may read but not write is still retained, on a
/// read-only selection, so the messages its walk hands out stay readable.
#[tokio::test]
async fn a_read_only_folder_is_retained_on_its_examine() {
    let server = Renumbering::new();
    server
        .read_only
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let account = account(2, &["INBOX"], &server).await;
    let (ids, cursor) = inventory(&account, "INBOX").await;
    let entry = account.folders.get(&inbox());
    assert!(
        account.retained.current(&inbox(), entry.as_ref()).is_some(),
        "the EXAMINE is retained"
    );
    let selections = server.selections();
    let events = changes(&account, cursor).await;
    let _ = done_cursor(&events);
    let hydrated = crate::account::get::get_stream(
        account.clone(),
        Box::pin(futures::stream::iter([ids[0].clone()])),
        bifrost_types::Projection::FlagsOnly,
    )
    .collect::<Vec<_>>()
    .await;
    assert!(
        hydrated.iter().any(|event| matches!(
            event,
            SyncEvent::Batch(batch)
                if batch.items.iter().any(|item| matches!(item, bifrost_types::ItemOutcome::Succeeded(_)))
        )),
        "{hydrated:?}"
    );
    assert_eq!(server.selections(), selections, "no reselection");
    // A write is refused before its first command: no STORE (or a move's
    // COPY) reaches the read-only selection.
    let destroyed = crate::account::mutate::mutation_stream(
        account.clone(),
        Box::pin(futures::stream::iter([ids[0].clone()])),
        crate::account::mutate::MutationKind::Destroy,
    )
    .collect::<Vec<_>>()
    .await;
    assert!(
        destroyed.iter().all(|event| !matches!(
            event,
            SyncEvent::Batch(batch)
                if batch.items.iter().any(|item| matches!(item, bifrost_types::ItemOutcome::Succeeded(_)))
        )),
        "{destroyed:?}"
    );
    assert!(!server.saw(" UID STORE "), "nothing written");
    account.close().await.unwrap();
}

/// A checked-out ordinary session still leaves its share of the budget
/// ordinary. The other session can retain the folder and mint readable ids.
#[tokio::test]
async fn retention_claims_while_the_other_session_is_busy() {
    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    let busy = account.pool.checkout_any().await.unwrap();
    let (ids, _) = inventory(&account, "INBOX").await;
    assert!(!ids.is_empty());
    assert!(retained(&account, "INBOX"));
    drop(busy);
    account.close().await.unwrap();
}

/// The search names what is in the folder; a flags FETCH whose rows cannot
/// be attributed to a UID proves nothing gone. Reading their absence as an
/// expunge would delete the messages from the consumer and re-add them a
/// poll later.
#[tokio::test]
async fn a_poll_whose_flag_rows_name_no_uid_removes_nothing() {
    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    let (_, cursor) = inventory(&account, "INBOX").await;
    server
        .unattributed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let events = changes(&account, cursor).await;
    let removed: Vec<&Change> = events
        .iter()
        .filter_map(|event| match event {
            SyncEvent::Batch(batch) => Some(batch.items.iter()),
            _ => None,
        })
        .flatten()
        .filter(|change| {
            matches!(
                change,
                Change::ScopeChange(bifrost_types::ScopeChange {
                    kind: bifrost_types::ScopeChangeKind::Removed,
                    ..
                })
            )
        })
        .collect();
    assert!(removed.is_empty(), "{removed:?}");
    let Some(FolderCursor::Held { known_uids, .. }) =
        crate::account::decode_cursor(&done_cursor(&events)).ok()
    else {
        panic!("the poll keeps a Held cursor");
    };
    assert_eq!(known_uids, UidSet::from_numbers([1, 2]));
    account.close().await.unwrap();
}

/// The retained walk shares its session, which also carries rows nobody asked
/// for: a repeat for a UID already answered and a UID outside the request.
/// Each message is one record, and nothing unasked enters the baseline.
#[tokio::test]
async fn a_retained_walk_publishes_one_record_per_requested_uid() {
    let server = Renumbering::new();
    server
        .extra_rows
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let account = account(2, &["INBOX"], &server).await;
    let (ids, cursor) = inventory(&account, "INBOX").await;
    let mut sorted: Vec<&str> = ids.iter().map(|id| id.0.as_str()).collect();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), 2, "{ids:?}");
    assert_eq!(ids.len(), 2, "{ids:?}");
    let Some(FolderCursor::Held { known_uids, .. }) = crate::account::decode_cursor(&cursor).ok()
    else {
        panic!("a retained walk ends on a Held cursor");
    };
    assert_eq!(known_uids, UidSet::from_numbers([1, 2]));
    account.close().await.unwrap();
}

/// A folder the registry stops listing gives its retained session back at
/// the next lookup, whatever folder that lookup is for.
#[tokio::test]
async fn a_folder_dropped_from_the_registry_releases_its_selection() {
    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    account.folders.replace_all(Vec::new());
    let other = crate::types::MailboxName::new("Archive").unwrap();
    assert!(account.retained.current(&other, None).is_none());
    tokio::time::timeout(Duration::from_secs(5), async {
        while !server.saw(" UNSELECT") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the dropped folder's session is brought off it");
    account.close().await.unwrap();
}

fn deltas(events: &[SyncEvent<Change>]) -> Vec<(String, &'static str)> {
    events
        .iter()
        .filter_map(|event| match event {
            SyncEvent::Batch(batch) => Some(batch.items.iter()),
            _ => None,
        })
        .flatten()
        .map(|change| match change {
            Change::ScopeChange(change) => (
                change.id.0.rsplit(':').next().unwrap().to_owned(),
                match change.kind {
                    bifrost_types::ScopeChangeKind::Added => "added",
                    bifrost_types::ScopeChangeKind::Removed => "removed",
                    _ => "other",
                },
            ),
            Change::ObjectChange(change) => (
                change.id.0.rsplit(':').next().unwrap().to_owned(),
                "updated",
            ),
            _ => (String::new(), "other"),
        })
        .collect()
}

/// A UID the search lists but whose FETCH row never comes is owed, not
/// absent: the walk keeps it in the baseline as undelivered (with its
/// obligation), and the first poll that sees it delivers its membership,
/// once. A UID a poll announced before its FLAGS arrived is not announced
/// again when they do; that is an update.
#[tokio::test]
async fn membership_is_delivered_once_whatever_order_flags_arrive_in() {
    let server = Renumbering::new();
    server
        .unattributed
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let account = account(2, &["INBOX"], &server).await;
    let (ids, cursor) = inventory(&account, "INBOX").await;
    assert!(ids.is_empty(), "nothing was representable: {ids:?}");
    let Some(FolderCursor::Held {
        known_uids,
        undelivered,
        ..
    }) = crate::account::decode_cursor(&cursor).ok()
    else {
        panic!("a retained walk ends on a Held cursor");
    };
    assert_eq!(known_uids, UidSet::from_numbers([1, 2]));
    assert_eq!(undelivered, UidSet::from_numbers([1, 2]));

    // A third message arrives while rows still carry no UID.
    server.messages.lock().unwrap().push((3, ""));
    let first = changes(&account, cursor).await;
    assert_eq!(deltas(&first), vec![("3".to_owned(), "added")]);

    // Now every row is attributable: the walk's owed UIDs are added, the
    // already announced one is only updated.
    server
        .unattributed
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let second = changes(&account, done_cursor(&first)).await;
    let mut seen = deltas(&second);
    seen.sort();
    assert_eq!(
        seen,
        vec![
            ("1".to_owned(), "added"),
            ("2".to_owned(), "added"),
            ("3".to_owned(), "updated"),
        ]
    );
    let quiet = changes(&account, done_cursor(&second)).await;
    assert!(deltas(&quiet).is_empty(), "{:?}", deltas(&quiet));
    account.close().await.unwrap();
}

/// A hierarchy edit never waits on a lane still using the folder's retained
/// selection: that lane may itself be waiting for the edit's caller to drain
/// its stream. The generation still ends at once.
#[tokio::test]
async fn a_hierarchy_barrier_does_not_wait_for_a_busy_lease() {
    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    let entry = account.folders.get(&inbox());
    let busy = account
        .retained
        .lease(&inbox(), entry.as_ref(), None)
        .await
        .expect("a live retained selection");
    let barrier = tokio::time::timeout(
        Duration::from_secs(5),
        account.retained.barrier(&inbox(), Some('/')),
    )
    .await
    .expect("the barrier must not wait for the busy lease");
    assert!(account.retained.current(&inbox(), entry.as_ref()).is_none());
    // The expired selection still holds its session until the lane lets go,
    // so its slot is not free for another folder: taking it would leave
    // ordinary work no session while this one waits on that work.
    let archive = crate::types::MailboxName::new("Archive").unwrap();
    assert!(!account.retained.may_establish(&archive, None));
    drop(barrier);
    drop(busy);
    tokio::time::timeout(Duration::from_secs(5), async {
        while !account.retained.may_establish(&archive, None) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the slot frees once the released session is back");
    account.close().await.unwrap();
}

/// A retained walk's terminal output commits only while its generation is
/// still published: one withdrawn while the walk waited on its consumer
/// publishes no `Done` that would certify it.
#[tokio::test]
async fn a_withdrawn_generation_commits_no_terminal_output() {
    let server = Renumbering::new();
    let account = account(2, &["INBOX"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    let entry = account.folders.get(&inbox());
    let generation = account
        .retained
        .current(&inbox(), entry.as_ref())
        .expect("a live retained selection");
    let mut ran = false;
    assert!(
        account
            .retained
            .commit_walk(&inbox(), generation, || ran = true)
    );
    assert!(ran, "a live generation commits");
    let busy = account
        .retained
        .lease(&inbox(), entry.as_ref(), Some(generation))
        .await
        .expect("a live retained selection");
    let barrier = account.retained.barrier(&inbox(), Some('/')).await;
    let mut ran = false;
    assert!(
        !account
            .retained
            .commit_walk(&inbox(), generation, || ran = true)
    );
    assert!(!ran, "a withdrawn generation commits nothing");
    // Its handles are refused at once, never queued behind the release that
    // waits for the busy lease.
    assert!(
        account
            .retained
            .lease(&inbox(), entry.as_ref(), Some(generation))
            .await
            .is_none()
    );
    drop(barrier);
    drop(busy);
    account.close().await.unwrap();
}

#[tokio::test]
async fn hierarchy_barrier_waits_for_an_earlier_unselect() {
    let gate = Arc::new(tokio::sync::Notify::new());
    let server = Renumbering {
        unselect_gate: Some(Arc::clone(&gate)),
        ..Renumbering::new()
    };
    let account = account(2, &["INBOX"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    account.retained.expire_folder(&inbox());
    while !server.saw(" UNSELECT") {
        tokio::task::yield_now().await;
    }

    let folder = inbox();
    let barrier = account.retained.barrier(&folder, Some('/'));
    tokio::pin!(barrier);
    assert!(futures::poll!(&mut barrier).is_pending());
    gate.notify_one();
    drop(barrier.await);
    assert_eq!(account.retained.releasing(), 0);
    account.close().await.unwrap();
}

fn name(folder: &str) -> crate::types::MailboxName {
    crate::types::MailboxName::new(folder).unwrap()
}

fn retained(account: &ImapAccount, folder: &str) -> bool {
    let folder = name(folder);
    account
        .retained
        .current(&folder, account.folders.get(&folder).as_ref())
        .is_some()
}

/// Wait until every expired selection is back in the pool.
async fn settle(account: &ImapAccount) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while account.retained.releasing() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("expired selections are released");
}

/// More renumbering folders than slots take turns: the holder keeps its slot
/// for its readable turn after its walk, then gives it to the folder that
/// waited, whose next walk mints ids that open; the holder's own next poll
/// restarts it, and it waits in turn rather than taking the slot straight
/// back.
#[tokio::test]
async fn a_waiting_folder_gets_the_slot_once_the_holder_has_had_its_turn() {
    use crate::account::retained::MIN_RESIDENCY;
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX"], &server).await;
    let (_, inbox_cursor) = inventory(&account, "INBOX").await;
    let _ = inventory(&account, "Archive").await;
    assert!(!retained(&account, "Archive"), "one slot, INBOX has it");

    account
        .retained
        .advance(MIN_RESIDENCY - Duration::from_secs(60));
    let _ = inventory(&account, "Archive").await;
    assert!(
        retained(&account, "INBOX") && !retained(&account, "Archive"),
        "the holder's turn is not over yet"
    );

    account.retained.advance(Duration::from_secs(120));
    assert!(!retained(&account, "INBOX"), "the holder's turn is over");
    settle(&account).await;
    let (ids, cursor) = inventory(&account, "Archive").await;
    assert!(retained(&account, "Archive"), "the waiter claims the slot");
    let generation = account.cursor_identity(&cursor);
    assert!(generation.is_some());
    assert!(
        ids.iter()
            .all(|id| account.identity_generation(id).map(|(_, g)| g) == generation),
        "the walk mints under the retained generation: {ids:?}"
    );

    let events = changes(&account, inbox_cursor).await;
    assert!(
        matches!(events.as_slice(), [SyncEvent::Terminated(_)]),
        "the rotated-out folder restarts: {events:?}"
    );
    let _ = inventory(&account, "INBOX").await;
    assert!(
        retained(&account, "Archive") && !retained(&account, "INBOX"),
        "the new holder keeps its turn"
    );
    account.close().await.unwrap();
}

async fn initial_rotation_claim(account: &ImapAccount) -> crate::account::retained::HeldLease {
    use crate::account::retained::Established;
    let walk = crate::account::FolderWalk::begin(&account.folders, &inbox());
    let Established::Held(lease) = account.retained.establish(account, &walk).await.unwrap() else {
        panic!("the first walk must establish a lease");
    };
    let _ = inventory(account, "Archive").await;
    lease
}

#[tokio::test]
async fn rotation_counts_the_establishing_lease_as_minting() {
    use crate::account::retained::MAX_HOLD;
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX"], &server).await;
    let lease = initial_rotation_claim(&account).await;
    account.retained.advance(MAX_HOLD + Duration::from_secs(1));
    assert!(
        retained(&account, "INBOX"),
        "the establishing lease pins minting"
    );
    drop(lease);
    assert!(
        !retained(&account, "INBOX"),
        "an abandoned walk has used its turn"
    );
    settle(&account).await;
    account.close().await.unwrap();
}

#[tokio::test]
async fn rotation_starts_residency_at_walk_completion() {
    use crate::account::retained::MIN_RESIDENCY;
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX"], &server).await;
    let lease = initial_rotation_claim(&account).await;
    let wait = MIN_RESIDENCY + Duration::from_secs(1);
    account.retained.advance(wait);
    let _ = inventory(&account, "INBOX").await;
    drop(lease);
    assert!(
        retained(&account, "INBOX"),
        "residency starts at completion"
    );
    account.retained.advance(wait);
    assert!(!retained(&account, "INBOX"));
    settle(&account).await;
    account.close().await.unwrap();
}

#[tokio::test]
async fn rotation_skips_a_waiter_that_has_timed_out() {
    use crate::account::retained::{MIN_RESIDENCY, WAITER_TTL};
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX", "Sent"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    let _ = inventory(&account, "Archive").await;
    // Renew Sent shortly before Archive expires. Archive can have a grant
    // by then, so the expiry must also take away reserved queue capacity.
    account.retained.advance(WAITER_TTL - MIN_RESIDENCY);
    let _ = inventory(&account, "Sent").await;
    settle(&account).await;
    account
        .retained
        .advance(MIN_RESIDENCY + Duration::from_secs(1));
    let _ = inventory(&account, "Sent").await;
    assert!(retained(&account, "Sent"));
    assert!(!retained(&account, "Archive"));
    account.close().await.unwrap();
}

#[tokio::test]
async fn rotation_sends_a_failed_claim_to_the_back() {
    use crate::account::retained::{Established, MIN_RESIDENCY};
    use std::sync::atomic::Ordering;
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX", "Sent"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    let _ = inventory(&account, "Archive").await;
    let _ = inventory(&account, "Sent").await;
    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(!retained(&account, "INBOX"));
    settle(&account).await;

    server.missing.store(true, Ordering::SeqCst);
    let archive = crate::account::FolderWalk::begin(&account.folders, &name("Archive"));
    assert!(matches!(
        account
            .retained
            .establish(&account, &archive)
            .await
            .unwrap(),
        Established::Unavailable
    ));
    server.missing.store(false, Ordering::SeqCst);
    let _ = inventory(&account, "Sent").await;
    assert!(
        retained(&account, "Sent"),
        "a failed Archive claim gives Sent its turn"
    );
    account.close().await.unwrap();
}

/// A lane minting from the holder's selection (a walk, a search) keeps it
/// from being rotated out under it, however long the turn has run.
#[tokio::test]
async fn rotation_never_expires_a_selection_a_minting_lane_is_using() {
    use crate::account::retained::MIN_RESIDENCY;
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    let _ = inventory(&account, "Archive").await;
    let entry = account.folders.get(&inbox());
    let minting = account
        .retained
        .lease(&inbox(), entry.as_ref(), None)
        .await
        .expect("a live retained selection");
    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(retained(&account, "INBOX"), "a minting lane holds the turn");
    drop(minting);
    assert!(
        !retained(&account, "INBOX"),
        "rotation follows once it ends"
    );
    account.close().await.unwrap();
}

/// Waiters are served in the order they first asked: a later waiter that
/// asks first after a vacancy does not take the slot granted to an earlier
/// one, which claims it whenever it next asks.
#[tokio::test]
async fn a_rotated_slot_goes_to_the_oldest_waiter() {
    use crate::account::retained::MIN_RESIDENCY;
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX", "Sent"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    let _ = inventory(&account, "Archive").await;
    let _ = inventory(&account, "Sent").await;
    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(!retained(&account, "INBOX"));
    settle(&account).await;
    let _ = inventory(&account, "Sent").await;
    assert!(
        !retained(&account, "Sent"),
        "the slot is Archive's, which asked first"
    );
    let _ = inventory(&account, "Archive").await;
    assert!(retained(&account, "Archive"));
    account.close().await.unwrap();
}

fn view(account: &ImapAccount, folders: &[&str]) {
    let scopes: Vec<_> = folders
        .iter()
        .map(|folder| crate::account::folder_scope(&name(folder)))
        .collect();
    account.set_viewed_scopes(&scopes);
}

/// The folder the user is viewing takes the next vacancy ahead of an older
/// waiter, but no waiter is jumped twice: viewing another folder later does
/// not postpone the jumped one again.
#[tokio::test]
async fn a_viewed_folder_jumps_each_older_waiter_at_most_once() {
    use crate::account::retained::MIN_RESIDENCY;
    let server = Renumbering::new();
    let account = account(2, &["Archive", "Drafts", "INBOX", "Sent"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    let _ = inventory(&account, "Archive").await;
    let _ = inventory(&account, "Sent").await;
    let _ = inventory(&account, "Drafts").await;

    view(&account, &["Sent"]);
    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(!retained(&account, "INBOX"));
    settle(&account).await;
    let _ = inventory(&account, "Archive").await;
    assert!(
        !retained(&account, "Archive"),
        "the slot is the viewed folder's"
    );
    let _ = inventory(&account, "Sent").await;
    assert!(retained(&account, "Sent"), "the viewed folder claims it");

    view(&account, &["Drafts"]);
    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(!retained(&account, "Sent"));
    settle(&account).await;
    let _ = inventory(&account, "Drafts").await;
    assert!(
        !retained(&account, "Drafts"),
        "Archive was jumped once already and is next"
    );
    let _ = inventory(&account, "Archive").await;
    assert!(retained(&account, "Archive"));
    account.close().await.unwrap();
}

/// A view that ends before any slot could be granted leaves the order as it
/// was: deciding that no slot is free spends nobody's place.
#[tokio::test]
async fn a_view_cleared_before_a_vacancy_leaves_the_oldest_waiter_first() {
    use crate::account::retained::MIN_RESIDENCY;
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX", "Sent"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    let _ = inventory(&account, "Archive").await;
    let _ = inventory(&account, "Sent").await;
    view(&account, &["Sent"]);
    let _ = inventory(&account, "Sent").await;
    assert!(retained(&account, "INBOX"), "the holder's turn is not over");
    view(&account, &[]);

    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(!retained(&account, "INBOX"));
    settle(&account).await;
    let _ = inventory(&account, "Sent").await;
    assert!(!retained(&account, "Sent"), "the slot is Archive's");
    let _ = inventory(&account, "Archive").await;
    assert!(retained(&account, "Archive"));
    account.close().await.unwrap();
}

/// With two vacancies granted at once and only one session back, the viewed
/// folder, granted first, is the one woken and admitted: claims follow the
/// order of grants, not of first asking.
#[tokio::test]
async fn a_viewed_folder_claims_the_first_slot_that_comes_back() {
    use crate::account::retained::MIN_RESIDENCY;
    use futures::FutureExt;

    let server = Renumbering::new();
    let account = account(3, &["Archive", "Drafts", "INBOX", "Sent"], &server).await;
    let mut wakes = account.scope_wakes().expect("retention can wake scopes");
    let _ = inventory(&account, "INBOX").await;
    let _ = inventory(&account, "Archive").await;
    let archive = name("Archive");
    let entry = account.folders.get(&archive);
    let generation = account.retained.current(&archive, entry.as_ref()).unwrap();
    let lease = account
        .retained
        .lease(&archive, entry.as_ref(), Some(generation))
        .await
        .expect("a read lease can outlast rotation");
    let _ = inventory(&account, "Sent").await;
    let _ = inventory(&account, "Drafts").await;
    assert!(!retained(&account, "Sent") && !retained(&account, "Drafts"));

    view(&account, &["Drafts"]);
    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(!retained(&account, "INBOX") && !retained(&account, "Archive"));
    let scope = tokio::time::timeout(Duration::from_secs(2), wakes.next())
        .await
        .expect("INBOX's teardown wakes the first grant");
    assert_eq!(scope, Some(crate::account::folder_scope(&name("Drafts"))));
    assert!(wakes.next().now_or_never().is_none(), "one slot is back");
    let _ = inventory(&account, "Sent").await;
    assert!(
        !retained(&account, "Sent"),
        "the slot that is back belongs to the first grant"
    );
    let _ = inventory(&account, "Drafts").await;
    assert!(retained(&account, "Drafts"));
    drop(lease);
    account.close().await.unwrap();
}

/// A hierarchy edit over a waiting folder takes it out of the queue at once,
/// even when the edit is refused and its barrier gone before any sweep: the
/// next waiter gets the turn instead.
#[tokio::test]
async fn a_barrier_takes_the_folders_it_covers_out_of_the_queue() {
    use crate::account::retained::MIN_RESIDENCY;
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX", "Sent"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    let _ = inventory(&account, "Archive").await;
    let _ = inventory(&account, "Sent").await;
    drop(account.retained.barrier(&name("Archive"), Some('/')).await);
    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(!retained(&account, "INBOX"));
    settle(&account).await;
    let _ = inventory(&account, "Sent").await;
    assert!(
        retained(&account, "Sent"),
        "Archive left the queue under the barrier; Sent is next"
    );
    account.close().await.unwrap();
}

/// A reserved turn becomes useful only after the old lease and session drain.
#[tokio::test]
async fn a_granted_waiter_wakes_once_its_slot_can_be_claimed() {
    use crate::account::retained::MIN_RESIDENCY;
    use futures::FutureExt;

    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX", "Sent"], &server).await;
    let mut wakes = account.scope_wakes().expect("retention can wake scopes");
    let _ = inventory(&account, "INBOX").await;
    let folder = inbox();
    let entry = account.folders.get(&folder);
    let generation = account.retained.current(&folder, entry.as_ref()).unwrap();
    let lease = account
        .retained
        .lease(&folder, entry.as_ref(), Some(generation))
        .await
        .expect("a read lease can outlast rotation");
    let _ = inventory(&account, "Archive").await;
    let _ = inventory(&account, "Sent").await;
    assert!(wakes.next().now_or_never().is_none());

    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(!retained(&account, "INBOX"));
    assert!(
        wakes.next().now_or_never().is_none(),
        "the slot is still draining"
    );
    drop(lease);

    let scope = tokio::time::timeout(Duration::from_secs(2), wakes.next())
        .await
        .expect("the teardown wakes the oldest granted waiter");
    assert_eq!(scope, Some(crate::account::folder_scope(&name("Archive"))));
    assert!(wakes.next().now_or_never().is_none());
    let _ = inventory(&account, "Archive").await;
    assert!(retained(&account, "Archive"));
    assert!(
        wakes.next().now_or_never().is_none(),
        "claiming needs no second wake"
    );
    account.close().await.unwrap();
    assert_eq!(wakes.next().await, None);
}

#[tokio::test]
async fn live_drive_deferral_waits_for_teardown_and_claims_with_busy_session() {
    use crate::account::retained::MIN_RESIDENCY;
    use futures::FutureExt;

    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX"], &server).await;
    let (_, inbox_cursor) = inventory(&account, "INBOX").await;
    let (archive_ids, first_archive_cursor) = inventory(&account, "Archive").await;
    assert!(
        !archive_ids.is_empty(),
        "first visibility uses the fallback"
    );
    assert!(!account.defer_changes(&first_archive_cursor));
    assert!(
        !account.defer_changes(&inbox_cursor),
        "a live cursor drives"
    );

    let entry = account.folders.get(&inbox());
    let generation = account.retained.current(&inbox(), entry.as_ref()).unwrap();
    let lease = account
        .retained
        .lease(&inbox(), entry.as_ref(), Some(generation))
        .await
        .expect("a read lease can outlast rotation");
    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(account.defer_changes(&inbox_cursor), "the old lease drains");
    drop(lease);
    settle(&account).await;

    let _ = inventory(&account, "Archive").await;
    assert!(retained(&account, "Archive"), "the first waiter claims");
    assert!(
        account.defer_changes(&inbox_cursor),
        "INBOX keeps its place"
    );
    let busy = account.pool.checkout_any().await.unwrap();
    let mut wakes = account.scope_wakes().unwrap();
    account.retained.advance(MIN_RESIDENCY * 2);
    assert!(account.defer_changes(&inbox_cursor));
    settle(&account).await;
    assert!(!retained(&account, "Archive"));
    assert_eq!(
        wakes.next().now_or_never(),
        Some(Some(crate::account::folder_scope(&inbox())))
    );
    assert!(
        !account.defer_changes(&inbox_cursor),
        "a busy ordinary session still leaves the grant claimable"
    );
    let events = changes(&account, inbox_cursor.clone()).await;
    assert!(matches!(events.as_slice(), [SyncEvent::Terminated(error)]
    if *error.recovery() == bifrost_types::RecoveryClass::Engine(
            bifrost_types::EngineDirective::RestartScope(crate::account::folder_scope(&inbox()))
        )));
    let (_, replacement) = inventory(&account, "INBOX").await;
    assert!(retained(&account, "INBOX"));
    assert_ne!(
        account.cursor_identity(&replacement),
        account.cursor_identity(&inbox_cursor)
    );
    drop(busy);
    account.close().await.unwrap();
    assert!(!account.defer_changes(&replacement));
}

#[tokio::test]
async fn live_drive_deferral_does_not_inherit_a_replaced_folders_turn() {
    let server = Renumbering::new();
    let account = account(2, &["Archive", "INBOX"], &server).await;
    let _ = inventory(&account, "INBOX").await;
    account
        .folders
        .replace_all(mailboxes(&["Archive", "INBOX"]));
    assert!(!retained(&account, "INBOX"));
    settle(&account).await;
    let _ = inventory(&account, "Archive").await;
    let (ids, cursor) = inventory(&account, "INBOX").await;
    assert!(!ids.is_empty());
    assert!(
        !account.defer_changes(&cursor),
        "the new incarnation is on its first visit"
    );
    account.close().await.unwrap();
}

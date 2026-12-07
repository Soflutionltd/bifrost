//! Per-response selection provenance (`connection/evidence.rs`): what a data
//! session publishes about responses no command kept, and to which folder.

use std::sync::Arc;
use std::time::Duration;

use crate::connection::evidence::test_support::Recorder;
use crate::connection::test_support::{driver_pair, preauth_greeting, read_line, respond, tag_of};

const T: Duration = Duration::from_secs(5);

async fn recorded_pair(
    caps: &str,
) -> (
    crate::ImapConnection,
    tokio::io::DuplexStream,
    Arc<Recorder>,
) {
    let (conn, server) = driver_pair(&preauth_greeting(caps)).await;
    let recorder = Arc::new(Recorder::default());
    conn.install_evidence_sink(Arc::clone(&recorder) as _);
    (conn, server, recorder)
}

async fn select(
    conn: &crate::ImapConnection,
    server: &mut tokio::io::DuplexStream,
    mailbox: &str,
    answer: &str,
) {
    let selecting = conn.select(mailbox, T);
    let script = async {
        let line = read_line(server).await;
        respond(server, &answer.replace("TAG", tag_of(&line))).await;
    };
    let (selected, ()) = tokio::join!(selecting, script);
    selected.unwrap();
}

async fn noop(conn: &crate::ImapConnection, server: &mut tokio::io::DuplexStream, untagged: &str) {
    let running = conn.noop(T);
    let script = async {
        let line = read_line(server).await;
        respond(server, &format!("{untagged}{} OK done\r\n", tag_of(&line))).await;
    };
    let (done, ()) = tokio::join!(running, script);
    done.unwrap();
}

fn taken(recorder: &Recorder) -> Vec<crate::connection::evidence::test_support::Published> {
    std::mem::take(&mut *recorder.0.lock().unwrap())
}

const INBOX: &str = "* FLAGS (\\Seen)\r\n* 7 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] v\r\nTAG OK [READ-WRITE] selected\r\n";

/// A FETCH no command kept names its folder, and its UID under the
/// selection's UIDVALIDITY when it carries FLAGS; a sequence EXPUNGE wakes;
/// a FETCH without a UID and a historical VANISHED do not.
#[tokio::test]
async fn unkept_responses_are_attributed_to_the_selection() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1").await;
    select(&conn, &mut server, "INBOX", INBOX).await;
    assert!(
        taken(&recorder).is_empty(),
        "a SELECT's own data is no evidence"
    );
    noop(
        &conn,
        &mut server,
        "* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n* 5 FETCH (UID 10 MODSEQ (3))\r\n* 6 FETCH (FLAGS ())\r\n* 3 EXPUNGE\r\n",
    )
    .await;
    assert_eq!(
        taken(&recorder),
        vec![
            ("INBOX".to_owned(), Some((5, 9))),
            ("INBOX".to_owned(), None),
            ("INBOX".to_owned(), None),
        ]
    );
}

/// EXISTS and RECENT are news only when they differ from the count the
/// session already knows, EXPUNGE included: a server repeating the same count
/// on every command never wakes the folder.
#[tokio::test]
async fn exists_and_recent_wake_only_on_a_changed_count() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1").await;
    select(&conn, &mut server, "INBOX", INBOX).await;
    noop(&conn, &mut server, "* 7 EXISTS\r\n* 0 RECENT\r\n").await;
    assert!(taken(&recorder).is_empty());
    // One removal, then the count the removal implies: only the EXPUNGE.
    noop(&conn, &mut server, "* 2 EXPUNGE\r\n* 6 EXISTS\r\n").await;
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), None)]);
    noop(&conn, &mut server, "* 7 EXISTS\r\n").await;
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), None)]);
    noop(&conn, &mut server, "* 1 RECENT\r\n").await;
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), None)]);
}

/// Switching mailboxes on a server that must announce `[CLOSED]`: a FETCH
/// before it is the old mailbox's (with its UID), an EXPUNGE after it is the
/// new one's.
#[tokio::test]
async fn a_select_splits_its_responses_at_closed() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1 CONDSTORE").await;
    select(&conn, &mut server, "INBOX", INBOX).await;
    select(
        &conn,
        &mut server,
        "Archive",
        "* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n* OK [CLOSED] closed\r\n* FLAGS (\\Seen)\r\n* 3 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 7] v\r\n* 2 EXPUNGE\r\n* VANISHED 12\r\nTAG OK [READ-WRITE] selected\r\n",
    )
    .await;
    assert_eq!(
        taken(&recorder),
        vec![
            ("INBOX".to_owned(), Some((5, 9))),
            ("Archive".to_owned(), None),
            ("Archive".to_owned(), None),
        ]
    );
    noop(&conn, &mut server, "* 2 FETCH (UID 4 FLAGS ())\r\n").await;
    assert_eq!(taken(&recorder), vec![("Archive".to_owned(), Some((7, 4)))]);
}

/// Run `deselect_before_switch` to `target`, answering one command if the
/// script expects one, and return the line sent.
async fn deselect(
    conn: &crate::ImapConnection,
    server: &mut tokio::io::DuplexStream,
    target: &str,
    untagged: &str,
) -> String {
    let target = crate::types::MailboxName::new(target).unwrap();
    let running = conn.deselect_before_switch(&target, T);
    let script = async {
        let line = read_line(server).await;
        respond(server, &format!("{untagged}{} OK done\r\n", tag_of(&line))).await;
        line
    };
    let (done, line) = tokio::join!(running, script);
    done.unwrap();
    line
}

/// Before an undelimited switch the session leaves its mailbox with
/// UNSELECT, so what the server announces meanwhile is still that
/// mailbox's evidence; the SELECT that follows starts from no selection.
#[tokio::test]
async fn an_undelimited_switch_unselects_first_and_keeps_the_old_mailboxs_evidence() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1 UNSELECT").await;
    select(&conn, &mut server, "INBOX", INBOX).await;
    let line = deselect(
        &conn,
        &mut server,
        "Archive",
        "* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n",
    )
    .await;
    assert!(line.contains("UNSELECT"), "{line}");
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), Some((5, 9)))]);
    assert_eq!(
        conn.session_state(),
        crate::connection::SessionState::Authenticated
    );
}

/// Without UNSELECT, a selection EXAMINE opened is left with CLOSE, which
/// removes nothing there.
#[tokio::test]
async fn without_unselect_an_examined_mailbox_is_closed_first() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1").await;
    let options = crate::types::SelectOptions::default();
    let examining = conn.examine_with("INBOX", &options, T);
    let script = async {
        let line = read_line(&mut server).await;
        assert!(line.contains("EXAMINE"), "{line}");
        respond(&mut server, &INBOX.replace("TAG", tag_of(&line))).await;
    };
    let (examined, ()) = tokio::join!(examining, script);
    examined.unwrap();
    let line = deselect(
        &conn,
        &mut server,
        "Archive",
        "* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n",
    )
    .await;
    assert!(line.contains("CLOSE"), "{line}");
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), Some((5, 9)))]);
    assert_eq!(
        conn.session_state(),
        crate::connection::SessionState::Authenticated
    );
}

/// Without UNSELECT, a read-write selection (CLOSE would expunge) is left by
/// EXAMINE of a fresh random name: its NO deselects, and what the server
/// announced before the NO is the old mailbox's evidence.
#[tokio::test]
async fn without_unselect_a_read_write_mailbox_is_left_by_a_refused_probe() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1").await;
    select(&conn, &mut server, "INBOX", INBOX).await;
    let target = crate::types::MailboxName::new("Archive").unwrap();
    let running = conn.deselect_before_switch(&target, T);
    let script = async {
        let line = read_line(&mut server).await;
        respond(
            &mut server,
            &format!(
                "* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n{} NO no such mailbox\r\n",
                tag_of(&line)
            ),
        )
        .await;
        line
    };
    let (done, line) = tokio::join!(running, script);
    done.unwrap();
    assert!(line.contains("EXAMINE \"bifrost-deselect-"), "{line}");
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), Some((5, 9)))]);
    assert_eq!(
        conn.session_state(),
        crate::connection::SessionState::Authenticated
    );
}

/// A probe the server unexpectedly opened is an ordinary undelimited switch:
/// nothing it read is published, and it is closed again (EXAMINE, so CLOSE
/// removes nothing).
#[tokio::test]
async fn a_probe_that_opens_publishes_nothing_and_is_closed() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1").await;
    select(&conn, &mut server, "INBOX", INBOX).await;
    let target = crate::types::MailboxName::new("Archive").unwrap();
    let running = conn.deselect_before_switch(&target, T);
    let script = async {
        let line = read_line(&mut server).await;
        assert!(line.contains("EXAMINE"), "{line}");
        respond(
            &mut server,
            &format!(
                "* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n* FLAGS (\\Seen)\r\n* 0 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 9] v\r\n{} OK [READ-ONLY] examined\r\n",
                tag_of(&line)
            ),
        )
        .await;
        let line = read_line(&mut server).await;
        respond(&mut server, &format!("{} OK closed\r\n", tag_of(&line))).await;
        line
    };
    let (done, line) = tokio::join!(running, script);
    done.unwrap();
    assert!(line.contains("CLOSE"), "{line}");
    assert!(taken(&recorder).is_empty());
    assert_eq!(
        conn.session_state(),
        crate::connection::SessionState::Authenticated
    );
}

/// What stays a switch: a reopen of the same mailbox, and any server that
/// promises `[CLOSED]`. Neither sends a command.
#[tokio::test]
async fn delimited_or_reopened_selections_are_left_selected() {
    for (caps, target) in [
        ("IMAP4rev1 UNSELECT", "INBOX"),
        ("IMAP4rev1 UNSELECT CONDSTORE", "Archive"),
    ] {
        let (conn, mut server, _recorder) = recorded_pair(caps).await;
        select(&conn, &mut server, "INBOX", INBOX).await;
        let target = crate::types::MailboxName::new(target).unwrap();
        conn.deselect_before_switch(&target, T).await.unwrap();
        assert_eq!(
            conn.session_state(),
            crate::connection::SessionState::Selected,
            "{caps} {target:?}"
        );
    }
}

/// A server not obliged to send `[CLOSED]` that sends it anyway proves the
/// responses before it the old mailbox's once it arrives: they are published
/// at the SELECT's completion, still under the old selection.
#[tokio::test]
async fn an_unpromised_closed_still_attributes_what_preceded_it() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1").await;
    select(&conn, &mut server, "INBOX", INBOX).await;
    select(
        &conn,
        &mut server,
        "Archive",
        "* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n* OK [CLOSED] closed\r\n* FLAGS (\\Seen)\r\n* 3 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 7] v\r\nTAG OK [READ-WRITE] selected\r\n",
    )
    .await;
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), Some((5, 9)))]);
}

/// A caller that will not read `changed_messages` (`changes_as_events`, set by
/// every account SELECT outside a changes pass) gets a SELECT's FETCH rows
/// published as evidence under the opening, instead of swallowed; and a
/// result whose rows no `[CLOSED]` delimited from another mailbox says so.
#[tokio::test]
async fn select_rows_reach_evidence_and_report_their_ambiguity() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1").await;
    let options = crate::types::SelectOptions {
        changes_as_events: true,
        ..crate::types::SelectOptions::default()
    };
    let selecting = conn.select_with("INBOX", &options, T);
    let script = async {
        let line = read_line(&mut server).await;
        respond(
            &mut server,
            &INBOX.replace(
                "TAG",
                &format!("* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n{}", tag_of(&line)),
            ),
        )
        .await;
    };
    let (selected, ()) = tokio::join!(selecting, script);
    let selected = selected.unwrap();
    assert!(selected.changed_messages.is_empty());
    assert!(!selected.changes_ambiguous);
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), Some((5, 9)))]);

    for (delimiter, ambiguous) in [("", true), ("* OK [CLOSED] closed\r\n", false)] {
        let selecting = conn.select("Archive", T);
        let script = async {
            let line = read_line(&mut server).await;
            respond(
                &mut server,
                &format!(
                    "{delimiter}* FLAGS (\\Seen)\r\n* 3 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 7] v\r\n* 1 FETCH (UID 2 FLAGS ())\r\n{} OK selected\r\n",
                    tag_of(&line)
                ),
            )
            .await;
        };
        let (selected, ()) = tokio::join!(selecting, script);
        let selected = selected.unwrap();
        assert_eq!(selected.changed_messages.len(), 1);
        assert_eq!(selected.changes_ambiguous, ambiguous, "{delimiter:?}");
        select(&conn, &mut server, "INBOX", INBOX).await;
    }
}

/// The unpromised `[CLOSED]` publishes what it proved when it is read: a
/// count change of the old mailbox is news like a FETCH, and the evidence
/// survives a SELECT that never completes (here, a BYE after the delimiter).
#[tokio::test]
async fn an_unpromised_closed_publishes_count_news_and_survives_a_bye() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1").await;
    select(&conn, &mut server, "INBOX", INBOX).await;
    select(
        &conn,
        &mut server,
        "Archive",
        "* 8 EXISTS\r\n* OK [CLOSED] closed\r\n* FLAGS (\\Seen)\r\n* 3 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 7] v\r\nTAG OK [READ-WRITE] selected\r\n",
    )
    .await;
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), None)]);

    select(&conn, &mut server, "INBOX", INBOX).await;
    let _ = taken(&recorder);
    let selecting = conn.select("Archive", T);
    let script = async {
        let line = read_line(&mut server).await;
        let _ = tag_of(&line);
        respond(
            &mut server,
            "* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n* OK [CLOSED] closed\r\n* BYE going away\r\n",
        )
        .await;
    };
    let (selected, ()) = tokio::join!(selecting, script);
    assert!(selected.is_err());
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), Some((5, 9)))]);
}

/// Without a guaranteed `[CLOSED]`, a response read while one mailbox is
/// replaced by another may be either's: nothing is published from it, and
/// the old mailbox is never woken by the new one's data or the reverse.
#[tokio::test]
async fn a_select_without_a_delimiter_publishes_nothing_ambiguous() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1").await;
    select(&conn, &mut server, "INBOX", INBOX).await;
    select(
        &conn,
        &mut server,
        "Archive",
        "* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n* FLAGS (\\Seen)\r\n* 3 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 7] v\r\n* 2 EXPUNGE\r\nTAG OK [READ-WRITE] selected\r\n",
    )
    .await;
    assert!(taken(&recorder).is_empty());
    // The new selection is attributable once it completed.
    noop(&conn, &mut server, "* 2 FETCH (UID 4 FLAGS ())\r\n").await;
    assert_eq!(taken(&recorder), vec![("Archive".to_owned(), Some((7, 4)))]);
}

/// A selection reporting UIDNOTSTICKY never offers its UIDs: its evidence is
/// a folder wake only.
#[tokio::test]
async fn a_not_sticky_selection_publishes_folder_wakes_only() {
    let (conn, mut server, recorder) = recorded_pair("IMAP4rev1 UIDPLUS").await;
    select(
        &conn,
        &mut server,
        "INBOX",
        "* FLAGS (\\Seen)\r\n* 7 EXISTS\r\n* 0 RECENT\r\n* OK [UIDVALIDITY 5] v\r\n* NO [UIDNOTSTICKY] renumbers\r\nTAG OK [READ-WRITE] selected\r\n",
    )
    .await;
    noop(&conn, &mut server, "* 4 FETCH (UID 9 FLAGS (\\Seen))\r\n").await;
    assert_eq!(taken(&recorder), vec![("INBOX".to_owned(), None)]);
}

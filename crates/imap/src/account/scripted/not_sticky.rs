//! A selection that reports UIDNOTSTICKY admits no object id minted by an
//! earlier selection, even one carrying the same UIDVALIDITY: the server may
//! have renumbered the mailbox under an equal value. Every lane that redeems a
//! caller-held id must refuse before it sends a UID command.

use super::test_support::*;
use bifrost_types::SyncStateErrorKind;

const STALE: AccountErrorKind = AccountErrorKind::SyncState(SyncStateErrorKind::CursorInvalid);

/// The selection the scripted server answers with.
#[derive(Clone, Copy)]
struct Selection {
    folder: &'static str,
    uidvalidity: u32,
    not_sticky: bool,
}

fn not_sticky(folder: &'static str) -> Selection {
    Selection {
        folder,
        uidvalidity: 7,
        not_sticky: true,
    }
}

/// A scripted server that answers one SELECT or EXAMINE as `selection` says,
/// then answers any further command (which the account must not send) with
/// the saved draft as UID 1, so a missing guard is visible past the FETCH too.
/// `stop` ends the script and hands back every line it saw after the select.
struct Script {
    task: tokio::task::JoinHandle<Vec<String>>,
    stop: tokio::sync::oneshot::Sender<()>,
}

impl Script {
    fn start(mut server: tokio::io::DuplexStream, selection: Selection) -> Self {
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let line = read_line(&mut server).await;
            let folder = selection.folder;
            assert!(
                line.contains(&format!("SELECT \"{folder}\""))
                    || line.contains(&format!("EXAMINE \"{folder}\"")),
                "expected a select of {folder}, got {line}"
            );
            let marker = if selection.not_sticky {
                "* NO [UIDNOTSTICKY] non-persistent UIDs\r\n"
            } else {
                ""
            };
            respond(
                &mut server,
                &format!(
                    "* FLAGS (\\Seen \\Deleted)\r\n* 3 EXISTS\r\n* 0 RECENT\r\n\
                     * OK [UIDVALIDITY {}] epoch\r\n* OK [UIDNEXT 9] next\r\n\
                     {marker}{} OK selected\r\n",
                    selection.uidvalidity,
                    tag_of(&line)
                ),
            )
            .await;
            let mut seen = Vec::new();
            loop {
                let line = tokio::select! {
                    _ = &mut stopped => break,
                    line = line_or_eof(&mut server) => line,
                };
                // The account's own teardown is not a command on the folder.
                let Some(line) = line.filter(|line| !line.ends_with(" LOGOUT\r\n")) else {
                    break;
                };
                respond(
                    &mut server,
                    &format!(
                        "* 1 FETCH (UID 1 FLAGS () BODY[] {{{}}}\r\n{SAVED_DRAFT})\r\n{} OK done\r\n",
                        SAVED_DRAFT.len(),
                        tag_of(&line)
                    ),
                )
                .await;
                seen.push(line);
            }
            seen
        });
        Self { task, stop }
    }

    async fn assert_only_the_select(self) {
        let _ = self.stop.send(());
        let seen = self.task.await.unwrap();
        assert!(seen.is_empty(), "commands sent past the select: {seen:?}");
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

fn id_in(folder: &str) -> bifrost_types::ObjectId {
    crate::account::encode_object_id(
        &crate::types::MailboxName::new(folder).unwrap(),
        crate::types::UidValidity::new(7).expect("nonzero epoch"),
        crate::types::Uid::new(1).expect("valid protocol test value"),
    )
}

/// Drain an item stream, returning the kind of every per-item failure; any
/// other item outcome fails the test.
async fn failure_kinds<T: std::fmt::Debug>(
    mut output: bifrost_types::AccountStream<
        bifrost_types::SyncEvent<bifrost_types::ItemOutcome<T>>,
    >,
) -> Vec<AccountErrorKind> {
    use futures::StreamExt;
    let mut failures = Vec::new();
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), output.next())
        .await
        .expect("stream must make progress")
    {
        match event {
            bifrost_types::SyncEvent::Batch(batch) => {
                for item in batch.items {
                    match item {
                        bifrost_types::ItemOutcome::Failed(failure) => {
                            failures.push(failure.error.kind().clone());
                        }
                        other => panic!("expected a refusal, got {other:?}"),
                    }
                }
            }
            bifrost_types::SyncEvent::Done(_) => break,
            unexpected => panic!("unexpected event: {unexpected:?}"),
        }
    }
    failures
}

#[tokio::test]
async fn message_hydrate_refuses_an_equal_epoch_on_a_not_sticky_selection() {
    let (conn, server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let mut caps = crate::account::test_support::stub_capabilities();
    caps.pim_methods.message_hydrate = true;
    let account = ImapAccount::new(ImapAccountParts {
        capabilities: caps,
        ..scripted_account_parts(conn, 1)
    });
    let script = Script::start(server, not_sticky("INBOX"));
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        crate::account::message::message_hydrate(
            account,
            id_in("INBOX"),
            bifrost_types::hydration::HydrationProjection::Headers,
        ),
    )
    .await
    .expect("message_hydrate must not hang");
    assert_eq!(result.unwrap_err().kind(), &STALE);
    script.assert_only_the_select().await;
}

#[tokio::test]
async fn batch_hydration_refuses_an_equal_epoch_on_a_not_sticky_selection() {
    let (conn, server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let script = Script::start(server, not_sticky("INBOX"));
    let output = crate::account::get::get_stream(
        account,
        Box::pin(futures::stream::iter([id_in("INBOX")])),
        bifrost_types::Projection::FlagsOnly,
    );
    assert_eq!(failure_kinds(output).await, vec![STALE]);
    script.assert_only_the_select().await;
}

#[tokio::test]
async fn raw_read_refuses_an_equal_epoch_on_a_not_sticky_selection() {
    use futures::StreamExt;
    let (conn, server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let script = Script::start(server, not_sticky("INBOX"));
    let mut stream = crate::account::blob::open_raw_rfc822(account, id_in("INBOX"));
    let mut events = Vec::new();
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the stream must finish")
    {
        events.push(event);
    }
    match events.as_slice() {
        [bifrost_types::SyncEvent::Terminated(error)] => assert_eq!(error.kind(), &STALE),
        other => panic!("expected one stale-generation termination, got {other:?}"),
    }
    script.assert_only_the_select().await;
}

#[tokio::test]
async fn destroy_refuses_an_equal_epoch_on_a_not_sticky_selection() {
    let (conn, server) = driver_pair(&preauth_greeting("IMAP4rev1 UIDPLUS")).await;
    let account = scripted_account(conn, 1);
    let script = Script::start(server, not_sticky("INBOX"));
    let output = crate::account::mutate::mutation_stream(
        account,
        Box::pin(futures::stream::iter([id_in("INBOX")])),
        crate::account::mutate::MutationKind::Destroy,
    );
    assert_eq!(failure_kinds(output).await, vec![STALE]);
    script.assert_only_the_select().await;
}

/// Drive `draft_send` for Drafts UID 1 at UIDVALIDITY 7 against `selection`,
/// returning the outcome and how many SMTP sessions were dialed.
async fn draft_send_against(
    selection: Selection,
) -> (
    Result<bifrost_types::SendReceipt, bifrost_types::AccountError>,
    usize,
) {
    use bifrost_smtp::transport::smtp::{ScriptedConnector, Transcript};

    let dials = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&dials);
    let connector = ScriptedConnector::new(move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Transcript::new("220 peer\r\n")
    });
    let cfg = crate::account::SmtpSubmissionConfig::new(
        "smtp.invalid",
        crate::account::SubmissionTls::None,
        bifrost_types::Address::bare("user@example.com"),
    );
    let submission = crate::account::submission::SubmissionTransport::build_with_connector(
        &cfg,
        &crate::types::Credentials::password("user", "pass"),
        None,
        bifrost_net_core::BandwidthBudget::default(),
        Some(connector),
    )
    .unwrap();
    let (conn, server) = driver_pair(&preauth_greeting("IMAP4rev1 UIDPLUS")).await;
    let mut parts = scripted_account_parts(conn, 1);
    parts.submission = Some(Arc::new(submission));
    let account = ImapAccount::new(parts);
    let script = Script::start(server, selection);
    let outcome = tokio::time::timeout(
        Duration::from_secs(5),
        crate::account::compose::draft_send_with_clock(
            account,
            bifrost_types::DraftHandle(id_in("Drafts").0),
            None,
            None,
            draft_send_clock,
            bifrost_mime::generate_message_id,
        ),
    )
    .await
    .expect("draft_send must finish");
    script.assert_only_the_select().await;
    (outcome, dials.load(std::sync::atomic::Ordering::SeqCst))
}

/// The draft id was minted by an earlier selection; without the check the
/// UID FETCH would read, and SMTP would submit, whatever now holds the UID.
#[tokio::test]
async fn draft_send_refuses_an_equal_epoch_on_a_not_sticky_drafts_folder() {
    let (outcome, dials) = draft_send_against(not_sticky("Drafts")).await;
    assert_eq!(outcome.unwrap_err().kind(), &STALE);
    assert_eq!(dials, 0, "nothing may be submitted");
}

/// A sticky Drafts folder whose UIDVALIDITY changed is renumbered too.
#[tokio::test]
async fn draft_send_refuses_a_changed_epoch() {
    let (outcome, dials) = draft_send_against(Selection {
        folder: "Drafts",
        uidvalidity: 8,
        not_sticky: false,
    })
    .await;
    assert_eq!(outcome.unwrap_err().kind(), &STALE);
    assert_eq!(dials, 0, "nothing may be submitted");
}

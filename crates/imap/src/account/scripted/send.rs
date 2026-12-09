use super::test_support::*;
use std::time::Duration;

/// The receipt id IMAP reports when no APPENDUID identifies a Sent copy: a
/// correlation token, never an `ObjectId` a message door would decode.
fn correlation(token: &str) -> bifrost_types::SubmissionRef {
    bifrost_types::SubmissionRef::Correlation(bifrost_types::CorrelationToken(token.to_owned()))
}

/// Save a draft against a LITERAL+ UIDPLUS server that answers the APPEND to
/// Drafts with `reply`.
async fn draft_create_answered(
    reply: &'static str,
) -> bifrost_types::Created<bifrost_types::DraftHandle> {
    draft_create_observed(reply, |_| {}, |_| {}).await
}

fn drafts_listing() -> crate::types::MailboxInfo {
    crate::types::MailboxInfo {
        name: crate::types::MailboxName::new("Drafts").unwrap(),
        delimiter: Some('/'),
        attributes: vec![crate::types::MailboxAttribute::Drafts],
        ..crate::types::MailboxInfo::default()
    }
}

/// `draft_create_answered` with the registry prepared before the save and
/// touched again while the APPEND is outstanding, before its tagged reply.
async fn draft_create_observed(
    reply: &'static str,
    before: impl FnOnce(&FolderRegistry),
    during: impl FnOnce(&FolderRegistry) + Send + 'static,
) -> bifrost_types::Created<bifrost_types::DraftHandle> {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 LITERAL+ UIDPLUS")).await;
    let mut caps = crate::account::test_support::stub_capabilities();
    caps.pim_methods.draft_create = true;
    let folders = Arc::new(FolderRegistry::from_list(vec![drafts_listing()]));
    before(&folders);
    let during_folders = Arc::clone(&folders);
    let account = ImapAccount::new(ImapAccountParts {
        capabilities: caps,
        folders,
        ..scripted_account_parts(conn, 1)
    });
    let script = tokio::spawn(async move {
        let tag = read_draft_append(&mut server).await;
        during(&during_folders);
        respond(&mut server, &format!("{tag} {reply}\r\n")).await;
        server
    });
    let created = tokio::time::timeout(
        Duration::from_secs(5),
        crate::account::compose::draft_create(account, bifrost_types::DraftPatch::default()),
    )
    .await
    .expect("the draft APPEND must finish")
    .expect("a tagged OK is a saved draft");
    let _server = script.await.unwrap();
    created
}

async fn read_draft_append(server: &mut tokio::io::DuplexStream) -> String {
    let header = read_line(server).await;
    assert!(
        header.contains("APPEND \"Drafts\""),
        "expected APPEND, got {header}"
    );
    let tag = tag_of(&header).to_owned();
    let open = header.rfind('{').expect("a literal follows");
    let len: usize = header[open + 1..]
        .trim_end_matches(['}', '+', '\r', '\n'])
        .trim_end_matches(['}', '+'])
        .parse()
        .expect("literal length");
    let _body = crate::connection::test_support::read_exact(server, len).await;
    let _trailer = read_line(server).await;
    tag
}

#[tokio::test]
async fn draft_create_resolves_a_role_added_by_the_stale_registry_refresh() {
    use bifrost_types::Account;

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 LITERAL+ UIDPLUS")).await;
    let account = scripted_account(conn, 1);
    assert!(!account.capabilities().pim_methods.draft_create);
    account.folders.mark_personal_stale();
    let script = async {
        let list = read_line(&mut server).await;
        assert!(list.contains("LIST"), "{list}");
        respond(
            &mut server,
            &format!(
                "* LIST (\\Drafts) \"/\" Drafts\r\n{} OK listed\r\n",
                tag_of(&list)
            ),
        )
        .await;
        let tag = read_draft_append(&mut server).await;
        respond(&mut server, &format!("{tag} OK [APPENDUID 5 42] saved\r\n")).await;
    };
    let save = account.draft_create(bifrost_types::DraftPatch::default());
    tokio::pin!(save);
    let created = tokio::select! {
        result = &mut save => result,
        () = script => save.await,
    }
    .unwrap();
    assert!(created.id().is_some());
    assert!(account.capabilities().pim_methods.draft_create);
    account.folders.replace_personal(Vec::new());
    assert!(!account.capabilities().pim_methods.draft_create);
}

/// RFC 4315 forbids APPENDUID for a `UIDNOTSTICKY` mailbox and a server may
/// omit it: the draft is saved all the same, so the result is a success that
/// names no draft, never the `Unsupported` that invited a duplicating retry.
#[tokio::test]
async fn draft_create_without_appenduid_is_an_unidentified_success() {
    let created = draft_create_answered("OK done").await;
    assert!(created.id().is_none());
    let [warning] = created.warnings() else {
        panic!("one warning explains the missing identity");
    };
    assert_eq!(
        warning.kind,
        bifrost_types::WarningKind::CreatedWithoutIdentity
    );
    assert!(
        warning.error.is_none(),
        "a protocol-permitted omission is not a provider fault"
    );
}

#[tokio::test]
async fn draft_create_with_appenduid_names_the_draft() {
    let created = draft_create_answered("OK [APPENDUID 7 3] done").await;
    let expected = crate::account::encode_object_id(
        &crate::types::MailboxName::new("Drafts").unwrap(),
        crate::types::UidValidity::new(7).expect("nonzero epoch"),
        crate::types::Uid::new(3).expect("valid protocol test value"),
    );
    assert_eq!(
        created.id().map(|draft| draft.0.as_str()),
        Some(expected.0.as_str())
    );
    assert!(created.warnings().is_empty());
}

fn assert_saved_without_identity(created: &bifrost_types::Created<bifrost_types::DraftHandle>) {
    assert!(created.id().is_none(), "the APPENDUID is withheld");
    let [warning] = created.warnings() else {
        panic!("one warning explains the missing identity");
    };
    assert_eq!(
        warning.kind,
        bifrost_types::WarningKind::CreatedWithoutIdentity
    );
}

/// RFC 4315 forbids APPENDUID for a UIDNOTSTICKY mailbox, so one arriving
/// while Drafts was last selected NotSticky contradicts the folder's own
/// state: the draft is saved, but no handle is minted from that UID.
#[tokio::test]
async fn draft_create_withholds_an_appenduid_from_a_not_sticky_drafts_folder() {
    let created = draft_create_observed(
        "OK [APPENDUID 7 3] done",
        |folders| {
            let drafts = folders
                .get(&crate::types::MailboxName::new("Drafts").unwrap())
                .unwrap();
            let sequence = drafts.begin_selection();
            drafts.observe_selection(
                sequence,
                &crate::types::SelectedMailbox {
                    uid_not_sticky: true,
                    ..Default::default()
                },
            );
        },
        |_| {},
    )
    .await;
    assert_saved_without_identity(&created);
}

/// A Drafts entry replaced while the APPEND was outstanding means the name
/// may have reached a different mailbox incarnation, so its APPENDUID cannot
/// be trusted to name this draft.
#[tokio::test]
async fn draft_create_withholds_an_appenduid_when_drafts_was_replaced_mid_save() {
    let created = draft_create_observed(
        "OK [APPENDUID 7 3] done",
        |_| {},
        |folders| {
            folders.apply_mailbox_event(crate::types::MailboxInfo {
                attributes: vec![crate::types::MailboxAttribute::NonExistent],
                ..drafts_listing()
            });
            folders.apply_mailbox_event(drafts_listing());
        },
    )
    .await;
    assert_saved_without_identity(&created);
}

#[tokio::test]
async fn sent_append_with_appenduid_reports_the_filed_copy() {
    let receipt = sent_append_receipt(Some("OK [APPENDUID 7 3] done")).await;
    let filed = crate::account::encode_object_id(
        &crate::types::MailboxName::new("Sent").unwrap(),
        crate::types::UidValidity::new(7).expect("nonzero epoch"),
        crate::types::Uid::new(3).expect("valid protocol test value"),
    );
    assert_eq!(
        receipt.id,
        bifrost_types::SubmissionRef::Message(filed.clone())
    );
    assert!(matches!(
        receipt.sent_copy,
        bifrost_types::SentCopy::Filed { id: Some(ref id) } if *id == filed
    ));
}

#[tokio::test]
async fn sent_append_without_appenduid_is_filed_but_unidentified() {
    let receipt = sent_append_receipt(Some("OK done")).await;
    assert_eq!(receipt.id, correlation("imapmsgid1:m1@example.com"));
    assert!(matches!(
        receipt.sent_copy,
        bifrost_types::SentCopy::Filed { id: None }
    ));
}

#[tokio::test]
async fn refused_sent_append_reports_the_copy_not_filed() {
    let receipt = sent_append_receipt(Some("NO [OVERQUOTA] full")).await;
    assert_eq!(receipt.id, correlation("imapmsgid1:m1@example.com"));
    assert!(
        matches!(
            receipt.sent_copy,
            bifrost_types::SentCopy::NotFiled {
                reason: bifrost_types::SentCopyNotFiled::AppendFailed,
                detail: Some(_),
            }
        ),
        "{:?}",
        receipt.sent_copy
    );
}

/// The connection drops after the whole message was written, so the server
/// may have stored it: appending again could duplicate the copy.
#[tokio::test]
async fn sent_append_cut_off_after_the_write_is_uncertain() {
    let receipt = sent_append_receipt(None).await;
    assert_eq!(receipt.id, correlation("imapmsgid1:m1@example.com"));
    assert!(
        matches!(receipt.sent_copy, bifrost_types::SentCopy::Uncertain { .. }),
        "{:?}",
        receipt.sent_copy
    );
}

/// File "HELLO" to Sent under a filing deadline `budget` from now.
async fn sent_append_within(
    account: &crate::account::ImapAccount,
    budget: Duration,
) -> bifrost_types::SendReceipt {
    crate::account::compose::append_to_sent_or_fallback(
        account,
        bytes::Bytes::from_static(b"HELLO"),
        true,
        bifrost_types::CorrelationToken("imapmsgid1:m1@example.com".into()),
        Some(tokio::time::Instant::now() + budget),
    )
    .await
}

/// The filing deadline runs out while the written APPEND awaits its answer:
/// the copy may be stored, so it is uncertain, never an error.
#[tokio::test(start_paused = true)]
async fn sent_filing_deadline_expiring_mid_append_is_uncertain() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 LITERAL+ UIDPLUS")).await;
    let account = scripted_sync_account(conn, 1, false, None, sent_registry());
    let script = tokio::spawn(async move {
        let header = read_line(&mut server).await;
        assert!(header.contains("APPEND"), "expected APPEND, got {header}");
        crate::connection::test_support::read_exact(&mut server, 5).await;
        let _trailer = read_line(&mut server).await;
        // Hold the connection open and never answer.
        server
    });
    let started = tokio::time::Instant::now();
    let receipt = sent_append_within(&account, Duration::from_secs(3)).await;
    assert_eq!(started.elapsed(), Duration::from_secs(3));
    assert!(
        matches!(receipt.sent_copy, bifrost_types::SentCopy::Uncertain { .. }),
        "{:?}",
        receipt.sent_copy
    );
    drop(script.await.unwrap());
}

/// The filing deadline runs out while every connection is busy: no APPEND
/// was sent, so the gap is known and named.
#[tokio::test(start_paused = true)]
async fn sent_filing_deadline_expiring_in_checkout_is_not_filed() {
    let (conn, _server) = driver_pair(&preauth_greeting("IMAP4rev1 LITERAL+ UIDPLUS")).await;
    let account = scripted_sync_account(conn, 1, false, None, sent_registry());
    let _busy = account.pool.checkout_any().await.unwrap();
    let started = tokio::time::Instant::now();
    let receipt = sent_append_within(&account, Duration::from_secs(3)).await;
    assert_eq!(started.elapsed(), Duration::from_secs(3));
    assert!(
        matches!(
            receipt.sent_copy,
            bifrost_types::SentCopy::NotFiled {
                reason: bifrost_types::SentCopyNotFiled::DeadlineExpired,
                detail: None,
            }
        ),
        "{:?}",
        receipt.sent_copy
    );
    assert_eq!(receipt.id, correlation("imapmsgid1:m1@example.com"));
}

/// Everything the IMAP client wrote that the peer has not read yet, up to
/// EOF or the first read that would wait.
fn written_since(server: &mut tokio::io::DuplexStream) -> String {
    use tokio::io::AsyncReadExt;
    let mut out = Vec::new();
    let mut buf = [0u8; 256];
    while let Some(Ok(n)) = futures::FutureExt::now_or_never(server.read(&mut buf)) {
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n]);
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// The draft FETCH stalls past the submission deadline: draft_send answers
/// at the deadline with a retryable unsent `DraftSend` timeout, never the
/// `Reconcile` an unanswered submission gets, and SMTP was never dialed.
#[tokio::test(start_paused = true)]
async fn draft_send_preflight_stalled_past_the_submission_deadline_is_an_unsent_timeout() {
    let sent = draft_send_under_deadlines(
        "IMAP4rev1 UIDPLUS",
        |cfg| cfg.with_submission_deadline(Duration::from_secs(3)),
        false,
        |mut server| async move {
            let line = read_line(&mut server).await;
            assert!(line.contains("EXAMINE"), "expected EXAMINE, got {line}");
            respond(&mut server, &draft_selected(tag_of(&line))).await;
            let line = read_line(&mut server).await;
            assert!(line.contains("UID FETCH"), "expected UID FETCH, got {line}");
            // Never answer the FETCH.
            server
        },
    )
    .await;
    let error = sent.outcome.expect_err("nothing was sent");
    assert_eq!(sent.elapsed, Duration::from_secs(3));
    assert_eq!(sent.dials, 0, "SMTP was never dialed");
    assert_eq!(error.operation(), Some(AccountOperation::DraftSend));
    assert_eq!(
        error.kind(),
        &AccountErrorKind::Transport(bifrost_types::TransportErrorKind::Timeout)
    );
    assert!(
        !matches!(error.recovery(), bifrost_types::RecoveryClass::Reconcile(_)),
        "{:?}",
        error.recovery()
    );
}

/// The receipt's discard failure, asserted to be a `DraftDiscard` timeout on
/// a send that succeeded without a Sent copy.
fn discard_timeout(sent: &DeadlineSent<tokio::io::DuplexStream>) -> &bifrost_types::AccountError {
    let receipt = sent.outcome.as_ref().expect("the message was sent");
    assert_eq!(sent.dials, 1);
    let error = assert_discard_failure(receipt);
    assert_eq!(
        error.kind(),
        &AccountErrorKind::Transport(bifrost_types::TransportErrorKind::Timeout)
    );
    error
}

/// The discard waits on IMAP pool checkout past the Sent-filing deadline:
/// the send is still `Ok`, the discard failure is an unsent `DraftDiscard`
/// timeout with nothing committed, and no discard command went out.
#[tokio::test(start_paused = true)]
async fn draft_discard_waiting_on_checkout_past_the_filing_deadline_rides_the_receipt() {
    let mut sent = draft_send_under_deadlines(
        "IMAP4rev1 UIDPLUS",
        |cfg| cfg.with_sent_filing_deadline(Duration::from_secs(3)),
        true,
        |mut server| async move {
            serve_draft_preflight(&mut server, SAVED_DRAFT, "").await;
            server
        },
    )
    .await;
    assert_eq!(sent.elapsed, Duration::from_secs(3));
    let error = discard_timeout(&sent);
    assert!(error.partial_commit().is_none(), "nothing was committed");
    let after = written_since(&mut sent.peer);
    assert!(
        !after.contains("SELECT") && !after.contains("STORE"),
        "no discard command was sent: {after}"
    );
}

/// Without UIDPLUS the filing deadline runs out while the guarded fallback's
/// `UID SEARCH DELETED` awaits its answer: the draft stays marked deleted,
/// reported as the committed MarkedDeleted step, and the plain EXPUNGE the
/// unanswered SEARCH would have licensed is never sent.
#[tokio::test(start_paused = true)]
async fn draft_discard_cut_short_in_the_guarded_search_never_expunges() {
    let mut sent = draft_send_under_deadlines(
        "IMAP4rev1",
        |cfg| cfg.with_sent_filing_deadline(Duration::from_secs(3)),
        false,
        |mut server| async move {
            serve_draft_preflight(&mut server, SAVED_DRAFT, "").await;
            let line = read_line(&mut server).await;
            assert!(line.contains("SELECT"), "expected SELECT, got {line}");
            respond(&mut server, &draft_selected(tag_of(&line))).await;
            let line = read_line(&mut server).await;
            assert!(line.contains("UID STORE"), "expected UID STORE, got {line}");
            respond(&mut server, &format!("{} OK stored\r\n", tag_of(&line))).await;
            let line = read_line(&mut server).await;
            assert!(
                line.contains("UID SEARCH DELETED"),
                "expected UID SEARCH DELETED, got {line}"
            );
            // Never answer the SEARCH.
            server
        },
    )
    .await;
    assert_eq!(sent.elapsed, Duration::from_secs(3));
    let error = discard_timeout(&sent);
    assert_eq!(
        error
            .partial_commit()
            .expect("marked deleted is recorded")
            .steps()[0]
            .effect(),
        Some(bifrost_types::StepEffect::MarkedDeleted)
    );
    let after = written_since(&mut sent.peer);
    assert!(!after.contains("EXPUNGE"), "no EXPUNGE was sent: {after}");
}

#[tokio::test]
async fn sent_copy_without_a_sent_folder_or_request_writes_nothing() {
    let (conn, _server) = driver_pair(&preauth_greeting("IMAP4rev1 LITERAL+ UIDPLUS")).await;
    let account = scripted_account(conn, 1);
    let raw = bytes::Bytes::from_static(b"HELLO");
    let missing = crate::account::compose::append_to_sent_or_fallback(
        &account,
        raw.clone(),
        true,
        bifrost_types::CorrelationToken("imapmsgid1:m1@example.com".into()),
        None,
    )
    .await;
    assert!(matches!(
        missing.sent_copy,
        bifrost_types::SentCopy::NotFiled {
            reason: bifrost_types::SentCopyNotFiled::NoSentFolder,
            ..
        }
    ));
    let declined = crate::account::compose::append_to_sent_or_fallback(
        &account,
        raw,
        false,
        bifrost_types::CorrelationToken("imapmsgid1:m1@example.com".into()),
        None,
    )
    .await;
    assert!(matches!(
        declined.sent_copy,
        bifrost_types::SentCopy::NotRequested
    ));
    assert_eq!(declined.id, correlation("imapmsgid1:m1@example.com"));
}

/// The wire drops the Bcc while the filed Sent copy keeps it; both carry the
/// renderer's single `Date` first; an explicit `save_to_sent` overrides a
/// declining default; the receipt id is the APPENDUID-derived copy id.
#[tokio::test]
async fn send_message_files_the_bcc_bearing_copy_and_transmits_without_it() {
    let mut request = text_request("a@example.com");
    request.bcc = vec![bifrost_types::Address::bare("b@example.com")];
    request.save_to_sent = Some(true);
    let sent = send_through_peers(
        SendCall::Message(Box::new(request)),
        &[
            ("a@example.com", "250 recipient\r\n"),
            ("b@example.com", "250 recipient\r\n"),
        ],
        false,
        SentPeer::Reply("OK [APPENDUID 7 3] filed"),
    )
    .await;
    let receipt = sent.outcome.expect("the message was sent");
    let rendered = sent.rendered.unwrap();
    let appended = sent.appended.unwrap();
    assert_eq!(appended, rendered.sent_copy.clone().unwrap());
    assert!(
        header_block(&appended).contains("\r\nBcc: b@example.com"),
        "the Sent copy keeps the Bcc: {}",
        header_block(&appended)
    );
    assert!(
        !header_block(&rendered.raw).contains("Bcc:"),
        "the wire drops the Bcc: {}",
        header_block(&rendered.raw)
    );
    assert_eq!(sole_first_date(&rendered.raw), sole_first_date(&appended));
    let filed = crate::account::encode_object_id(
        &crate::types::MailboxName::new("Sent").unwrap(),
        crate::types::UidValidity::new(7).expect("nonzero epoch"),
        crate::types::Uid::new(3).expect("valid protocol test value"),
    );
    assert_eq!(
        receipt.id,
        bifrost_types::SubmissionRef::Message(filed.clone())
    );
    assert!(matches!(
        receipt.sent_copy,
        bifrost_types::SentCopy::Filed { id: Some(ref id) } if *id == filed
    ));
    assert!(receipt.recipients_not_accepted.is_empty());
}

/// A partial accept is a success that names the refused recipient, stamped
/// with the call's operation, and still files the Sent copy. With no Bcc the
/// copy is the transmitted body itself; the account default requests it; no
/// APPENDUID leaves the copy unidentified and the id the Message-ID.
#[tokio::test]
async fn send_message_partial_accept_reports_the_refused_recipient_and_still_files() {
    let mut request = text_request("a@example.com");
    request.cc = vec![bifrost_types::Address::bare("b@example.com")];
    let sent = send_through_peers(
        SendCall::Message(Box::new(request)),
        &[
            ("a@example.com", "250 recipient\r\n"),
            ("b@example.com", "550 no such user\r\n"),
        ],
        true,
        SentPeer::Reply("OK filed"),
    )
    .await;
    let receipt = sent.outcome.expect("a recipient accepted the message");
    let rendered = sent.rendered.unwrap();
    assert!(rendered.sent_copy.is_none());
    assert_eq!(sent.appended.unwrap(), rendered.raw);
    assert_refused(&receipt, "b@example.com");
    assert_eq!(
        receipt.id,
        correlation(&format!("imapmsgid1:{}", rendered.message_id))
    );
    assert!(matches!(
        receipt.sent_copy,
        bifrost_types::SentCopy::Filed { id: None }
    ));
}

/// The caller's bytes go out as given (Bcc stripped, `Date` never
/// restamped), the Sent copy is the verbatim original with its Bcc, and a
/// partial accept rides the receipt.
#[tokio::test]
async fn send_raw_message_transmits_as_given_and_files_the_verbatim_original() {
    let sent = send_through_peers(
        SendCall::Raw {
            raw: RAW_WITH_BCC,
            wire: RAW_ON_THE_WIRE,
            mail_from: "user@example.com",
            save_to_sent: Some(true),
        },
        &[
            ("a@example.com", "250 recipient\r\n"),
            ("b@example.com", "550 no such user\r\n"),
        ],
        false,
        SentPeer::Reply("OK filed"),
    )
    .await;
    let receipt = sent.outcome.expect("a recipient accepted the message");
    assert_eq!(sent.appended.unwrap(), RAW_WITH_BCC.as_bytes());
    assert_refused(&receipt, "b@example.com");
    assert_eq!(receipt.id, correlation("imapmsgid1:r1@example.com"));
    assert!(matches!(
        receipt.sent_copy,
        bifrost_types::SentCopy::Filed { id: None }
    ));
}

#[tokio::test]
async fn send_raw_message_with_a_bare_message_id_correlates_without_rewriting() {
    const RAW: &str =
        "From: user@example.com\r\nTo: a@example.com\r\nMessage-ID: r1@example.com\r\n\r\nbody\r\n";
    let sent = send_through_peers(
        SendCall::Raw {
            raw: RAW,
            wire: RAW,
            mail_from: "user@example.com",
            save_to_sent: Some(true),
        },
        &[("a@example.com", "250 recipient\r\n")],
        false,
        SentPeer::Reply("OK filed"),
    )
    .await;
    let receipt = sent.outcome.expect("sent");
    assert_eq!(sent.appended.unwrap(), RAW.as_bytes());
    assert_eq!(receipt.id, correlation("imapmsgid1:r1@example.com"));
}

/// Raw bytes carrying no Message-ID are sent and filed as given, never
/// given one, so the receipt's token is a local one promising no Message-ID
/// rather than `imapmsgid1:` naming an id no copy holds. Each send's token
/// is its own, so two sends of the same bytes are told apart.
#[tokio::test]
async fn send_raw_message_without_a_message_id_correlates_by_a_local_token() {
    const RAW: &str = "From: user@example.com\r\nTo: a@example.com\r\n\r\nbody\r\n";
    let mut tokens = Vec::new();
    for _ in 0..2 {
        let sent = send_through_peers(
            SendCall::Raw {
                raw: RAW,
                wire: RAW,
                mail_from: "user@example.com",
                save_to_sent: Some(true),
            },
            &[("a@example.com", "250 recipient\r\n")],
            false,
            SentPeer::Reply("OK filed"),
        )
        .await;
        let receipt = sent.outcome.expect("sent");
        assert_eq!(sent.appended.unwrap(), RAW.as_bytes());
        let bifrost_types::SubmissionRef::Correlation(token) = receipt.id else {
            panic!("no APPENDUID, so a correlation: {:?}", receipt.id);
        };
        assert!(token.0.starts_with("imaplocal1:"), "{token:?}");
        tokens.push(token);
    }
    assert_ne!(tokens[0], tokens[1]);
}

/// A raw read receipt goes out with `MAIL FROM:<>` although it names its
/// author, to its own recipients including the Bcc stripped from the
/// payload, and is filed to Sent as given.
#[tokio::test]
async fn send_raw_message_sends_a_read_receipt_with_the_null_reverse_path() {
    const RECEIPT: &str = "From: user@example.com\r\n\
        To: a@example.com\r\n\
        Bcc: b@example.com\r\n\
        Message-ID: <mdn1@example.com>\r\n\
        Content-Type: multipart/report; report-type=disposition-notification; boundary=x\r\n\
        \r\n\
        --x--\r\n";
    const RECEIPT_ON_THE_WIRE: &str = "From: user@example.com\r\n\
        To: a@example.com\r\n\
        Message-ID: <mdn1@example.com>\r\n\
        Content-Type: multipart/report; report-type=disposition-notification; boundary=x\r\n\
        \r\n\
        --x--\r\n";
    let sent = send_through_peers(
        SendCall::Raw {
            raw: RECEIPT,
            wire: RECEIPT_ON_THE_WIRE,
            mail_from: "",
            save_to_sent: Some(true),
        },
        &[
            ("a@example.com", "250 recipient\r\n"),
            ("b@example.com", "250 recipient\r\n"),
        ],
        false,
        SentPeer::Reply("OK filed"),
    )
    .await;
    let receipt = sent.outcome.expect("the receipt was sent");
    assert_eq!(sent.appended.unwrap(), RECEIPT.as_bytes());
    assert_eq!(receipt.id, correlation("imapmsgid1:mdn1@example.com"));
}

/// A declined Sent copy writes nothing to IMAP, whether the call declines
/// over a requesting default or leaves it to a declining one.
#[tokio::test]
async fn send_raw_message_declined_copy_writes_nothing() {
    for (save_to_sent, default) in [(Some(false), true), (None, false)] {
        let sent = send_through_peers(
            SendCall::Raw {
                raw: RAW_WITH_BCC,
                wire: RAW_ON_THE_WIRE,
                mail_from: "user@example.com",
                save_to_sent,
            },
            &[
                ("a@example.com", "250 recipient\r\n"),
                ("b@example.com", "250 recipient\r\n"),
            ],
            default,
            SentPeer::Silent,
        )
        .await;
        let receipt = sent.outcome.expect("the message was sent");
        assert!(matches!(
            receipt.sent_copy,
            bifrost_types::SentCopy::NotRequested
        ));
        assert_eq!(receipt.id, correlation("imapmsgid1:r1@example.com"));
    }
}

/// A refused Sent APPEND after a committed send is still `Ok`, the copy
/// reported not filed, SMTP not re-driven.
#[tokio::test]
async fn send_message_refused_sent_append_is_still_a_success() {
    let request = text_request("a@example.com");
    let sent = send_through_peers(
        SendCall::Message(Box::new(request)),
        &[("a@example.com", "250 recipient\r\n")],
        true,
        SentPeer::Reply("NO [OVERQUOTA] full"),
    )
    .await;
    let receipt = sent.outcome.expect("the message was sent");
    assert!(
        matches!(
            receipt.sent_copy,
            bifrost_types::SentCopy::NotFiled {
                reason: bifrost_types::SentCopyNotFiled::AppendFailed,
                detail: Some(_),
            }
        ),
        "{:?}",
        receipt.sent_copy
    );
}

/// A Sent APPEND cut off after its literal is `Uncertain` on a successful
/// receipt, SMTP not re-driven.
#[tokio::test]
async fn send_raw_message_cut_off_sent_append_is_uncertain() {
    let sent = send_through_peers(
        SendCall::Raw {
            raw: RAW_WITH_BCC,
            wire: RAW_ON_THE_WIRE,
            mail_from: "user@example.com",
            save_to_sent: None,
        },
        &[
            ("a@example.com", "250 recipient\r\n"),
            ("b@example.com", "250 recipient\r\n"),
        ],
        true,
        SentPeer::HangUp,
    )
    .await;
    let receipt = sent.outcome.expect("the message was sent");
    assert!(
        matches!(receipt.sent_copy, bifrost_types::SentCopy::Uncertain { .. }),
        "{:?}",
        receipt.sent_copy
    );
}

/// With every recipient refused nothing was sent: the call is `Err`, stamped
/// `Send`, and no Sent copy is attempted.
#[tokio::test]
async fn send_raw_message_with_every_recipient_refused_files_nothing() {
    let sent = send_through_peers(
        SendCall::Raw {
            raw: RAW_WITH_BCC,
            wire: RAW_ON_THE_WIRE,
            mail_from: "user@example.com",
            save_to_sent: Some(true),
        },
        &[
            ("a@example.com", "550 no such user\r\n"),
            ("b@example.com", "550 no such user\r\n"),
        ],
        true,
        SentPeer::Silent,
    )
    .await;
    let Err(err) = sent.outcome else {
        panic!("no recipient accepted the message");
    };
    assert_eq!(err.operation(), Some(AccountOperation::Send));
}

#[tokio::test]
async fn sent_filing_reconciles_the_stale_role_before_appending() {
    let folders = FolderRegistry::from_list(vec![crate::types::MailboxInfo {
        name: crate::types::MailboxName::new("PreviousSent").unwrap(),
        attributes: vec![crate::types::MailboxAttribute::Sent],
        ..Default::default()
    }]);
    folders.mark_personal_stale();
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1 LITERAL+")).await;
    let account = scripted_sync_account(conn, 1, false, None, folders);
    let script = async {
        let list = read_line(&mut server).await;
        assert!(list.contains("LIST"), "{list}");
        respond(
            &mut server,
            &format!(
                "* LIST (\\Sent) \"/\" CurrentSent\r\n{} OK listed\r\n",
                tag_of(&list)
            ),
        )
        .await;
        let append = read_line(&mut server).await;
        assert!(append.contains("APPEND \"CurrentSent\""), "{append}");
        let _body = crate::connection::test_support::read_exact(&mut server, 5).await;
        let _trailer = read_line(&mut server).await;
        respond(&mut server, &format!("{} OK saved\r\n", tag_of(&append))).await;
    };
    let (receipt, ()) = tokio::join!(
        crate::account::compose::append_to_sent_or_fallback(
            &account,
            bytes::Bytes::from_static(b"HELLO"),
            true,
            bifrost_types::CorrelationToken("imapmsgid1:m1@example.com".into()),
            None,
        ),
        script,
    );
    assert!(matches!(
        receipt.sent_copy,
        bifrost_types::SentCopy::Filed { .. }
    ));
}

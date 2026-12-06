use super::test_support::*;

/// The draft was marked deleted but the expunge failed: the send still
/// succeeds, and the discard failure is attributed to `DraftDiscard` with the
/// committed MarkedDeleted step: the follow-up is `draft_discard`, never a
/// re-driven send.
#[tokio::test]
async fn draft_send_reports_a_failed_expunge_with_its_partial_commit() {
    let receipt = draft_send_with_discard("OK stored", Some("NO [UNAVAILABLE] busy"))
        .await
        .expect("the message was sent");
    let error = assert_discard_failure(&receipt);
    assert_eq!(
        error
            .partial_commit()
            .expect("marked deleted is recorded")
            .steps()[0]
            .effect(),
        Some(bifrost_types::StepEffect::MarkedDeleted)
    );
}

/// A refused STORE committed nothing, so the discard failure is a plain error.
#[tokio::test]
async fn draft_send_reports_a_refused_discard_without_a_partial_commit() {
    let receipt = draft_send_with_discard("NO [UNAVAILABLE] busy", None)
        .await
        .expect("the message was sent");
    assert!(assert_discard_failure(&receipt).partial_commit().is_none());
}

/// A clean discard leaves the receipt without a discard failure.
#[tokio::test]
async fn draft_send_with_a_clean_discard_reports_none() {
    let receipt = draft_send_with_discard("OK stored", Some("OK expunged"))
        .await
        .expect("the message was sent");
    assert!(receipt.draft_discard.is_none());
}

/// The call's own `save_to_sent` overrides the account default in both
/// directions: a decline over a requesting default files nothing
/// (`NotRequested`), and a request over a declining default attempts the copy
/// (`NotFiled(NoSentFolder)`, the scripted account resolving no Sent folder).
/// Either way the receipt id is a correlation token, since no APPENDUID
/// identifies a Sent copy.
#[tokio::test]
async fn draft_send_save_to_sent_overrides_the_account_default() {
    let cases = [
        (true, Some(false), None),
        (
            false,
            Some(true),
            Some(bifrost_types::SentCopyNotFiled::NoSentFolder),
        ),
    ];
    for (default, save_to_sent, not_filed) in cases {
        let receipt = draft_send_scripted_saving(
            "IMAP4rev1 UIDPLUS",
            "OK stored",
            DiscardTail::UidExpunge("OK expunged"),
            default,
            save_to_sent,
            None,
        )
        .await
        .expect("the message was sent");
        match (not_filed, &receipt.sent_copy) {
            (None, bifrost_types::SentCopy::NotRequested) => {}
            (Some(expected), bifrost_types::SentCopy::NotFiled { reason, .. })
                if *reason == expected => {}
            (_, other) => panic!("default {default}, call {save_to_sent:?}: {other:?}"),
        }
        assert!(matches!(
            receipt.id,
            bifrost_types::SubmissionRef::Correlation(_)
        ));
    }
}

/// The draft FETCH answer naming another message in Drafts is another
/// client's change there: the folder is woken, once despite the later
/// commands on it; a FETCH carrying only the draft wakes nothing.
#[tokio::test]
async fn draft_send_fetch_naming_another_draft_wakes_drafts() {
    let woken = draft_send_through(DraftScript {
        fetch_extra: "* 2 FETCH (UID 4 FLAGS (\\Seen))\r\n",
        ..DraftScript::plain(SENT_DRAFT.to_owned())
    })
    .await;
    woken.outcome.expect("the send succeeds");
    assert_eq!(
        woken.wakes,
        vec![crate::account::folder_scope(
            &crate::types::MailboxName::new("Drafts").unwrap()
        )]
    );
    let quiet = draft_send_through(DraftScript::plain(SENT_DRAFT.to_owned())).await;
    quiet.outcome.expect("the send succeeds");
    assert!(quiet.wakes.is_empty(), "{:?}", quiet.wakes);
}

#[tokio::test]
async fn draft_send_stamps_the_queued_origination_instant() {
    draft_send_scripted_saving(
        "IMAP4rev1 UIDPLUS",
        "OK stored",
        DiscardTail::UidExpunge("OK expunged"),
        false,
        None,
        Some(std::time::UNIX_EPOCH + std::time::Duration::from_millis(750)),
    )
    .await
    .expect("the SMTP transcript contains the queued instant, floored to seconds");
}

/// A read receipt saved as a draft goes out as the raw lane sends one:
/// `MAIL FROM:<>` although it names its author, RCPT TO its own recipients
/// including a folded Bcc, which leaves the payload whole.
#[tokio::test]
async fn draft_send_sends_a_saved_read_receipt_with_the_null_reverse_path() {
    const RECEIPT: &str = "Date: Mon, 1 Jan 2001 00:00:00 +0000\r\n\
        From: user@example.com\r\n\
        To: a@example.com\r\n\
        Bcc: b@example.com,\r\n \
        c@example.com\r\n\
        Message-ID: <mdn1@example.com>\r\n\
        Content-Type: multipart/report; report-type=disposition-notification; boundary=x\r\n\
        \r\n\
        --x--\r\n";
    const RECEIPT_ON_THE_WIRE: &str = "Date: Sun, 9 Sep 2001 01:46:40 +0000\r\n\
        From: user@example.com\r\n\
        To: a@example.com\r\n\
        Message-ID: <mdn1@example.com>\r\n\
        Content-Type: multipart/report; report-type=disposition-notification; boundary=x\r\n\
        \r\n\
        --x--\r\n";
    let sent = draft_send_through(DraftScript {
        saved: RECEIPT.to_owned(),
        mail_from: "",
        rcpts: &["a@example.com", "b@example.com", "c@example.com"],
        ..DraftScript::plain(RECEIPT_ON_THE_WIRE.to_owned())
    })
    .await;
    let receipt = sent.outcome.expect("the receipt was sent");
    assert!(receipt.draft_discard.is_none());
}

/// A draft another client saved without a Message-ID is given one at
/// finalization, and the same id is on the wire, in the Sent copy and in
/// the receipt's correlation token.
#[tokio::test]
async fn draft_send_stamps_one_message_id_on_the_wire_the_sent_copy_and_the_receipt() {
    const SAVED: &str = "From: user@example.com\r\n\
        To: to@example.com\r\n\
        Subject: hi\r\n\
        \r\n\
        body\r\n";
    const FINALIZED: &str = "Date: Sun, 9 Sep 2001 01:46:40 +0000\r\n\
        Message-ID: <stamped.user@example.com>\r\n\
        From: user@example.com\r\n\
        To: to@example.com\r\n\
        Subject: hi\r\n\
        \r\n\
        body\r\n";
    let sent = draft_send_through(DraftScript {
        greeting_caps: "IMAP4rev1 LITERAL+ UIDPLUS",
        save_to_sent: Some(true),
        saved: SAVED.to_owned(),
        sent_append: Some("OK filed"),
        mint: |candidates| format!("stamped.{}", candidates[0].address),
        ..DraftScript::plain(FINALIZED.to_owned())
    })
    .await;
    let receipt = sent.outcome.expect("the message was sent");
    assert_eq!(sent.appended.unwrap(), FINALIZED.as_bytes());
    assert_eq!(
        receipt.id,
        bifrost_types::SubmissionRef::Correlation(bifrost_types::CorrelationToken(
            "imapmsgid1:stamped.user@example.com".into()
        ))
    );
}

/// Without UIDPLUS, `draft_send` still discards: `UID SEARCH DELETED` finds
/// only the draft just marked, so the plain EXPUNGE runs and the receipt is
/// clean.
#[tokio::test]
async fn draft_send_without_uidplus_discards_through_the_guarded_expunge() {
    let tail = DiscardTail::Fallback {
        deleted: "1",
        expunge: true,
    };
    let receipt = draft_send_scripted("IMAP4rev1", "OK stored", tail)
        .await
        .expect("the message was sent");
    assert!(receipt.draft_discard.is_none());
}

/// Without UIDPLUS and with another `\Deleted` message in Drafts, no EXPUNGE
/// is sent (the script would hang the send past its timeout): the draft stays
/// flagged, and the receipt carries an `Unsupported(DraftDiscard)` failure with
/// the MarkedDeleted step.
#[tokio::test]
async fn draft_send_without_uidplus_never_expunges_a_foreign_deleted_message() {
    let tail = DiscardTail::Fallback {
        deleted: "1 9",
        expunge: false,
    };
    let receipt = draft_send_scripted("IMAP4rev1", "OK stored", tail)
        .await
        .expect("the message was sent");
    let error = assert_discard_failure(&receipt);
    assert_eq!(
        error.kind(),
        &AccountErrorKind::Unsupported(AccountOperation::DraftDiscard)
    );
    assert_eq!(
        error
            .partial_commit()
            .expect("marked deleted is recorded")
            .steps()[0]
            .effect(),
        Some(bifrost_types::StepEffect::MarkedDeleted)
    );
}

/// The follow-up a failed post-send discard names is reachable on a bare
/// server: `draft_discard`, with the capabilities a server without UIDPLUS or
/// IMAP4rev2 really gets, goes to the wire and completes once the foreign
/// `\Deleted` message is gone.
#[tokio::test]
async fn draft_discard_on_a_bare_server_retries_a_failed_post_send_discard() {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let profile = crate::types::ServerProfile::new(Vec::new(), Vec::new());
    let account = ImapAccount::new(ImapAccountParts {
        capabilities: crate::account::capabilities::build_capabilities(
            &profile,
            &[],
            false,
            None,
            None,
            true,
            false,
            1,
        ),
        ..scripted_account_parts(conn, 1)
    });
    let script = tokio::spawn(async move {
        let line = read_line(&mut server).await;
        assert!(line.contains("SELECT"), "expected SELECT, got {line}");
        respond(
            &mut server,
            &format!(
                "* 1 EXISTS\r\n* 0 RECENT\r\n* FLAGS (\\Deleted)\r\n\
                 * OK [UIDVALIDITY 7] epoch\r\n{} OK selected\r\n",
                tag_of(&line)
            ),
        )
        .await;
        let line = read_line(&mut server).await;
        assert!(line.contains("UID STORE"), "expected UID STORE, got {line}");
        respond(&mut server, &format!("{} OK stored\r\n", tag_of(&line))).await;
        let line = read_line(&mut server).await;
        assert!(
            line.contains("UID SEARCH DELETED"),
            "expected UID SEARCH DELETED, got {line}"
        );
        respond(
            &mut server,
            &format!("* SEARCH 1\r\n{} OK searched\r\n", tag_of(&line)),
        )
        .await;
        let line = read_line(&mut server).await;
        assert!(
            line.ends_with(" EXPUNGE\r\n") && !line.contains("UID"),
            "expected a plain EXPUNGE, got {line}"
        );
        respond(
            &mut server,
            &format!("* 1 EXPUNGE\r\n{} OK expunged\r\n", tag_of(&line)),
        )
        .await;
        let line = read_line(&mut server).await;
        assert!(
            line.contains("UID SEARCH UID 1"),
            "expected the removal probe, got {line}"
        );
        respond(
            &mut server,
            &format!("* SEARCH\r\n{} OK searched\r\n", tag_of(&line)),
        )
        .await;
        server
    });
    let draft = crate::account::encode_object_id(
        &crate::types::MailboxName::new("Drafts").unwrap(),
        crate::types::UidValidity::new(7).expect("nonzero epoch"),
        crate::types::Uid::new(1).expect("valid protocol test value"),
    );
    tokio::time::timeout(
        Duration::from_secs(5),
        crate::account::compose::draft_discard(account, bifrost_types::DraftHandle(draft.0)),
    )
    .await
    .expect("draft_discard must finish")
    .expect("the retried discard completes");
    let _server = script.await.unwrap();
}

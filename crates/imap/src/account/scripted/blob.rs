use super::test_support::*;

/// The two blob openers are statically unsupported (`blob_range` is
/// `BlobRangeSupport::No`, and nothing mints a `BlobHandle`), so both must
/// terminate the stream with `Unsupported(<their own operation>)` and then
/// end immediately - never append `Done` after `Terminated`, hang, or
/// mis-tag the operation, which is what the engine's recovery mapping keys on.
#[tokio::test]
async fn the_blob_openers_terminate_unsupported_with_their_own_operation() {
    use bifrost_types::{
        Account, AccountErrorKind, AccountOperation, BlobCapabilities, BlobEncoding, BlobHandle,
        BlobId, ByteRange,
    };
    use futures::StreamExt;

    let (conn, _server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);

    let handle = || BlobHandle {
        id: BlobId("imapblob1:INBOX:1:2:1.2".to_owned()),
        size: None,
        content_type: None,
        digest: None,
        capabilities: BlobCapabilities {
            supports_range: false,
            supports_parallel: false,
            digest_available_pre_download: false,
            encoding: BlobEncoding::Raw8Bit,
        },
    };

    for (mut stream, op) in [
        (account.open_blob(handle()), AccountOperation::OpenBlob),
        (
            account.open_blob_range(
                handle(),
                ByteRange {
                    start: 0,
                    length: Some(16),
                },
            ),
            AccountOperation::OpenBlobRange,
        ),
    ] {
        let first = stream.next().await.expect("the stream emits a terminal");
        let SyncEvent::Terminated(err) = first else {
            panic!("expected Terminated, got {first:?}");
        };
        assert_eq!(err.kind(), &AccountErrorKind::Unsupported(op));
        assert_eq!(err.operation(), Some(op));
        assert!(stream.next().await.is_none(), "Terminated ends the stream");
    }
}

/// `open_raw_rfc822` must STREAM, not buffer the whole message.
///
/// The transcript gates the rest of the FETCH (a FLAGS-only fragment for the
/// same UID and the tagged OK) behind the test having already received the
/// body, so a buffered `uid_fetch` - which emits nothing until the tagged
/// completion - deadlocks and fails on the timeout instead of quietly holding
/// an arbitrarily large message in one `Vec<FetchResponse>`. The fragment
/// also pins that a body-less response for the UID beside the body is not a
/// missing body.
#[tokio::test]
async fn open_raw_rfc822_emits_chunks_before_the_tagged_completion() {
    use bytes::Bytes;
    use futures::StreamExt;

    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let (gate_tx, gate_rx) = tokio::sync::oneshot::channel::<()>();

    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        assert!(
            select.contains("EXAMINE") || select.contains("SELECT"),
            "expected a select, got {select}"
        );
        respond(
            &mut server,
            &format!(
                "* FLAGS (\\Answered \\Flagged \\Deleted \\Seen \\Draft)\r\n\
                 * 1 EXISTS\r\n\
                 * 0 RECENT\r\n\
                 * OK [UIDVALIDITY 5] ok\r\n\
                 * OK [UIDNEXT 9] ok\r\n\
                 {} OK [READ-ONLY] done\r\n",
                tag_of(&select)
            ),
        )
        .await;

        let fetch = read_line(&mut server).await;
        assert!(
            fetch.contains("BODY.PEEK[]<0.4194304>"),
            "expected a ranged UID FETCH, got {fetch}"
        );
        respond(&mut server, "* 1 FETCH (UID 7 BODY[]<0> {5}\r\nhello)\r\n").await;
        // Nothing more until the consumer has seen the first chunk.
        gate_rx.await.expect("the consumer must reach the gate");
        respond(
            &mut server,
            &format!(
                "* 1 FETCH (UID 7 FLAGS (\\Seen))\r\n{} OK FETCH done\r\n",
                tag_of(&fetch)
            ),
        )
        .await;
        server
    });

    let message = crate::account::encode_object_id(
        &folder,
        crate::types::UidValidity::new(5).expect("nonzero epoch"),
        crate::types::Uid::new(7).expect("valid protocol test value"),
    );
    let mut stream = crate::account::blob::open_raw_rfc822(account, message);

    let first = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("a chunk must arrive before the tagged OK")
        .expect("the stream emits a batch");
    let SyncEvent::Batch(batch) = first else {
        panic!("expected a Batch, got {first:?}");
    };
    assert_eq!(batch.items, vec![Bytes::from_static(b"hello")]);
    gate_tx.send(()).expect("the script is still running");

    let mut rest = Vec::new();
    let mut done = false;
    while let Some(event) = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the stream must finish")
    {
        match event {
            SyncEvent::Batch(batch) => rest.extend(batch.items),
            SyncEvent::Done(_) => {
                done = true;
                break;
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
    assert!(done, "a short first range completes the read with Done");
    assert!(rest.is_empty(), "one message body, emitted once: {rest:?}");
    let _server = script.await.unwrap();
}

/// An expunged UID (tagged OK, no FETCH response for it) is `NotFound`, keyed
/// by the submitted id, not a successful empty read.
#[tokio::test]
async fn a_raw_read_of_an_expunged_uid_is_not_found() {
    let events = raw_read_events("").await;
    let [SyncEvent::Terminated(err)] = events.as_slice() else {
        panic!("expected one Terminated, got {events:?}");
    };
    assert_eq!(
        err.kind(),
        &AccountErrorKind::NotFound(ResourceKind::Message)
    );
    assert_eq!(err.operation(), Some(AccountOperation::OpenRawRfc822));
}

/// A response for another UID is not this message's body.
#[tokio::test]
async fn a_raw_read_ignores_responses_for_other_uids() {
    let (events, woken) =
        raw_read_events_and_wakes("* 2 FETCH (UID 8 BODY[] {3}\r\nabc)\r\n").await;
    assert!(
        matches!(
            events.as_slice(),
            [SyncEvent::Terminated(err)]
                if err.kind() == &AccountErrorKind::NotFound(ResourceKind::Message)
        ),
        "{events:?}"
    );
    // The other UID's row is never the read's answer, but it is another
    // client's change in the selected folder, so it wakes the folder.
    assert!(woken);
    let (_, woken) = raw_read_events_and_wakes("* 1 FETCH (UID 7 BODY[]<0> {0}\r\n)\r\n").await;
    assert!(!woken, "the read's own answer is not evidence");
}

/// A UID answered without its body, or with two different bodies, is the
/// server's protocol violation.
#[tokio::test]
async fn a_raw_read_refuses_a_missing_or_conflicting_body() {
    for answer in [
        "* 1 FETCH (UID 7 FLAGS (\\Seen))\r\n",
        "* 1 FETCH (UID 7 BODY[]<0> NIL)\r\n",
        "* 1 FETCH (UID 7 BODY[]<0> {3}\r\nabc)\r\n* 1 FETCH (UID 7 BODY[]<0> {3}\r\nxyz)\r\n",
        // An exact-origin answer beside an originless one for the same UID
        // is never resolved by the whole-body fallback.
        "* 1 FETCH (UID 7 BODY[]<0> {3}\r\nabc)\r\n* 1 FETCH (UID 7 BODY[] {3}\r\nabc)\r\n",
    ] {
        let events = raw_read_events(answer).await;
        assert!(
            matches!(
                events.as_slice(),
                [.., SyncEvent::Terminated(err)]
                    if matches!(err.kind(), AccountErrorKind::Protocol(_))
            ),
            "{answer:?}: {events:?}"
        );
    }
}

/// A zero-octet body is a delivered message; an identical repeat is emitted
/// once.
#[tokio::test]
async fn a_raw_read_delivers_an_empty_body_and_tolerates_an_identical_repeat() {
    let events = raw_read_events("* 1 FETCH (UID 7 BODY[]<0> {0}\r\n)\r\n").await;
    assert!(
        matches!(events.as_slice(), [SyncEvent::Batch(b), SyncEvent::Done(_)] if b.items == vec![bytes::Bytes::new()]),
        "{events:?}"
    );
    let events = raw_read_events(
        "* 1 FETCH (UID 7 BODY[]<0> {3}\r\nabc)\r\n* 1 FETCH (UID 7 BODY[]<0> {3}\r\nabc)\r\n",
    )
    .await;
    assert!(
        matches!(events.as_slice(), [SyncEvent::Batch(_), SyncEvent::Done(_)]),
        "{events:?}"
    );
}

/// Read UID 7 through the ranged raw-read core with a tiny `range`, answering
/// each command in turn. Each answer is the untagged text plus the tagged
/// status, with `{tag}` standing for the command's tag. Returns the outcome,
/// the published batches and the command lines the server saw after EXAMINE.
async fn ranged_read(
    budget: usize,
    range: usize,
    answers: Vec<&'static str>,
) -> (
    Result<crate::account::blob::RawFetchOutcome, crate::account::blob::BlobError>,
    Vec<bytes::Bytes>,
    Vec<String>,
) {
    let (conn, mut server) = driver_pair(&preauth_greeting("IMAP4rev1")).await;
    let account = scripted_account(conn, 1);
    let folder = crate::types::MailboxName::new("INBOX").unwrap();
    let script = tokio::spawn(async move {
        let select = read_line(&mut server).await;
        respond(
            &mut server,
            &format!(
                "* FLAGS (\\Seen)\r\n* 1 EXISTS\r\n* 0 RECENT\r\n\
                 * OK [UIDVALIDITY 5] ok\r\n{} OK [READ-ONLY] done\r\n",
                tag_of(&select)
            ),
        )
        .await;
        let mut seen = Vec::new();
        for answer in answers {
            let line = read_line(&mut server).await;
            respond(&mut server, &answer.replace("{tag}", tag_of(&line))).await;
            seen.push(line);
        }
        (server, seen)
    });
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    let read = async move {
        crate::account::blob::run_fetch(
            &account,
            &folder,
            (
                None,
                Some(crate::account::ImapMessageView::Legacy),
                crate::types::UidValidity::new(5).expect("valid protocol test value"),
            ),
            7,
            AccountOperation::OpenRawRfc822,
            budget,
            crate::account::blob::UidPersistence::Session,
            crate::account::blob::RawReadMode::Chunked { range },
            &tx,
        )
        .await
    };
    let collect = async {
        let mut items = Vec::new();
        while let Some(event) = rx.recv().await {
            if let SyncEvent::Batch(batch) = event {
                items.extend(batch.items);
            }
        }
        items
    };
    let (outcome, items) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(read, collect)
    })
    .await
    .expect("the ranged read must finish");
    let (_server, seen) = script.await.unwrap();
    (outcome, items, seen)
}

fn is_protocol(
    outcome: &Result<crate::account::blob::RawFetchOutcome, crate::account::blob::BlobError>,
) -> bool {
    matches!(
        outcome,
        Err(crate::account::blob::BlobError::Imap(
            crate::Error::Provider(crate::error::ProviderFailure::Protocol(_))
        ))
    )
}

/// A FETCH that leaves the UID unanswered beside a row without a UID does
/// not prove the message gone: a membership probe decides. Listed, the read
/// fails as a missing field; omitted, it is absent; a failed probe answers
/// nothing.
#[tokio::test]
async fn a_raw_read_beside_a_uid_less_row_probes_before_reporting_absence() {
    const UID_LESS: &str = "* 1 FETCH (BODY[]<0> {3}\r\nabc)\r\n{tag} OK done\r\n";

    let (outcome, items, seen) =
        ranged_read(1024, 16, vec![UID_LESS, "* SEARCH 7\r\n{tag} OK done\r\n"]).await;
    assert!(items.is_empty(), "nothing attributable was published");
    assert!(seen[1].contains("UID SEARCH UID 7"), "{seen:?}");
    assert!(
        matches!(
            outcome,
            Err(crate::account::blob::BlobError::Imap(
                crate::Error::Provider(crate::error::ProviderFailure::Missing(_))
            ))
        ),
        "a live message must not read as gone"
    );

    let (outcome, _, _) =
        ranged_read(1024, 16, vec![UID_LESS, "* SEARCH\r\n{tag} OK done\r\n"]).await;
    assert!(
        matches!(outcome, Ok(crate::account::blob::RawFetchOutcome::Absent)),
        "the probe found no message"
    );

    // Even a refusal whose code reads as absence is classified against the
    // folder: the probe established nothing about the message.
    let (outcome, items, _) =
        ranged_read(1024, 16, vec![UID_LESS, "{tag} NO [NONEXISTENT] gone\r\n"]).await;
    assert!(items.is_empty());
    let Err(crate::account::blob::BlobError::Account(error)) = outcome else {
        panic!("a failed probe is the probe's error, never an outcome");
    };
    assert!(
        !error.permits_absence_inference(ResourceKind::Message),
        "{error:?}"
    );
}

/// A message longer than one range is read range by range, each published as
/// its own batch, and a short range ends it.
#[tokio::test]
async fn a_raw_read_walks_the_body_in_ranges() {
    let (outcome, items, seen) = ranged_read(
        1024,
        4,
        vec![
            "* 1 FETCH (UID 7 BODY[]<0> {4}\r\nhell)\r\n{tag} OK done\r\n",
            "* 1 FETCH (UID 7 BODY[]<4> {4}\r\no wo)\r\n{tag} OK done\r\n",
            "* 1 FETCH (UID 7 BODY[]<8> {3}\r\nrld)\r\n{tag} OK done\r\n",
        ],
    )
    .await;
    assert!(
        matches!(
            outcome,
            Ok(crate::account::blob::RawFetchOutcome::Delivered)
        ),
        "{:?}",
        outcome.is_ok()
    );
    assert_eq!(
        items,
        [&b"hell"[..], b"o wo", b"rld"].map(bytes::Bytes::from_static)
    );
    for (line, range) in seen.iter().zip(["<0.4>", "<4.4>", "<8.4>"]) {
        assert!(line.contains(&format!("BODY.PEEK[]{range}")), "{line}");
    }
}

/// A body that is an exact multiple of the range ends on an empty range,
/// which is not a batch.
#[tokio::test]
async fn a_raw_read_ends_on_an_empty_range() {
    let (outcome, items, seen) = ranged_read(
        1024,
        4,
        vec![
            "* 1 FETCH (UID 7 BODY[]<0> {4}\r\nabcd)\r\n{tag} OK done\r\n",
            "* 1 FETCH (UID 7 BODY[]<4> \"\")\r\n{tag} OK done\r\n",
        ],
    )
    .await;
    assert!(matches!(
        outcome,
        Ok(crate::account::blob::RawFetchOutcome::Delivered)
    ));
    assert_eq!(items, [bytes::Bytes::from_static(b"abcd")]);
    assert_eq!(seen.len(), 2);
}

/// A message expunged after a prefix was published is `Absent`, which the
/// raw read reports as the message having disappeared, never as a complete
/// download of the prefix. A tagged failure after a published range is an
/// error for the same reason.
#[tokio::test]
async fn a_raw_read_that_loses_its_message_mid_body_is_not_delivered() {
    let (outcome, items, _) = ranged_read(
        1024,
        4,
        vec![
            "* 1 FETCH (UID 7 BODY[]<0> {4}\r\nabcd)\r\n{tag} OK done\r\n",
            "{tag} OK done\r\n",
        ],
    )
    .await;
    assert!(matches!(
        outcome,
        Ok(crate::account::blob::RawFetchOutcome::Absent)
    ));
    assert_eq!(items, [bytes::Bytes::from_static(b"abcd")]);

    let (outcome, _, _) = ranged_read(
        1024,
        4,
        vec![
            "* 1 FETCH (UID 7 BODY[]<0> {4}\r\nabcd)\r\n{tag} OK done\r\n",
            "{tag} NO gone\r\n",
        ],
    )
    .await;
    assert!(outcome.is_err());
}

/// A server that ignores the range and answers the whole body: a reply
/// longer than the range cannot be a slice and is the message; a short
/// originless reply might be a silently cut prefix, so it is dropped
/// unpublished and the message is read whole.
#[tokio::test]
async fn a_raw_read_survives_a_server_that_ignores_the_range() {
    let (outcome, items, seen) = ranged_read(
        1024,
        4,
        vec!["* 1 FETCH (UID 7 BODY[] {11}\r\nhello world)\r\n{tag} OK done\r\n"],
    )
    .await;
    assert!(matches!(
        outcome,
        Ok(crate::account::blob::RawFetchOutcome::Delivered)
    ));
    assert_eq!(items, [bytes::Bytes::from_static(b"hello world")]);
    assert_eq!(seen.len(), 1);

    let (outcome, items, seen) = ranged_read(
        1024,
        4,
        vec![
            "* 1 FETCH (UID 7 BODY[] {4}\r\nhell)\r\n{tag} OK done\r\n",
            "* 1 FETCH (UID 7 BODY[] {11}\r\nhello world)\r\n{tag} OK done\r\n",
        ],
    )
    .await;
    assert!(matches!(
        outcome,
        Ok(crate::account::blob::RawFetchOutcome::Delivered)
    ));
    assert_eq!(items, [bytes::Bytes::from_static(b"hello world")]);
    assert!(
        seen[1].contains("BODY.PEEK[]") && !seen[1].contains("BODY.PEEK[]<"),
        "{}",
        seen[1]
    );
}

/// A ranged answer at the wrong origin, longer than requested, or without
/// its origin after the first range is the server's protocol violation.
#[tokio::test]
async fn a_raw_read_refuses_a_misframed_range() {
    for second in [
        "* 1 FETCH (UID 7 BODY[]<5> {4}\r\nefgh)\r\n{tag} OK done\r\n",
        "* 1 FETCH (UID 7 BODY[]<4> {5}\r\nefghi)\r\n{tag} OK done\r\n",
        "* 1 FETCH (UID 7 BODY[] {4}\r\nefgh)\r\n{tag} OK done\r\n",
    ] {
        let (outcome, _, _) = ranged_read(
            1024,
            4,
            vec![
                "* 1 FETCH (UID 7 BODY[]<0> {4}\r\nabcd)\r\n{tag} OK done\r\n",
                second,
            ],
        )
        .await;
        assert!(is_protocol(&outcome), "{second:?}");
    }
}

/// The budget bounds what the whole read may be sent, not only what it
/// accepts: octets a peer wasted repeating one range are not granted again
/// to the next.
#[tokio::test]
async fn a_raw_read_charges_repeated_ranges_against_its_budget() {
    let (outcome, items, _) = ranged_read(
        8,
        4,
        vec![
            "* 1 FETCH (UID 7 BODY[]<0> {4}\r\nabcd)\r\n\
             * 1 FETCH (UID 7 BODY[]<0> {4}\r\nabcd)\r\n{tag} OK done\r\n",
            "* 1 FETCH (UID 7 BODY[]<4> {4}\r\nefgh)\r\n{tag} OK done\r\n",
        ],
    )
    .await;
    assert!(
        matches!(
            outcome,
            Err(crate::account::blob::BlobError::Imap(
                crate::Error::ResultLimit(crate::error::ResultLimit::Fetch { .. })
            ))
        ),
        "{:?}",
        outcome.is_ok()
    );
    assert_eq!(items, [bytes::Bytes::from_static(b"abcd")]);
}

/// At the cumulative budget a one-octet probe tells a message of exactly the
/// budget (empty answer) from one past it, whose extra octet is never
/// published.
#[tokio::test]
async fn a_raw_read_probes_one_octet_at_its_budget() {
    let (outcome, items, seen) = ranged_read(
        4,
        4,
        vec![
            "* 1 FETCH (UID 7 BODY[]<0> {4}\r\nabcd)\r\n{tag} OK done\r\n",
            "* 1 FETCH (UID 7 BODY[]<4> \"\")\r\n{tag} OK done\r\n",
        ],
    )
    .await;
    assert!(matches!(
        outcome,
        Ok(crate::account::blob::RawFetchOutcome::Delivered)
    ));
    assert_eq!(items, [bytes::Bytes::from_static(b"abcd")]);
    assert!(seen[1].contains("BODY.PEEK[]<4.1>"), "{}", seen[1]);

    let (outcome, items, _) = ranged_read(
        4,
        4,
        vec![
            "* 1 FETCH (UID 7 BODY[]<0> {4}\r\nabcd)\r\n{tag} OK done\r\n",
            "* 1 FETCH (UID 7 BODY[]<4> {1}\r\ne)\r\n{tag} OK done\r\n",
        ],
    )
    .await;
    assert!(
        matches!(
            outcome,
            Err(crate::account::blob::BlobError::Imap(
                crate::Error::ResultLimit(crate::error::ResultLimit::Fetch { limit: 4, .. })
            ))
        ),
        "{:?}",
        outcome.is_ok()
    );
    assert_eq!(items, [bytes::Bytes::from_static(b"abcd")]);
}

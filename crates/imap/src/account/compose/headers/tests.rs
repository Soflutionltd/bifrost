use super::*;
use bifrost_types::{AccountErrorKind, Address, RequestErrorKind};

fn reverse_path(parsed: &ParsedDraft) -> &Address {
    parsed
        .envelope
        .from
        .as_ref()
        .expect("an ordinary message has a reverse path")
}

/// A read receipt, raw or saved as a draft, goes out with the null reverse
/// path whatever its From says, to its own To/Cc/Bcc deduplicated by mailbox
/// (first spelling kept), with Bcc still stripped from the payload.
#[test]
fn a_read_receipt_is_submitted_with_the_null_reverse_path() {
    let default_from = Address::bare("fallback@sender.test");
    for report_type in [
        "disposition-notification",
        "\"Disposition-Notification\"",
        "global-disposition-notification",
    ] {
        let raw = format!(
            "From: Me <me@sender.test>\r\nTo: Ann <ann@to.test>\r\nCc: ann@TO.test\r\nBcc: blind@bcc.test\r\nMessage-ID: <mdn@sender.test>\r\nContent-Type: multipart/report; report-type={report_type}; boundary=b\r\n\r\n--b--\r\n"
        );
        for op in [AccountOperation::Send, AccountOperation::DraftSend] {
            let parsed =
                parse_draft_for_submission(raw.as_bytes(), &default_from, op).expect("receipt");
            assert!(parsed.envelope.from.is_none(), "{report_type}");
            let recipients: Vec<_> = parsed
                .envelope
                .recipients
                .iter()
                .map(|a| (a.name.as_deref(), a.address.as_str()))
                .collect();
            assert_eq!(
                recipients,
                [(Some("Ann"), "ann@to.test"), (None, "blind@bcc.test")]
            );
            assert!(!String::from_utf8_lossy(&parsed.body).contains("Bcc:"));
        }
    }

    // Any other report, or no report, keeps the author's reverse path.
    let raw = b"From: me@sender.test\r\nTo: ann@to.test\r\nContent-Type: multipart/report; report-type=delivery-status; boundary=b\r\n\r\n--b--\r\n";
    let parsed =
        parse_draft_for_submission(raw, &default_from, AccountOperation::Send).expect("report");
    assert_eq!(reverse_path(&parsed).address, "me@sender.test");
}

#[test]
fn an_ambiguous_read_receipt_is_refused() {
    let default_from = Address::bare("fallback@sender.test");
    for raw in [
        // Two report types: parameter order would decide the path.
        "To: a@b.test\r\nContent-Type: multipart/report; report-type=delivery-status; report-type=disposition-notification\r\n\r\nx",
        // An encoded word, which only a tolerant reader decodes.
        "To: a@b.test\r\nContent-Type: multipart/report; report-type=\"=?UTF-8?Q?disposition-notification?=\"\r\n\r\nx",
        // A second Content-Type field.
        "To: a@b.test\r\nContent-Type: multipart/report; report-type=disposition-notification\r\nContent-Type: text/plain\r\n\r\nx",
        // Nobody to send it to.
        "From: me@sender.test\r\nContent-Type: multipart/report; report-type=disposition-notification\r\n\r\nx",
        // A recipient that does not parse.
        "To: a@b.test, broken\r\nContent-Type: multipart/report; report-type=disposition-notification\r\n\r\nx",
    ] {
        let err = parse_draft_for_submission(raw.as_bytes(), &default_from, AccountOperation::Send)
            .expect_err(raw);
        assert_eq!(
            *err.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed),
            "{raw}"
        );
    }
}

/// The same bytes route from the newest resent set through raw send and
/// from the original fields through draft send; both hide every blind copy.
#[test]
fn raw_send_routes_a_resend_and_draft_send_stays_original() {
    let default_from = Address::bare("fallback@sender.test");
    let raw = b"Resent-Date: Mon, 7 Dec 2026 10:00:00 +0000\r\nResent-From: resender@example.test\r\nResent-To: new@example.test\r\nResent-Bcc: new-blind@example.test\r\nDate: Sun, 6 Dec 2026 10:00:00 +0000\r\nFrom: author@example.test\r\nTo: original@example.test\r\nBcc: old-blind@example.test\r\nMessage-ID: <m@example.test>\r\n\r\nbody\r\n";
    let routed = |op| {
        let parsed = parse_draft_for_submission(raw, &default_from, op).expect("send");
        let body = String::from_utf8_lossy(&parsed.body).into_owned();
        assert!(!body.contains("blind"), "{body}");
        let recipients: Vec<_> = parsed
            .envelope
            .recipients
            .iter()
            .map(|a| a.address.clone())
            .collect();
        (reverse_path(&parsed).address.clone(), recipients)
    };
    assert_eq!(
        routed(AccountOperation::Send),
        (
            "resender@example.test".to_owned(),
            vec![
                "new@example.test".to_owned(),
                "new-blind@example.test".to_owned()
            ]
        )
    );
    assert_eq!(
        routed(AccountOperation::DraftSend),
        (
            "author@example.test".to_owned(),
            vec![
                "original@example.test".to_owned(),
                "old-blind@example.test".to_owned()
            ]
        )
    );

    // A resend naming nobody never falls back to the original recipients,
    // and a read receipt cannot also be a resend.
    for raw in [
        "Resent-Date: Mon, 7 Dec 2026 10:00:00 +0000\r\nResent-From: r@example.test\r\nTo: original@example.test\r\n\r\nx",
        "Resent-Date: Mon, 7 Dec 2026 10:00:00 +0000\r\nResent-From: r@example.test\r\nResent-To: new@example.test\r\nTo: a@b.test\r\nContent-Type: multipart/report; report-type=disposition-notification\r\n\r\nx",
    ] {
        let err = parse_draft_for_submission(raw.as_bytes(), &default_from, AccountOperation::Send)
            .expect_err(raw);
        assert_eq!(
            *err.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed),
            "{raw}"
        );
        parse_draft_for_submission(raw.as_bytes(), &default_from, AccountOperation::DraftSend)
            .expect(raw);
    }
}

#[test]
fn draft_send_round_trips_escaped_and_encoded_display_names() {
    for name in ["a\", b", "a\\, b", "Janne \u{e4}"] {
        let address = bifrost_types::Address::named(name, "x@y");
        let wire_address = bifrost_mime::format_address(&address);
        let raw = format!(
            "From: {wire_address}\r\nTo: {wire_address}\r\nBcc: {wire_address}\r\nMessage-ID: <id@test>\r\n\r\nbody"
        );
        let parsed = parse_draft_for_submission(
            raw.as_bytes(),
            &bifrost_types::Address::bare("fallback@test"),
            AccountOperation::DraftSend,
        )
        .expect("rendered addresses parse");
        assert_eq!(reverse_path(&parsed).name.as_deref(), Some(name));
        assert_eq!(reverse_path(&parsed).address, "x@y");
        assert_eq!(parsed.envelope.recipients.len(), 2);
        for recipient in &parsed.envelope.recipients {
            assert_eq!(recipient.address, "x@y");
            assert_eq!(recipient.name.as_deref(), Some(name));
        }
        assert_eq!(parsed.message_id.as_deref(), Some("id@test"));
        let body = String::from_utf8(parsed.body).expect("UTF-8 draft");
        assert!(!body.contains("Bcc:"));
        assert!(body.ends_with("\r\n\r\nbody"));
    }
}

#[test]
fn draft_send_refuses_rejected_envelope_addresses() {
    for field in ["From", "Sender", "To", "Cc", "Bcc"] {
        let raw = format!(
            "From: sender@example.test\r\nTo: recipient@example.test\r\n{field}: accepted@example.test, rejected-item\r\n\r\nbody"
        );
        let error = parse_draft_for_submission(
            raw.as_bytes(),
            &bifrost_types::Address::bare("fallback@example.test"),
            AccountOperation::DraftSend,
        )
        .expect_err("a rejected envelope address must stop draft submission");

        assert_eq!(
            error.kind(),
            &bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed),
            "field {field}"
        );
        assert_eq!(
            error.operation(),
            Some(AccountOperation::DraftSend),
            "field {field}"
        );
    }
}

#[test]
fn draft_send_strips_bcc_into_envelope() {
    let raw = b"From: Me <me@sender.test>\r\n\
To: Ann <ann@to.test>\r\n\
Cc: cc@cc.test\r\n\
Bcc: blind1@bcc.test, Blind Two <blind2@bcc.test>\r\n\
Subject: Hi\r\n\
Message-ID: <draft-123@sender.test>\r\n\
\r\n\
body text\r\n";
    let default_from = bifrost_types::Address::bare("fallback@sender.test");
    let parsed = parse_draft_for_submission(raw, &default_from, AccountOperation::DraftSend)
        .expect("parses");

    // Bcc addresses are folded into the envelope recipients.
    let recipients: Vec<&str> = parsed
        .envelope
        .recipients
        .iter()
        .map(|a| a.address.as_str())
        .collect();
    assert_eq!(
        recipients,
        [
            "ann@to.test",
            "cc@cc.test",
            "blind1@bcc.test",
            "blind2@bcc.test"
        ]
    );
    assert_eq!(reverse_path(&parsed).address, "me@sender.test");
    assert_eq!(parsed.message_id.as_deref(), Some("draft-123@sender.test"));

    // Bcc header is stripped from the transmitted body; To/Cc remain.
    let body = String::from_utf8(parsed.body).expect("utf8");
    assert!(!body.to_ascii_lowercase().contains("bcc:"));
    assert!(body.contains("To: Ann <ann@to.test>"));
    assert!(body.contains("Cc: cc@cc.test"));
    assert!(body.contains("body text"));
}

#[test]
fn submission_rejects_message_id_with_invalid_utf8() {
    let raw = b"To: recipient@example.test\r\nMessage-ID: (comment)\r\n\t<id\xff@example.test>\r\n\r\nbody";
    for op in [AccountOperation::Send, AccountOperation::DraftSend] {
        let error = parse_draft_for_submission(raw, &Address::bare("sender@example.test"), op)
            .expect_err("the receipt must not contain a lossy identifier");
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Request(RequestErrorKind::Malformed)
        );
        assert_eq!(error.operation(), Some(op));
    }
}

/// Parsing reports only an id the bytes carry: one it minted would name a
/// Message-ID no copy of the message holds.
#[test]
fn parsing_never_mints_a_message_id() {
    for raw in [
        &b"From: shared@example.test\r\nSender: delegate@example.test\r\nTo: target@example.test\r\n\r\nbody"[..],
        b"To: target@example.test\r\nMessage-ID: malformed\r\n\r\nbody",
    ] {
        let parsed =
            parse_draft_for_submission(raw, &Address::bare("default@example.test"), AccountOperation::Send)
                .expect("submission");
        assert_eq!(parsed.message_id, None);
    }
}

#[test]
fn draft_send_falls_back_to_default_from_and_requires_recipient() {
    let default_from = bifrost_types::Address::bare("fallback@sender.test");

    // No From header: reverse path falls back to default_from.
    let raw = b"To: ann@to.test\r\n\r\nhi\r\n";
    let parsed = parse_draft_for_submission(raw, &default_from, AccountOperation::DraftSend)
        .expect("parses");
    assert_eq!(reverse_path(&parsed).address, "fallback@sender.test");

    // No recipients at all: malformed.
    let raw = b"From: me@sender.test\r\n\r\nhi\r\n";
    let err = parse_draft_for_submission(raw, &default_from, AccountOperation::DraftSend)
        .expect_err("no recipients");
    assert_eq!(
        *err.kind(),
        AccountErrorKind::Request(RequestErrorKind::Malformed)
    );
}

#[test]
fn draft_send_preserves_non_utf8_body_bytes_verbatim() {
    // An 8-bit / binary body octet (here 0xFF, invalid UTF-8) must
    // survive byte-exact in the transmitted body. The previous
    // `from_utf8_lossy` path turned it into U+FFFD (0xEF 0xBF 0xBD).
    let mut raw = b"From: me@sender.test\r\nTo: ann@to.test\r\n\r\n".to_vec();
    raw.extend_from_slice(&[0xFF, 0x00, 0xFE, b'\r', b'\n']);
    let default_from = bifrost_types::Address::bare("fallback@sender.test");
    let parsed = parse_draft_for_submission(&raw, &default_from, AccountOperation::DraftSend)
        .expect("parses");

    // Body retains the verbatim 8-bit octets; no U+FFFD substitution.
    assert!(parsed.body.ends_with(&[0xFF, 0x00, 0xFE, b'\r', b'\n']));
    assert!(!parsed.body.windows(3).any(|w| w == [0xEF, 0xBF, 0xBD]));
}

#[test]
fn draft_send_bare_lf_split_and_strip_keeps_lf_endings() {
    // A bare-LF draft (no CRLF) must split on `\n\n` and the rebuilt
    // body must not gain a stray CRLF separator (no mixed endings).
    let raw = b"From: me@sender.test\nTo: ann@to.test\nBcc: blind@bcc.test\n\nbody line\n";
    let default_from = bifrost_types::Address::bare("fallback@sender.test");
    let parsed = parse_draft_for_submission(raw, &default_from, AccountOperation::DraftSend)
        .expect("parses");

    let body = parsed.body;
    // Bcc folded into recipients.
    assert!(
        parsed
            .envelope
            .recipients
            .iter()
            .any(|a| a.address == "blind@bcc.test")
    );
    // No CRLF anywhere: the bare-LF draft stays bare-LF.
    assert!(!body.windows(2).any(|w| w == b"\r\n"));
    // Bcc header line is gone; To survives.
    let text = String::from_utf8(body).expect("ascii");
    assert!(!text.to_ascii_lowercase().contains("bcc:"));
    assert!(text.contains("To: ann@to.test"));
    assert!(text.contains("body line"));
}

#[test]
fn draft_send_header_only_draft_has_empty_body() {
    // A header-only draft (no blank line, no body) is degenerate but
    // recoverable: the split yields an empty body and the envelope is
    // still built from the headers.
    let raw = b"From: me@sender.test\r\nTo: ann@to.test\r\n";
    let default_from = bifrost_types::Address::bare("fallback@sender.test");
    let parsed = parse_draft_for_submission(raw, &default_from, AccountOperation::DraftSend)
        .expect("parses");
    assert_eq!(parsed.envelope.recipients[0].address, "ann@to.test");
    // Header block ends with CRLF + a synthesized blank line, then no body.
    let text = String::from_utf8(parsed.body).expect("ascii");
    assert!(text.contains("To: ann@to.test"));
    assert!(text.ends_with("\r\n\r\n"));
}

#[test]
fn finalize_reads_nothing_behind_a_leading_blank_line() {
    // A message opening with an empty line has no headers: a body line
    // shaped like `DKIM-Signature:` must not skip finalization, and one
    // shaped like `Date:` must not be dropped from the body.
    let out = finalize(b"\r\nDKIM-Signature: body text\r\nDate: body text\r\n").expect("finalized");
    let text = String::from_utf8(out).expect("ascii");
    assert_eq!(
        text,
        "Date: Thu, 5 Nov 2026 12:00:00 +0000\r\nMessage-ID: <minted.default@sender.test>\r\n\r\nDKIM-Signature: body text\r\nDate: body text\r\n"
    );
}

#[test]
fn header_name_matching_is_trimmed_and_case_insensitive() {
    assert!(header_name_is(b"Bcc: x@y", b"bcc"));
    assert!(header_name_is(b"BCC:x@y", b"bcc"));
    assert!(header_name_is(b" bcc : x@y", b"bcc"));
    assert!(!header_name_is(b"Bcc-Original: x@y", b"bcc"));
    assert!(!header_name_is(b"X-Original-Bcc: x@y", b"bcc"));
    assert!(!header_name_is(b"Bcc x@y", b"bcc"), "no colon, no header");
}

fn fixed_now() -> jiff::Timestamp {
    "2026-11-05T12:00:00Z".parse().expect("timestamp")
}

/// Names the first candidate it mints for, so a test sees which one
/// finalization preferred.
fn mint(candidates: &[&Address]) -> String {
    format!("minted.{}", candidates[0].address)
}

fn finalize(raw: &[u8]) -> Result<Vec<u8>, AccountError> {
    finalize_draft(
        raw,
        fixed_now(),
        &Address::bare("default@sender.test"),
        mint,
        AccountOperation::DraftSend,
    )
}

#[test]
fn finalize_replaces_every_date_field_and_keeps_lookalikes() {
    let raw = b"Date: Mon, 2 Nov 2026 09:00:00 +0000\r\nTo: a@b.test\r\nDATE: Tue,\r\n 3 Nov 2026 09:00:00 +0000\r\nResent-Date: kept\r\nX-Date: kept\r\nMessage-ID: <kept@b.test>\r\n\r\nDate: in the body\r\n";
    let out = finalize(raw).expect("finalized");
    let text = String::from_utf8(out).expect("ascii");
    assert_eq!(
        text,
        "Date: Thu, 5 Nov 2026 12:00:00 +0000\r\nTo: a@b.test\r\nResent-Date: kept\r\nX-Date: kept\r\nMessage-ID: <kept@b.test>\r\n\r\nDate: in the body\r\n"
    );
}

#[test]
fn finalize_inserts_a_date_and_message_id_into_a_draft_without_them() {
    let raw = b"From: Me <me@from.test>\nTo: a@b.test\nSubject: hi\n\nbody\n";
    let out = finalize(raw).expect("finalized");
    assert_eq!(
        String::from_utf8(out).expect("ascii"),
        "Date: Thu, 5 Nov 2026 12:00:00 +0000\nMessage-ID: <minted.me@from.test>\nFrom: Me <me@from.test>\nTo: a@b.test\nSubject: hi\n\nbody\n"
    );
}

/// The id's domain is the single author's, never the reverse path's: a
/// receipt has none, and a delegate's Sender is not the author.
#[test]
fn finalize_mints_from_the_single_author_else_the_account_default() {
    let minted = |raw: &[u8]| {
        let out = String::from_utf8(finalize(raw).expect("finalized")).expect("ascii");
        out.lines().nth(1).expect("id line").to_owned()
    };
    assert_eq!(
        minted(b"From: a@one.test\r\nSender: d@two.test\r\nTo: x@y.test\r\n\r\n"),
        "Message-ID: <minted.a@one.test>"
    );
    for raw in [
        &b"To: x@y.test\r\n\r\n"[..],
        b"From: a@one.test, b@two.test\r\nTo: x@y.test\r\n\r\n",
    ] {
        assert_eq!(minted(raw), "Message-ID: <minted.default@sender.test>");
    }
}

/// A lone bare id is wrapped and kept, since a reader may have recorded
/// it. An unusable one is replaced whole, folds included.
#[test]
fn finalize_repairs_a_bare_message_id_and_replaces_an_unusable_one() {
    let out =
        finalize(b"To: x@y.test\r\nMessage-ID:  bare.1@host.test \r\n\r\nbody").expect("finalized");
    assert_eq!(
        out,
        b"Date: Thu, 5 Nov 2026 12:00:00 +0000\r\nMessage-ID: <bare.1@host.test>\r\nTo: x@y.test\r\n\r\nbody"
    );
    let raw = b"To: x@y.test\r\nMessage-ID: <>\r\n (empty)\r\n\r\nbody";
    let out = finalize(raw).expect("finalized");
    assert_eq!(
        out,
        b"Date: Thu, 5 Nov 2026 12:00:00 +0000\r\nMessage-ID: <minted.default@sender.test>\r\nTo: x@y.test\r\n\r\nbody"
    );
}

/// A lossy id, or a malformed line the rewrite would read as a field it
/// drops and so hide from submission's own refusal, is refused.
#[test]
fn finalize_refuses_a_lossy_id_or_a_malformed_line() {
    for raw in [
        &b"To: x@y.test\r\nMessage-ID: <id\xff@host.test>\r\n\r\nbody"[..],
        b"To: x@y.test\r\nMessage-ID\x0c: <id@host.test>\r\n\r\nbody",
        b"To: x@y.test\r\nDate\x0c: old\r\nMessage-ID: <id@host.test>\r\n\r\nbody",
    ] {
        let err = finalize(raw).expect_err("refused");
        assert_eq!(
            *err.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        );
    }
}

#[test]
fn finalize_handles_an_unterminated_header_only_draft() {
    let raw = b"To: a@b.test\r\nDate: old";
    let out = finalize(raw).expect("finalized");
    assert_eq!(
        out,
        b"Date: Thu, 5 Nov 2026 12:00:00 +0000\r\nMessage-ID: <minted.default@sender.test>\r\nTo: a@b.test\r\n\r\n"
    );
}

/// A signature can cover a field's absence, so neither a missing `Date` nor
/// a missing `Message-ID` is added to a signed draft.
#[test]
fn finalize_leaves_a_dkim_signed_draft_verbatim() {
    let raw =
        b"DKIM-Signature: v=1; h=date:from:message-id\r\nDate: old\r\nTo: a@b.test\r\n\r\nbody";
    let out = finalize(raw).expect("verbatim");
    assert_eq!(out, raw);
}

#[test]
fn finalize_rejects_a_leading_continuation_line() {
    let raw = b" bcc: secret@example.test\r\nTo: a@b.test\r\n\r\nbody";
    let err = finalize(raw).expect_err("orphan continuation");
    assert_eq!(
        *err.kind(),
        AccountErrorKind::Request(RequestErrorKind::Malformed)
    );
}

#[test]
fn strip_bcc_drops_the_folded_continuation_lines_too() {
    // A folded `Bcc:` whose continuation lines were kept would leak
    // the blind recipients as a dangling header fragment.
    let header = b"To: a@b.test\r\nBcc: x@y.test,\r\n\tz@w.test\r\nSubject: hi\r\n";
    let out = strip_bcc_header(header, b"body");
    let text = String::from_utf8(out).expect("ascii");
    assert!(!text.to_ascii_lowercase().contains("bcc"));
    assert!(
        !text.contains("z@w.test"),
        "the fold must go with its header"
    );
    assert!(text.contains("To: a@b.test"));
    assert!(text.contains("Subject: hi"));
    assert!(text.ends_with("\r\n\r\nbody"));
}

/// Blind recipients stay blind even when a signature covers `Bcc`: the
/// field goes, the signature over it is kept (and fails), and a signature
/// whose `z=` copies the `Bcc` field goes with it, folded or not.
#[test]
fn strip_bcc_drops_signatures_that_copy_bcc_and_keeps_the_rest() {
    let header = b"DKIM-Signature: v=1; d=a.test; h=from:to:bcc; b=x\r\n\
DKIM-Signature: v=1; d=b.test; h=from;\r\n z=From:a@b.test|\r\n\tbCc :=20hidden@y.test; b=y\r\n\
DKIM-Signature: v=1; d=c.test; h=from; z=From:bcc@y.test|To:a@b.test; b=z\r\n\
From: a@b.test\r\nTo: a@b.test\r\nBcc: hidden@y.test\r\n";
    let out = String::from_utf8(strip_bcc_header(header, b"body")).expect("ascii");
    assert!(!out.contains("hidden"), "{out}");
    assert!(
        out.contains("d=a.test"),
        "a signature over Bcc is kept: {out}"
    );
    assert!(
        out.contains("d=c.test"),
        "a Bcc lookalike value is not a copy: {out}"
    );
    assert!(!out.contains("d=b.test"), "{out}");
    assert!(out.ends_with("To: a@b.test\r\n\r\nbody"), "{out}");
}

/// `Resent-Bcc` names blind recipients as `Bcc` does; a signature copying a
/// signature may carry its copy; an ARC chain whose signature copies a blind
/// field, or signs a field the strip removes, goes whole, wherever it sits.
#[test]
fn strip_bcc_covers_resent_bcc_signature_copies_and_arc_chains() {
    let header = b"ARC-Seal: i=1; a=rsa-sha256; cv=none; d=r.test; b=s\r\n\
ARC-Message-Signature: i=1; d=r.test; h=from:to; z=Resent-Bcc:blind@y.test; b=m\r\n\
ARC-Authentication-Results: i=1; r.test; dkim=pass\r\n\
DKIM-Signature: v=1; d=d.test; h=from; z=DKIM-Signature:v=1=3B z=Bcc:blind@y.test; b=d\r\n\
From: a@b.test\r\nTo: a@b.test\r\nResent-Bcc: blind@y.test\r\nResent-bcc:\r\n other@y.test\r\n";
    let out = String::from_utf8(strip_bcc_header(header, b"body")).expect("ascii");
    assert!(!out.contains("blind") && !out.contains("other"), "{out}");
    assert!(!out.to_ascii_lowercase().contains("arc-"), "{out}");
    assert!(!out.contains("d=d.test"), "{out}");
    assert!(
        out.starts_with("From: a@b.test\r\nTo: a@b.test\r\n\r\nbody"),
        "{out}"
    );

    // An AMS that signs Bcc is broken by the strip: the chain goes. One that
    // neither copies nor signs a removed field is kept with its set.
    let signs_bcc = b"ARC-Seal: i=1; b=s\r\nARC-Message-Signature: i=1; h=from:bcc; b=m\r\n\
From: a@b.test\r\nBcc: blind@y.test\r\n";
    let out = String::from_utf8(strip_bcc_header(signs_bcc, b"body")).expect("ascii");
    assert!(!out.contains("ARC-"), "{out}");
    let unrelated = b"ARC-Seal: i=1; b=s\r\nARC-Message-Signature: i=1; h=from:to; b=m\r\n\
From: a@b.test\r\nBcc: blind@y.test\r\n";
    let out = String::from_utf8(strip_bcc_header(unrelated, b"body")).expect("ascii");
    assert!(
        out.contains("ARC-Seal") && out.contains("ARC-Message-Signature"),
        "{out}"
    );
    assert!(!out.contains("blind"), "{out}");
}

#[test]
fn draft_send_collects_folded_repeated_headers_in_order() {
    let raw = b"To: a@b.test,\r\n  c@d.test\r\nTo: e@f.test\r\n\r\nbody";
    let parsed = parse_draft_for_submission(
        raw,
        &bifrost_types::Address::bare("sender@test"),
        AccountOperation::DraftSend,
    )
    .expect("parses");
    let addresses: Vec<_> = parsed
        .envelope
        .recipients
        .iter()
        .map(|address| address.address.as_str())
        .collect();
    assert_eq!(addresses, ["a@b.test", "c@d.test", "e@f.test"]);
}

#[test]
fn parse_address_list_respects_quoted_commas() {
    // A display name this crate's own assembler quotes (`"Last, First"`)
    // must not split into a phantom recipient.
    let parsed = bifrost_mime::parse_address_list("\"Doe, Jane\" <jane@to.test>, bob@to.test");
    let addrs: Vec<&str> = parsed.iter().map(|a| a.address.as_str()).collect();
    assert_eq!(addrs, ["jane@to.test", "bob@to.test"]);
    assert_eq!(parsed[0].name.as_deref(), Some("Doe, Jane"));
}

#[test]
fn submission_refuses_competing_message_ids() {
    let default_from = Address::bare("fallback@sender.test");
    for fields in [
        "Message-ID: <a@host.test>\r\nmessage-id: <b@host.test>",
        "Message-ID: <a@host.test>\r\n <b@host.test>",
        "Message-ID: a@host.test\r\nMessage-ID: <b@host.test>",
        "Message-ID: a@host.test\r\nMessage-ID: b@host.test",
    ] {
        let raw = format!("To: x@y.test\r\n{fields}\r\n\r\nbody");
        let draft_error = finalize(raw.as_bytes()).expect_err(fields);
        assert_eq!(
            *draft_error.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        );
        for op in [AccountOperation::Send, AccountOperation::DraftSend] {
            let error =
                parse_draft_for_submission(raw.as_bytes(), &default_from, op).expect_err(fields);
            assert_eq!(error.operation(), Some(op));
            assert_eq!(
                *error.kind(),
                AccountErrorKind::Request(RequestErrorKind::Malformed)
            );
        }
    }
}

#[test]
fn submission_repeated_message_ids_that_agree_keep_the_identity() {
    let raw = b"To: x@y.test\r\nMessage-ID: (ignore <decoy@host.test>) <id@host.test>\r\nMessage-ID: <id@host.test>\r\n\r\nbody";
    let default_from = Address::bare("fallback@sender.test");
    let parsed = parse_draft_for_submission(raw, &default_from, AccountOperation::Send)
        .expect("the fields agree");
    assert_eq!(parsed.message_id.as_deref(), Some("id@host.test"));
    assert_eq!(parsed.body, raw);
}

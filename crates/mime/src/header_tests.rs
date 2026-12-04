use super::*;

fn headers(raw: &[u8]) -> HeaderMap {
    split_headers(raw, &MimeLimits::default(), &mut Vec::new()).0
}

#[test]
fn split_header_block_finds_the_first_terminated_blank_line() {
    let parts = |raw: &'static [u8]| {
        let split = split_header_block(raw);
        (split.header, split.separator, split.body)
    };
    assert_eq!(
        parts(b"A: 1\r\nB: 2\r\n\r\nbody\r\n\r\nmore"),
        (
            &b"A: 1\r\nB: 2\r\n"[..],
            &b"\r\n"[..],
            &b"body\r\n\r\nmore"[..]
        )
    );
    // Mixed endings: a bare LF blank line after a CRLF header, and back.
    assert_eq!(
        parts(b"A: 1\r\n\nbody"),
        (&b"A: 1\r\n"[..], &b"\n"[..], &b"body"[..])
    );
    assert_eq!(
        parts(b"A: 1\n\r\nbody"),
        (&b"A: 1\n"[..], &b"\r\n"[..], &b"body"[..])
    );
    // A leading empty line: no headers, the rest is body.
    assert_eq!(
        parts(b"\r\nDate: body"),
        (&b""[..], &b"\r\n"[..], &b"Date: body"[..])
    );
    // Header-only, including a lone CR ending the input.
    assert_eq!(parts(b"A: 1\r\n"), (&b"A: 1\r\n"[..], &b""[..], &b""[..]));
    assert_eq!(parts(b"A: 1\n\r"), (&b"A: 1\n\r"[..], &b""[..], &b""[..]));
    // The tolerant parser alone takes that lone CR as a separator.
    assert_eq!(find_separator(b"A: 1\n\r"), Some((5, 6)));
}

#[test]
fn header_unfolds_continuation_lines() {
    assert_eq!(
        headers(b"Subject: first\r\n second\r\n\r\nbody").get("subject"),
        Some("first second")
    );
}

#[test]
fn unfolding_removes_only_the_crlf() {
    let map = HeaderMap::parse(b"To: \"a\r\n  b\"@example.com\r\nSubject: one\r\n\t two\r\n");
    assert_eq!(map.get("subject"), Some("one\t two"));
    let to = map
        .addresses_checked("to")
        .expect("quoted local part parses");
    assert_eq!(to[0].address, "\"a  b\"@example.com");
}

#[test]
fn folded_quoted_boundary_keeps_its_spaces() {
    let raw = b"Content-Type: multipart/mixed; boundary=\"a\r\n  b\"\r\n\r\n--a  b\r\nContent-Type: text/plain\r\n\r\nchild\r\n--a  b--\r\n";
    let message = crate::parse_message(raw);
    let crate::PartBody::Multipart(children) = &message.root.body else {
        panic!("not multipart: {message:?}");
    };
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].text().as_deref(), Some("child"));
}

#[test]
fn header_lookup_is_case_insensitive() {
    assert_eq!(headers(b"X-Test: one\r\n\r\n").get("X-TEST"), Some("one"));
}

#[test]
fn header_get_all_preserves_wire_order() {
    assert_eq!(
        headers(b"X-Test: one\r\nx-test: two\r\n\r\n")
            .get_all("x-test")
            .collect::<Vec<_>>(),
        ["one", "two"]
    );
}

#[test]
fn header_addresses_parse_display_name_and_group() {
    let parsed = headers(b"To: Team: Ada <ada@example.test>, \"B, C\" <bc@example.test>;\r\n\r\n");
    let addresses = parsed.addresses("to");
    assert_eq!(addresses.len(), 2);
    assert_eq!(addresses[0].address, "ada@example.test");
    assert_eq!(addresses[1].name.as_deref(), Some("B, C"));
}

#[test]
fn header_addresses_ignore_comma_inside_quotes() {
    let parsed = headers(b"To: \"Smith, John\" <john@test>, jane@test\r\n\r\n");
    let addresses = parsed.addresses("to");
    assert_eq!(addresses.len(), 2);
    assert_eq!(addresses[0].name.as_deref(), Some("Smith, John"));
}

#[test]
fn header_addresses_decode_encoded_word_display_name() {
    let parsed = headers(b"To: =?UTF-8?Q?Doe=2C_Jane?= <jane@test>\r\n\r\n");
    assert_eq!(parsed.addresses("to")[0].name.as_deref(), Some("Doe, Jane"));
}

#[test]
fn header_date_parses_rfc5322_and_obsolete_forms() {
    // Four-digit year with a numeric zone, then the obsolete alphabetic zone
    // and a missing day-of-week comma, which real archives both carry.
    assert_eq!(
        headers(b"Date: Thu, 1 Jan 1970 00:00:00 +0000\r\n\r\n").date("date"),
        Some(std::time::UNIX_EPOCH)
    );
    assert!(
        headers(b"Date: 21 Nov 1997 09:55:06 GMT\r\n\r\n")
            .date("date")
            .is_some()
    );
    assert!(
        headers(b"Date: Fri 21 Nov 1997 09:55 EST\r\n\r\n")
            .date("date")
            .is_some()
    );
    assert!(headers(b"Date: not a date\r\n\r\n").date("date").is_none());
}

#[test]
fn header_date_two_digit_year_windows_correctly() {
    assert_eq!(
        headers(b"Date: Fri, 21 Nov 97 09:55:06 +0000\r\n\r\n").date("date"),
        headers(b"Date: Fri, 21 Nov 1997 09:55:06 +0000\r\n\r\n").date("date")
    );
    assert_eq!(
        headers(b"Date: Sat, 1 Jan 05 00:00:00 +0000\r\n\r\n").date("date"),
        headers(b"Date: Sat, 1 Jan 2005 00:00:00 +0000\r\n\r\n").date("date")
    );
}

#[test]
fn header_message_ids_strip_angle_brackets() {
    let parsed = headers(b"References: <a@test>\r\n <b@test>\r\nIn-Reply-To: <b@test>\r\n\r\n");
    assert_eq!(parsed.message_ids("references"), ["a@test", "b@test"]);
    assert_eq!(parsed.message_ids("in-reply-to"), ["b@test"]);
}

#[test]
fn header_block_over_limit_records_defect() {
    let mut raw = b"Subject: ".to_vec();
    raw.extend(std::iter::repeat_n(b'x', 4096));
    raw.extend_from_slice(b"\r\n\r\nbody");
    let mut defects = Vec::new();
    let limits = MimeLimits {
        max_header_bytes: 64,
        ..MimeLimits::default()
    };
    let (parsed, body) = split_headers(&raw, &limits, &mut defects);
    assert!(defects.contains(&Defect::HeaderBlockTooLarge));
    assert!(
        parsed
            .get("subject")
            .is_some_and(|value| value.len() < 4096)
    );
    // The body survives a capped header block; it used to be discarded.
    assert_eq!(body, b"body");
}

#[test]
fn header_missing_separator_header_like_input_is_all_headers() {
    let mut defects = Vec::new();
    let (parsed, body) = split_headers(
        b"Subject: truncated fetch",
        &MimeLimits::default(),
        &mut defects,
    );
    assert!(defects.contains(&Defect::MissingHeaderSeparator));
    assert_eq!(parsed.get("subject"), Some("truncated fetch"));
    assert!(body.is_empty());
}

#[test]
fn header_missing_separator_bare_body_input_is_all_body() {
    let mut defects = Vec::new();
    let (parsed, body) = split_headers(
        b"just some prose\r\nwith no headers",
        &MimeLimits::default(),
        &mut defects,
    );
    assert!(defects.contains(&Defect::MissingHeaderSeparator));
    assert!(parsed.is_empty());
    assert_eq!(body, b"just some prose\r\nwith no headers");
}

#[test]
fn address_list_round_trips_rendered_quoted_pairs_and_encoded_words() {
    for name in [
        "a\", b",
        "a\\, b",
        "a\\\", b",
        "Doe, Jane",
        "Janne \u{e4}",
        "Pat\"",
        "=?UTF-8?Q?Pat?=",
    ] {
        let address = Address::named(name, "x@y");
        let value = crate::format_address(&address);
        let parsed = crate::parse_address_list(&value);
        assert_eq!(parsed.len(), 1, "{value}");
        assert_eq!(parsed[0].address, address.address);
        assert_eq!(parsed[0].name, address.name);
    }
}

#[test]
fn standalone_header_block_unfolds_and_preserves_repeated_addresses() {
    let parsed = HeaderMap::parse(
        b"To: a@b.test,\r\n  c@d.test\r\ntO: e@f.test\r\nMessage-ID: <id@test>\r\n",
    );
    let addresses: Vec<_> = parsed
        .addresses("TO")
        .into_iter()
        .map(|address| address.address)
        .collect();
    assert_eq!(addresses, ["a@b.test", "c@d.test", "e@f.test"]);
    assert_eq!(parsed.message_ids("message-id"), ["id@test"]);
}

#[test]
fn address_split_keeps_commas_inside_angle_brackets() {
    assert_eq!(
        crate::parse_address_list_checked("<a@b, c>, d@e").unwrap_err(),
        ["<a@b, c>"]
    );
    let tolerant = crate::parse_address_list("<a@b, c>, d@e");
    assert_eq!(tolerant.len(), 1);
    assert_eq!(tolerant[0].address, "d@e");
}

#[test]
fn address_group_colons_respect_quoted_names_comments_and_angles() {
    let value = r#"Team (nested (label: ignored), still ignored): "Role: more text" <role@example.test>, "local:part"@example.test; "Angle" <"angle:part"@example.test>"#;
    let parsed = crate::parse_address_list_checked(value).expect("valid mailboxes");
    assert_eq!(parsed.len(), 3);
    assert_eq!(parsed[0].name.as_deref(), Some("Role: more text"));
    assert_eq!(parsed[0].address, "role@example.test");
    assert_eq!(parsed[1].address, r#""local:part"@example.test"#);
    assert_eq!(parsed[2].address, r#""angle:part"@example.test"#);
    let commented = crate::parse_address_list_checked(
        r#"Name (nested (comment: ignored)) <"a:b"@example.test>"#,
    )
    .expect("comment inside the phrase");
    assert_eq!(commented.len(), 1);
    assert_eq!(commented[0].name.as_deref(), Some("Name"));
    assert_eq!(commented[0].address, r#""a:b"@example.test"#);
}

#[test]
fn address_quoted_local_parts_preserve_whitespace_and_quoted_pairs() {
    for local in [
        r#""a b""#,
        "\"a\tb\"",
        r#""a\" b""#,
        r#""a\\ b""#,
        r#""a@b, c:d""#,
    ] {
        let address = format!("{local}@example.test");
        for value in [address.clone(), format!("Mailbox <{address}>")] {
            let parsed = crate::parse_address_list_checked(&value).expect("quoted local part");
            assert_eq!(parsed.len(), 1, "{value}");
            assert_eq!(parsed[0].address, address);
            let tolerant = crate::parse_address_list(&value);
            assert_eq!(tolerant.len(), 1);
            assert_eq!(tolerant[0].address, address);
        }
    }
}

#[test]
fn address_checked_parser_reports_rejected_items_instead_of_partial_success() {
    let value = "good@example.test, missing-at, bad local@example.test, <missing@example.test";
    assert_eq!(
        crate::parse_address_list_checked(value).expect_err("must not return a reduced list"),
        [
            "missing-at",
            "bad local@example.test",
            "<missing@example.test"
        ]
    );
    for value in [
        r#""unclosed@example.test"#,
        r#""dangling\"#,
        "@example.test",
        "local@",
    ] {
        assert_eq!(
            crate::parse_address_list_checked(value).unwrap_err(),
            [value]
        );
    }
}

#[test]
fn header_checked_addresses_collect_rejections_across_repeated_fields() {
    let headers =
        HeaderMap::parse(b"To: good@example.test, bad local@example.test\r\nTo: missing-at\r\n");
    assert_eq!(
        headers.addresses_checked("to").unwrap_err(),
        ["bad local@example.test", "missing-at"]
    );
    assert!(headers.addresses_checked("bcc").unwrap().is_empty());
    assert!(
        crate::parse_address_list_checked("Undisclosed:;")
            .unwrap()
            .is_empty()
    );
}

#[test]
fn message_id_lists_ignore_quoted_and_nested_commented_decoys() {
    let parsed = headers(
        b"References: \"<quoted@test>\" (outer (<comment@test>)) <first@test> <> <second@test>\r\nReferences: <third@test>\r\n\r\n",
    );
    assert_eq!(
        parsed.message_ids("references"),
        ["first@test", "second@test", "third@test"]
    );
    assert_eq!(
        crate::first_message_id(parsed.get("references").unwrap()),
        Some("first@test")
    );
}

#[test]
fn single_message_id_preserves_bare_fallback_and_rejects_empty_angles() {
    assert_eq!(crate::first_message_id(" bare@test "), Some("bare@test"));
    assert_eq!(crate::first_message_id("(comment) <>"), None);
    assert_eq!(crate::first_message_id("<unfinished"), None);
}

#[test]
fn standalone_message_id_parser_borrows_the_raw_value() {
    let raw = String::from("\"<quoted@test>\" (outer (<comment@test>)) <> <actual@test>");
    let id = crate::first_message_id(&raw).expect("structural identifier");
    assert_eq!(id, "actual@test");
    let start = raw.find("actual@test").unwrap();
    assert!(std::ptr::eq(id, &raw[start..start + id.len()]));
    assert_eq!(crate::first_message_id("  "), None);
}

fn receipt_recipients(content_type: &str) -> Result<Option<Vec<String>>, &'static str> {
    let raw = format!(
        "To: asker@example.test\r\nCc: asker@EXAMPLE.test, Asker@example.test\r\n\
         Content-Type: {content_type}\r\n\r\nx"
    );
    headers(raw.as_bytes())
        .read_receipt_recipients()
        .map(|found| found.map(|all| all.into_iter().map(|a| a.address).collect()))
}

#[test]
fn a_read_receipt_is_recognised_however_its_report_type_is_spelled() {
    let receipt = Ok(Some(vec![
        "asker@example.test".to_string(),
        // Local-part case is the receiving host's to judge; domain case is not.
        "Asker@example.test".to_string(),
    ]));
    for content_type in [
        "multipart/report; report-type=disposition-notification; boundary=b",
        "Multipart/Report; report-type=\"Disposition-Notification\"; boundary=b",
        "multipart/report; report-type=global-disposition-notification; boundary=b",
        // RFC 2231 sections resolve to the type a recipient's reader sees.
        "multipart/report;\r\n\treport-type*0=disposition-; report-type*1=notification; boundary=b",
    ] {
        assert_eq!(receipt_recipients(content_type), receipt, "{content_type}");
    }
    // A delivery report is not a receipt, even with a stray `;` the strict
    // grammar refuses.
    for content_type in [
        "multipart/report; report-type=delivery-status; boundary=b",
        "multipart/report; report-type=delivery-status; boundary=b;",
        "multipart/report; report-type=delivery-status; boundary=notification;",
        // Not a valid encoded word, so both readers see the same non-receipt.
        "multipart/report; report-type=\"=?broken\"; boundary=b",
    ] {
        assert_eq!(receipt_recipients(content_type), Ok(None), "{content_type}");
    }
}

#[test]
fn an_encoded_word_report_type_is_refused_however_it_is_hidden() {
    for content_type in [
        "multipart/report; report-type=\"=?UTF-8?Q?disposition-notification?=\"; boundary=b",
        // A quoted-pair the tokenizer resolves before the decoder runs.
        "multipart/report; report-type=\"=\\?UTF-8?Q?disposition-notification?=\"; boundary=b",
        // An RFC 2231 extended value, which the tolerant reader leaves
        // undecoded but a reader decoding after RFC 2231 would not.
        "multipart/report; report-type*=UTF-8''=?UTF-8?Q?disposition-notification?=; boundary=b",
        // A word split across RFC 2231 sections, joined before decoding.
        "multipart/report; report-type*0=\"=\"; report-type*1=\"?UTF-8?Q?disposition-notification?=\"; boundary=b",
    ] {
        assert_eq!(
            receipt_recipients(content_type),
            Err("a multipart/report report-type is in encoded-word form"),
            "{content_type}"
        );
    }
}

#[test]
fn a_lone_bare_message_id_is_offered_for_wrapping() {
    let bare = |raw: &str| headers(raw.as_bytes()).bare_message_id().map(str::to_owned);
    assert_eq!(
        bare("Message-ID:  id.1@host.test \r\n"),
        Some("id.1@host.test".into())
    );
    for raw in [
        "Subject: none\r\n",
        "Message-ID: <id@host.test>\r\n",
        "Message-ID: a@host.test\r\nMessage-ID: b@host.test\r\n",
        "Message-ID: .a@host.test\r\n",
        "Message-ID: a..b@host.test\r\n",
        "Message-ID: a@\r\n",
        "Message-ID: a@exam,ple.test\r\n",
        "Message-ID: a@b@host.test\r\n",
        "Message-ID: a @host.test\r\n",
        "Message-ID: a@[127.0.0.1]\r\n",
    ] {
        assert_eq!(bare(raw), None, "{raw}");
    }
}

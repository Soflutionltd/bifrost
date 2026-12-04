use super::*;

fn names(addresses: &[Address]) -> Vec<Option<&str>> {
    addresses
        .iter()
        .map(|address| address.name.as_deref())
        .collect()
}

fn specs(addresses: &[Address]) -> Vec<&str> {
    addresses
        .iter()
        .map(|address| address.address.as_str())
        .collect()
}

#[test]
fn addr_spec_unquotes_a_quoted_local_part_for_comparison() {
    let quoted = parse_addr_spec("\"alias\"@Example.test").expect("quoted addr-spec");
    let bare = parse_addr_spec("alias@example.test").expect("bare addr-spec");
    assert_eq!(quoted.local, "alias");
    assert!(quoted.quoted);
    assert!(!bare.quoted);
    assert!(quoted.same_mailbox(&bare));
    // Quoted-pairs resolve; an `@` inside the quotes stays in the local part.
    let escaped = parse_addr_spec("\"a\\\"b@c\"@x.test").expect("escaped addr-spec");
    assert_eq!(escaped.local, "a\"b@c");
    assert_eq!(escaped.domain, "x.test");
    // Local-part case is the receiving host's to judge.
    assert!(
        !parse_addr_spec("Alias@example.test")
            .unwrap()
            .same_mailbox(&bare)
    );
    // A quoted local part may hold what a dot-atom may not.
    assert_eq!(
        parse_addr_spec("\"a..b\"@example.test").map(|spec| spec.local),
        Some("a..b".into())
    );
    // An empty quoted local part is valid RFC 5321 grammar.
    let empty = parse_addr_spec("\"\"@example.test").expect("empty quoted local part");
    assert_eq!(empty.local, "");
    assert!(empty.quoted);
    for bad in [
        "garbled",
        "user@",
        "@example.test",
        "a@@example.test",
        "a..b@example.test",
        "a@[x\\\ry]",
        "a@[[x]",
        "a@[x\\]y]",
        "\"a\\\tb\"@example.test",
        ".a@example.test",
        "a.@example.test",
        "a@example..test",
        "a@.example.test",
        "Pat <pat@example.test>",
        "a@example.test, b@example.test",
        "",
    ] {
        assert_eq!(parse_addr_spec(bad), None, "{bad:?}");
    }
}

/// A quoted phrase ending in an escaped quote keeps that quote. The old
/// scanner trimmed every quote character off both ends, which turned
/// `"Pat\""` into `Pat\`.
#[test]
fn quoted_phrase_ending_in_an_escaped_quote_keeps_it() {
    let value = r#""Pat\"" <pat@example.com>"#;
    let checked = parse_address_list_checked(value).expect("valid mailbox");
    assert_eq!(names(&checked), [Some("Pat\"")]);
    let strict = parse_mailbox_list_strict(value).expect("valid mailbox");
    assert_eq!(names(&strict), [Some("Pat\"")]);
}

/// RFC 2047 section 5: an encoded word inside a quoted string is literal
/// text. Unquoted, the same word is decoded.
#[test]
fn encoded_words_decode_only_outside_quoted_strings() {
    let quoted = parse_address_list_checked(r#""=?UTF-8?Q?Pat?=" <pat@example.com>"#).unwrap();
    assert_eq!(names(&quoted), [Some("=?UTF-8?Q?Pat?=")]);
    let bare = parse_address_list_checked("=?UTF-8?Q?Pat?= <pat@example.com>").unwrap();
    assert_eq!(names(&bare), [Some("Pat")]);
    let mixed =
        parse_address_list_checked(r#"=?UTF-8?Q?J=C3=A4ne?= "Q. =?x?q?y?=" <j@example.com>"#)
            .unwrap();
    assert_eq!(names(&mixed), [Some("Jäne Q. =?x?q?y?=")]);
}

/// An encoded word that decodes to list punctuation stays one phrase.
#[test]
fn encoded_word_decoding_to_punctuation_stays_a_phrase() {
    let parsed =
        parse_mailbox_list_strict("=?UTF-8?Q?Doe=2C_Jane=3A?= <jane@example.com>, b@example.com")
            .unwrap();
    assert_eq!(names(&parsed), [Some("Doe, Jane:"), None]);
    assert_eq!(specs(&parsed), ["jane@example.com", "b@example.com"]);
}

/// A colon after a complete addr-spec opens no group and cannot authorize
/// dropping that addr-spec: checked parsing reports it.
#[test]
fn colon_after_an_addr_spec_is_a_rejection() {
    assert_eq!(
        parse_address_list_checked("a@example.com: b@example.com").unwrap_err(),
        ["a@example.com:"]
    );
    assert!(parse_mailbox_list_strict("a@example.com: b@example.com").is_err());
}

#[test]
fn unclosed_group_is_rejected_for_submission_but_read_inbound() {
    let value = "Team: a@example.com";
    assert_eq!(parse_address_list_checked(value).unwrap_err(), [value]);
    assert_eq!(specs(&parse_address_list(value)), ["a@example.com"]);
}

/// Recovery that keeps every mailbox is not a checked rejection, but strict
/// parsing refuses each of these shapes.
#[test]
fn lossless_recovery_passes_checked_and_fails_strict() {
    for (value, expected) in [
        (
            "Team: a@example.com; b@example.com",
            vec!["a@example.com", "b@example.com"],
        ),
        (
            "a@example.com; b@example.com",
            vec!["a@example.com", "b@example.com"],
        ),
        (
            "a@example.com,, b@example.com,",
            vec!["a@example.com", "b@example.com"],
        ),
        ("Undisclosed recipients:;", vec![]),
        ("a@example.com (note)", vec!["a@example.com"]),
    ] {
        let checked = parse_address_list_checked(value).expect(value);
        assert_eq!(specs(&checked), expected, "{value}");
        assert!(parse_mailbox_list_strict(value).is_err(), "{value}");
    }
}

#[test]
fn strict_refuses_what_the_writer_cannot_carry() {
    for value in [
        "a@example.com\r\n",
        "Name\r\n <a@example.com>",
        r#""a b"@example.com"#,
        r#""a "@example.com"#,
        "a@ example.com",
        "a @example.com",
        "Name (comment) <a@example.com>",
        "Team: a@example.com;",
    ] {
        assert!(parse_mailbox_list_strict(value).is_err(), "{value:?}");
    }
}

#[test]
fn strict_accepts_construction_strings() {
    for (value, name, spec) in [
        ("K. <kayo@example.com>", Some("K."), "kayo@example.com"),
        (
            "Pony P. <pony@domain.tld>",
            Some("Pony P."),
            "pony@domain.tld",
        ),
        ("Кайо <kayo@example.com>", Some("Кайо"), "kayo@example.com"),
        (
            r#""Laşt, \"First\"" <kayo@example.com>"#,
            Some(r#"Laşt, "First""#),
            "kayo@example.com",
        ),
        (
            r#""Test2, "test2"" <2@example.com>"#,
            Some("Test2, test2"),
            "2@example.com",
        ),
        ("Jäne<alice@example.com>", Some("Jäne"), "alice@example.com"),
        ("\tK.\t<kayo@example.com> ", Some("K."), "kayo@example.com"),
        ("<kayo@example.com>", None, "kayo@example.com"),
        (" kayo@example.com ", None, "kayo@example.com"),
        ("a@[127.0.0.1]", None, "a@[127.0.0.1]"),
        (r#""a.b"@example.com"#, None, r#""a.b"@example.com"#),
        (r#""a@b"@example.com"#, None, r#""a@b"@example.com"#),
    ] {
        let parsed = parse_mailbox_list_strict(value).expect(value);
        assert_eq!(names(&parsed), [name], "{value}");
        assert_eq!(specs(&parsed), [spec], "{value}");
    }
    assert!(parse_mailbox_list_strict("").unwrap().is_empty());
    assert!(parse_mailbox_list_strict("  ").unwrap().is_empty());
}

#[test]
fn group_members_keep_their_multiplicity() {
    let parsed =
        parse_address_list_checked("A: a@example.com, a@example.com;, B:;, c@example.com").unwrap();
    assert_eq!(
        specs(&parsed),
        ["a@example.com", "a@example.com", "c@example.com"]
    );
}

#[test]
fn tolerant_phrases_may_hold_specials_checked_reports_broken_ones() {
    let parsed = parse_address_list_checked("john@doe <x@example.com>").unwrap();
    assert_eq!(names(&parsed), [Some("john@doe")]);
    assert!(parse_mailbox_list_strict("john@doe <x@example.com>").is_err());
    assert_eq!(
        parse_address_list_checked(r#""unclosed <x@example.com>"#).unwrap_err(),
        [r#""unclosed <x@example.com>"#]
    );
}

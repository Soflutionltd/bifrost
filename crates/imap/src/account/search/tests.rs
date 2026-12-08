use super::*;
use crate::account::folder_registry::FolderRegistry;
use crate::types::MailboxInfo;
use bifrost_types::container::ContainerId;
use bifrost_types::{AccountErrorKind, Cause, RequestCause, RequestErrorKind};

/// The view scripted and unit-test accounts negotiate.
const LEGACY: crate::account::envelope::WireView = crate::account::envelope::WireView::Legacy;

#[test]
fn search_folder_order_survives_registry_rebuild_with_display_ties() {
    let names = [
        MailboxName::new("a").unwrap(),
        MailboxName::from_wire("a".into(), b"&AGE-", false),
        MailboxName::from_wire("a".into(), b"&AAGE-", false),
    ];
    let expected = vec![
        names[2].account_id(),
        names[1].account_id(),
        names[0].account_id(),
    ];
    for order in [[0, 1, 2], [2, 0, 1], [1, 2, 0]] {
        let registry = FolderRegistry::from_lists(
            order
                .into_iter()
                .map(|i| MailboxInfo {
                    name: names[i].clone(),
                    ..Default::default()
                })
                .collect(),
            vec![],
        );
        let folders = sorted_search_folders(&registry);
        assert_eq!(
            folders
                .iter()
                .map(MailboxName::account_id)
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(folders[1], names[1]);
    }
}

// imap-F2: the locally-malformed helpers used to build an
// operation-less `Request(Malformed)`, so every PIM lane's client-bug
// errors arrived indistinguishable in telemetry. Each helper now takes
// the operation its caller is servicing. The recovery class was already
// `ClientBug` and is unchanged; what this pins is that the operation
// rides along, and that it is the *caller's* operation rather than a
// hardcoded one.
#[test]
fn pim_containers_and_nested_search_refuse_dav_ownership() {
    let container = ContainerId("https://example.test/contacts/".into());
    let (scopes, _) = super::super::DavScopeIndex::build(
        vec![bifrost_types::FolderId(container.0.clone())],
        Vec::new(),
        &std::collections::HashSet::new(),
    );
    let err = folder_from_container(&scopes, &container, AccountOperation::AddToContainer)
        .expect_err("a DAV destination must not reach IMAP");
    assert_eq!(err.operation(), Some(AccountOperation::AddToContainer));
    let filter = SearchFilter::And(vec![SearchFilter::In(container)]);
    assert!(criteria_from_filter(&scopes, &filter, AccountOperation::Search).is_err());
    assert!(
        folder_from_container(
            &scopes,
            &ContainerId("INBOX".into()),
            AccountOperation::AddToContainer,
        )
        .is_ok()
    );
}

#[test]
fn locally_malformed_pim_errors_carry_the_calling_operation() {
    // The search lane is the one that had two operations to confuse:
    // `search` and `search_messages` share every helper below, and the
    // criteria/folder-merge builders used to stamp `SearchMessages`
    // unconditionally. Drive each through `Search` so a reverted
    // threading shows up as the wrong op, not merely as `None`.
    let err = search_plan(
        &super::super::DavScopeIndex::default(),
        &SearchRequest::provider("(UNSEEN"),
        AccountOperation::Search,
    )
    .expect_err("unbalanced provider query");
    assert_eq!(err.operation(), Some(AccountOperation::Search));

    let err = combine_and(
        &super::super::DavScopeIndex::default(),
        &[
            SearchFilter::In(ContainerId("Archive".to_owned())),
            SearchFilter::In(ContainerId("Sent".to_owned())),
        ],
        AccountOperation::Search,
    )
    .expect_err("a two-folder conjunction is refused");
    assert_eq!(err.operation(), Some(AccountOperation::Search));

    let err = combine_or(
        &super::super::DavScopeIndex::default(),
        &[
            SearchFilter::In(ContainerId("Archive".to_owned())),
            SearchFilter::From("a@b.test".to_owned()),
        ],
        AccountOperation::Search,
    )
    .expect_err("a folder restriction inside an Or is refused");
    assert_eq!(err.operation(), Some(AccountOperation::Search));

    let Err(err) = SearchPager::<u32>::new(
        &search_request(None, Some("not-a-number")),
        None,
        LEGACY,
        AccountOperation::Search,
    ) else {
        panic!("a page cursor this crate did not mint");
    };
    assert_eq!(err.operation(), Some(AccountOperation::Search));
}

#[test]
fn or_with_nested_in_folder_is_rejected() {
    // An `In(folder)` nested inside an `Or` cannot be expressed as a
    // single-mailbox IMAP SEARCH; reject rather than silently leak
    // the folder restriction to the whole OR group.
    use bifrost_types::search::SearchFilter;
    let filter = SearchFilter::Or(vec![
        SearchFilter::In(ContainerId("Archive".to_owned())),
        SearchFilter::From("a@b.test".to_owned()),
    ]);
    let err = match criteria_from_filter(
        &super::super::DavScopeIndex::default(),
        &filter,
        AccountOperation::SearchMessages,
    ) {
        Err(err) => err,
        Ok(_) => panic!("OR with In must be rejected"),
    };
    assert_eq!(
        *err.kind(),
        AccountErrorKind::Request(RequestErrorKind::Malformed)
    );

    // An `In` inside an `And` is still accepted (the folder narrows
    // the whole conjunction - defensible).
    let filter = SearchFilter::And(vec![
        SearchFilter::In(ContainerId("Archive".to_owned())),
        SearchFilter::From("a@b.test".to_owned()),
    ]);
    let part = match criteria_from_filter(
        &super::super::DavScopeIndex::default(),
        &filter,
        AccountOperation::SearchMessages,
    ) {
        Ok(part) => part,
        Err(_) => panic!("AND with In is accepted"),
    };
    assert_eq!(
        part.folder.as_ref().map(MailboxName::as_str),
        Some("Archive")
    );
}

fn search_request(limit: Option<u32>, cursor: Option<&str>) -> SearchRequest {
    let mut request = SearchRequest::default();
    request.limit = limit;
    request.page_cursor = cursor.map(|c| c.as_bytes().to_vec().into());
    request
}

/// One page call over `folders` (each `(name, uidvalidity, uids)`, in
/// walk order), driven the way `search_messages` drives the pager.
fn search_page(
    folders: &[(&str, u32, &[u32])],
    restriction: Option<&str>,
    limit: u32,
    cursor: Option<bifrost_types::PageCursor>,
) -> Result<Page<(String, u32)>, AccountError> {
    let mut request = search_request(Some(limit), None);
    request.page_cursor = cursor;
    let restriction = restriction.map(|name| MailboxName::new(name).unwrap());
    let mut pager = SearchPager::new(
        &request,
        restriction.as_ref(),
        crate::account::envelope::WireView::Legacy,
        AccountOperation::SearchMessages,
    )?;
    if let Some(page) = pager.declined() {
        return Ok(page);
    }
    let names = folders
        .iter()
        .map(|(name, _, _)| MailboxName::new(*name).unwrap())
        .collect();
    for folder in pager.folders(names) {
        if pager.is_full() {
            break;
        }
        let (_, uidvalidity, uids) = folders
            .iter()
            .find(|(name, _, _)| *name == folder.as_str())
            .unwrap();
        let entries = uids.iter().map(|uid| (*uid, *uid)).collect();
        pager.accept(
            &folder,
            crate::types::UidValidity::new(*uidvalidity).unwrap(),
            entries,
            |uid| (folder.as_str().to_owned(), uid),
        )?;
    }
    Ok(pager.finish())
}

fn uids_of(page: &Page<(String, u32)>) -> Vec<u32> {
    page.items.iter().map(|(_, uid)| *uid).collect()
}

#[test]
fn a_search_walk_does_not_skip_a_survivor_when_an_earlier_result_is_expunged() {
    let first =
        search_page(&[("INBOX", 7, &[101, 102, 103, 104])], None, 2, None).expect("first page");
    assert_eq!(uids_of(&first), vec![101, 102]);
    assert_eq!(first.estimated_total, None, "the walk was not enumerated");

    // 101 is expunged before the next page is asked for. An offset of 2
    // into the fresh [102, 103, 104] would hand back 104 and lose 103.
    let second = search_page(
        &[("INBOX", 7, &[102, 103, 104])],
        None,
        2,
        first.next_cursor,
    )
    .expect("second page");
    assert_eq!(uids_of(&second), vec![103, 104]);
    assert_eq!(second.next_cursor, None, "the final page ends the walk");
}

#[test]
fn a_search_walk_crosses_folders_in_order_and_skips_folders_it_passed() {
    let folders: &[(&str, u32, &[u32])] = &[("A", 1, &[3, 1]), ("B", 2, &[5]), ("C", 3, &[9, 8])];
    let first = search_page(folders, None, 3, None).expect("first page");
    assert_eq!(
        first.items,
        vec![
            ("A".to_owned(), 1),
            ("A".to_owned(), 3),
            ("B".to_owned(), 5)
        ],
        "a folder's results are walked in UID order"
    );
    // The cursor now stands in B, so folder A changing UIDVALIDITY is
    // not observed: passed folders are not searched again.
    let passed: &[(&str, u32, &[u32])] = &[("A", 99, &[1]), ("B", 2, &[5]), ("C", 3, &[9, 8])];
    let second = search_page(passed, None, 1, first.next_cursor).expect("second page");
    assert_eq!(second.items, vec![("C".to_owned(), 8)]);
    let third = search_page(passed, None, 1, second.next_cursor).expect("third page");
    assert_eq!(third.items, vec![("C".to_owned(), 9)]);
    assert_eq!(third.next_cursor, None);
    assert_eq!(third.estimated_total, None, "a resumed call saw a suffix");

    let whole = search_page(folders, None, 10, None).expect("one page");
    assert_eq!(whole.next_cursor, None);
    assert_eq!(whole.estimated_total, Some(5));
}

#[test]
fn a_search_cursor_whose_folder_vanished_resumes_at_the_next_folder() {
    let first =
        search_page(&[("A", 1, &[1, 2]), ("C", 3, &[4])], None, 1, None).expect("first page");
    assert_eq!(uids_of(&first), vec![1]);
    let second = search_page(&[("C", 3, &[4])], None, 5, first.next_cursor).expect("second page");
    assert_eq!(uids_of(&second), vec![4]);
}

#[test]
fn a_changed_uidvalidity_in_the_cursor_folder_voids_the_walk() {
    let first = search_page(&[("INBOX", 7, &[1, 2])], None, 1, None).expect("first page");
    let err = search_page(&[("INBOX", 8, &[1, 2])], None, 1, first.next_cursor)
        .expect_err("the cursor's UIDs name nothing under a new UIDVALIDITY");
    assert_eq!(
        err.recovery(),
        &bifrost_types::RecoveryClass::Engine(bifrost_types::EngineDirective::RestartScope(
            super::super::folder_scope(&MailboxName::new("INBOX").unwrap()),
        ))
    );
    assert_eq!(err.operation(), Some(AccountOperation::SearchMessages));
}

#[test]
fn a_search_page_refuses_cursors_it_cannot_honour() {
    let malformed = AccountErrorKind::Request(RequestErrorKind::Malformed);
    let is_page_cursor_fault = |err: &AccountError| {
        matches!(
            err.chain().outermost(),
            Cause::Request(RequestCause::InvalidArgument {
                field: Some("page_cursor"),
                ..
            })
        )
    };
    // The retired offset spelling, garbage, and a legacy imap1 payload.
    for cursor in ["2", "not-a-number", "imapsearch1:imap1:5:INBOX:7:9"] {
        let err = search_page(&[], None, 2, Some(cursor.as_bytes().to_vec().into()))
            .expect_err("a cursor this crate did not mint");
        assert_eq!(*err.kind(), malformed, "{cursor}");
        assert!(is_page_cursor_fault(&err), "{cursor}");
    }
    let first = search_page(&[("A", 1, &[1, 2])], Some("A"), 1, None).expect("first page");
    let err = search_page(&[("B", 1, &[1, 2])], Some("B"), 1, first.next_cursor)
        .expect_err("a cursor from another folder restriction");
    assert_eq!(*err.kind(), malformed);
    assert!(is_page_cursor_fault(&err));
}

#[test]
fn a_zero_limit_ends_the_walk_after_the_cursor_checks_without_searching() {
    let folders: &[(&str, u32, &[u32])] = &[("A", 1, &[1, 2])];
    let page = search_page(folders, None, 0, None).expect("a zero limit is answered");
    assert!(page.items.is_empty());
    assert_eq!(page.next_cursor, None, "nothing to mint a position from");
    assert_eq!(
        page.estimated_total, None,
        "a search that never ran claims no total"
    );

    // The local cursor checks still run first.
    let err = search_page(folders, None, 0, Some(b"garbage".to_vec().into()))
        .expect_err("a cursor this crate did not mint");
    assert_eq!(
        *err.kind(),
        AccountErrorKind::Request(RequestErrorKind::Malformed)
    );
    let first = search_page(folders, Some("A"), 1, None).expect("first page");
    search_page(&[("B", 1, &[1])], Some("B"), 0, first.next_cursor)
        .expect_err("a cursor from another folder restriction");
}

#[test]
fn the_search_position_encoding_is_frozen() {
    let position = SearchPosition {
        folder: MailboxName::new("INBOX").unwrap(),
        view: crate::account::envelope::WireView::Legacy,
        uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
        held: None,
        key: crate::types::Uid::new(9).expect("valid protocol test value"),
    };
    let bytes = position.encode();
    assert_eq!(
        String::from_utf8(bytes.clone()).unwrap(),
        format!(
            "imapsearch1:{}",
            super::super::encode_object_id(
                &position.folder,
                crate::types::UidValidity::new(7).expect("nonzero epoch"),
                crate::types::Uid::new(9).expect("valid protocol test value")
            )
            .0
        )
    );
    assert_eq!(
        SearchPosition::decode(
            &bytes,
            crate::account::envelope::WireView::Legacy,
            AccountOperation::Search
        )
        .unwrap(),
        position
    );
}

/// A continuation certifies the whole walk before its position, so one of
/// another view, or the `imapsearch3` form written before views were
/// recorded, is refused before any folder is consulted.
#[test]
fn a_search_cursor_of_another_view_is_refused_whole() {
    use crate::account::envelope::WireView;
    let position = SearchPosition {
        folder: MailboxName::new("INBOX").unwrap(),
        view: WireView::Legacy,
        uidvalidity: crate::types::UidValidity::new(7).expect("nonzero epoch"),
        held: None,
        key: crate::types::Uid::new(9).expect("valid protocol test value"),
    };
    let binding = b"binding".to_vec();
    let bytes = encode_bound_position(&position, &binding, &[]);
    let op = AccountOperation::Search;
    assert_eq!(
        decode_bound_position(&bytes, &binding, WireView::Legacy, op)
            .unwrap()
            .0,
        position
    );
    decode_bound_position(&bytes, &binding, WireView::Accept, op)
        .expect_err("a Legacy-view cursor on an Accept account");
    let mut historical = b"imapsearch3:".to_vec();
    cursor_field(&mut historical, &binding);
    // Exactly what the build before views wrote: an `imap2` position.
    cursor_field(&mut historical, b"imapsearch1:imap2:5:INBOX:7:9");
    decode_bound_position(&historical, &binding, WireView::Legacy, op)
        .expect_err("a cursor written before views were recorded");
}

#[test]
fn imap_date_uses_the_rfc3501_date_text_production() {
    // date-text = date-day "-" date-month "-" date-year, and
    // date-day is 1*2DIGIT, so a single-digit day is not zero-padded.
    assert_eq!(imap_date(SystemTime::UNIX_EPOCH), "1-Jan-1970");
    assert_eq!(
        imap_date(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(60 * 60 * 24 * 364)),
        "31-Dec-1970"
    );
}

#[test]
fn search_plan_defaults_to_all_and_carries_the_folder_restriction() {
    let plan = search_plan(
        &super::super::DavScopeIndex::default(),
        &SearchRequest::default(),
        AccountOperation::SearchMessages,
    )
    .expect("plan");
    assert_eq!(plan.criteria(), "ALL");
    assert!(plan.folder.is_none());

    let plan = search_plan(
        &super::super::DavScopeIndex::default(),
        &SearchRequest::filter(SearchFilter::In(ContainerId("Archive".to_owned()))),
        AccountOperation::SearchMessages,
    )
    .expect("plan");
    assert_eq!(plan.criteria(), "ALL", "In contributes no criteria");
    assert_eq!(
        plan.folder.as_ref().map(MailboxName::as_str),
        Some("Archive")
    );
}

#[test]
fn search_plan_quotes_filter_operands() {
    let plan = search_plan(
        &super::super::DavScopeIndex::default(),
        &SearchRequest::filter(SearchFilter::Subject("quarterly \"report\"".to_owned())),
        AccountOperation::SearchMessages,
    )
    .expect("plan");
    assert_eq!(plan.criteria(), "SUBJECT \"quarterly \\\"report\\\"\"");
}

#[test]
fn search_plan_matches_all_recipient_headers() {
    let plan = search_plan(
        &super::super::DavScopeIndex::default(),
        &SearchRequest::filter(SearchFilter::To("a@b.test".to_owned())),
        AccountOperation::SearchMessages,
    )
    .expect("plan");
    assert_eq!(
        plan.criteria(),
        "OR TO \"a@b.test\" (OR CC \"a@b.test\" BCC \"a@b.test\")"
    );
}

#[test]
fn search_plan_substitutes_or_conjoins_the_provider_query() {
    // With no structured filter the raw query replaces the ALL.
    let plan = search_plan(
        &super::super::DavScopeIndex::default(),
        &SearchRequest::provider("  UNSEEN  "),
        AccountOperation::SearchMessages,
    )
    .expect("plan");
    assert_eq!(plan.criteria(), "UNSEEN", "the raw query is trimmed");

    // With a structured filter the two are juxtaposed, which is
    // IMAP's implicit AND (RFC 3501 Section 6.4.4).
    let mut request = SearchRequest::filter(SearchFilter::From("a@b.test".to_owned()));
    request.provider_query = Some("UNSEEN".to_owned());
    let plan = search_plan(
        &super::super::DavScopeIndex::default(),
        &request,
        AccountOperation::SearchMessages,
    )
    .expect("plan");
    assert_eq!(plan.criteria(), "FROM \"a@b.test\" UNSEEN");

    // A whitespace-only raw query is ignored entirely.
    let plan = search_plan(
        &super::super::DavScopeIndex::default(),
        &SearchRequest::provider("   "),
        AccountOperation::SearchMessages,
    )
    .expect("plan");
    assert_eq!(plan.criteria(), "ALL");
}

#[test]
fn search_plan_rejects_structurally_unsafe_provider_queries() {
    for raw in [")", "(UNSEEN", "SUBJECT \"unterminated", "BODY {4}"] {
        let err = search_plan(
            &super::super::DavScopeIndex::default(),
            &SearchRequest::provider(raw),
            AccountOperation::SearchMessages,
        )
        .expect_err("malformed query");
        assert_eq!(
            *err.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        );
    }
    let plan = search_plan(
        &super::super::DavScopeIndex::default(),
        &SearchRequest::provider("OR (FROM \"a\\\\\\\"b\") (SUBJECT \"{4}\")"),
        AccountOperation::SearchMessages,
    )
    .expect("balanced query");
    assert_eq!(
        plan.criteria(),
        "OR (FROM \"a\\\\\\\"b\") (SUBJECT \"{4}\")"
    );
    let plan = search_plan(
        &super::super::DavScopeIndex::default(),
        &SearchRequest::provider("FROM"),
        AccountOperation::SearchMessages,
    )
    .expect("plan");
    assert_eq!(
        plan.criteria(),
        "FROM",
        "the structural guard does not attempt operand-arity parsing"
    );
}

#[test]
fn and_and_or_combinators_produce_the_expected_criteria_shapes() {
    let and = combine_and(
        &super::super::DavScopeIndex::default(),
        &[
            SearchFilter::From("a@b.test".to_owned()),
            SearchFilter::Subject("hi".to_owned()),
        ],
        AccountOperation::SearchMessages,
    )
    .expect("and");
    assert_eq!(and.criteria(), "FROM \"a@b.test\" SUBJECT \"hi\"");

    // An `In`-only conjunction degenerates to ALL plus the folder.
    let folder_only = combine_and(
        &super::super::DavScopeIndex::default(),
        &[SearchFilter::In(ContainerId("Archive".to_owned()))],
        AccountOperation::SearchMessages,
    )
    .expect("and");
    assert_eq!(folder_only.criteria(), "ALL");
    assert_eq!(
        folder_only.folder.as_ref().map(MailboxName::as_str),
        Some("Archive")
    );

    // RFC 3501 OR takes exactly two search-keys, so a three-way OR
    // has to nest.
    let or = combine_or(
        &super::super::DavScopeIndex::default(),
        &[
            SearchFilter::From("a@b.test".to_owned()),
            SearchFilter::From("c@d.test".to_owned()),
            SearchFilter::From("e@f.test".to_owned()),
        ],
        AccountOperation::SearchMessages,
    )
    .expect("or");
    assert_eq!(
        or.criteria(),
        "OR (OR (FROM \"a@b.test\") (FROM \"c@d.test\")) (FROM \"e@f.test\")"
    );

    assert_eq!(
        combine_or(
            &super::super::DavScopeIndex::default(),
            &[],
            AccountOperation::SearchMessages
        )
        .expect("empty or")
        .criteria(),
        "ALL"
    );
}

#[test]
fn and_across_two_folders_is_rejected_rather_than_silently_narrowed() {
    // IMAP SEARCH runs against one selected mailbox, so a filter
    // naming two folders has no faithful single-command encoding.
    let err = combine_and(
        &super::super::DavScopeIndex::default(),
        &[
            SearchFilter::In(ContainerId("Archive".to_owned())),
            SearchFilter::In(ContainerId("Sent".to_owned())),
        ],
        AccountOperation::SearchMessages,
    )
    .expect_err("two folders");
    assert_eq!(
        *err.kind(),
        AccountErrorKind::Request(RequestErrorKind::Malformed)
    );
    // The same folder twice is not a conflict.
    assert!(
        combine_and(
            &super::super::DavScopeIndex::default(),
            &[
                SearchFilter::In(ContainerId("Archive".to_owned())),
                SearchFilter::In(ContainerId("Archive".to_owned())),
            ],
            AccountOperation::SearchMessages,
        )
        .is_ok()
    );
}

#[test]
fn not_wraps_its_inner_criteria_and_keeps_the_folder() {
    let part = criteria_from_filter(
        &super::super::DavScopeIndex::default(),
        &SearchFilter::Not(Box::new(SearchFilter::And(vec![
            SearchFilter::In(ContainerId("Archive".to_owned())),
            SearchFilter::From("a@b.test".to_owned()),
        ]))),
        AccountOperation::SearchMessages,
    )
    .expect("not");
    assert_eq!(part.criteria(), "NOT (FROM \"a@b.test\")");
    assert_eq!(
        part.folder.as_ref().map(MailboxName::as_str),
        Some("Archive")
    );
}

#[test]
fn has_compiles_to_an_attachment_plan_with_a_sound_universe() {
    let scopes = super::super::DavScopeIndex::default();
    let op = AccountOperation::SearchMessages;
    let plan_for = |filter: SearchFilter, provider: Option<&str>| {
        let mut request = SearchRequest::filter(filter);
        request.provider_query = provider.map(str::to_owned);
        search_plan(&scopes, &request, op).expect("plan")
    };

    // Has never becomes a BODY search.
    let plan = plan_for(pdf_name(), None);
    let SearchQuery::Attachment { tree, universe } = &plan.query else {
        panic!("Has must not compile to a single SEARCH: {plan:?}");
    };
    assert_eq!(*tree, FilterNode::Has(AttachmentFilter::Name("pdf".into())));
    assert_eq!(*universe, "ALL");

    // A conjoined server leaf narrows the universe; the provider query is
    // conjoined into it exactly once; the folder restriction survives.
    let plan = plan_for(
        SearchFilter::And(vec![
            SearchFilter::In(ContainerId("Archive".to_owned())),
            pdf_name(),
            SearchFilter::Subject("q".into()),
        ]),
        Some("UNSEEN"),
    );
    let SearchQuery::Attachment { universe, .. } = &plan.query else {
        panic!("attachment plan expected");
    };
    assert_eq!(*universe, "SUBJECT \"q\" UNSEEN");
    assert_eq!(
        plan.folder.as_ref().map(MailboxName::as_str),
        Some("Archive")
    );

    // A negated attachment subtree cannot narrow the universe.
    let plan = plan_for(
        SearchFilter::Not(Box::new(SearchFilter::And(vec![
            pdf_name(),
            SearchFilter::From("a".into()),
        ]))),
        None,
    );
    let SearchQuery::Attachment { tree, universe } = &plan.query else {
        panic!("attachment plan expected");
    };
    assert_eq!(*universe, "ALL");
    assert!(matches!(tree, FilterNode::Not(_)));

    // Has-free filters keep their single server command.
    assert_eq!(
        plan_for(SearchFilter::Body("pdf".into()), None).criteria(),
        "BODY \"pdf\""
    );
    // An In inside an Or is still refused when the Or carries a Has.
    assert!(
        search_plan(
            &scopes,
            &SearchRequest::filter(SearchFilter::Or(vec![
                pdf_name(),
                SearchFilter::In(ContainerId("Archive".to_owned())),
            ])),
            op,
        )
        .is_err()
    );
}

fn pdf_name() -> SearchFilter {
    SearchFilter::Attachment(AttachmentFilter::Name("pdf".into()))
}

#[test]
fn an_empty_attachment_name_is_malformed() {
    let scopes = super::super::DavScopeIndex::default();
    for name in ["", "  "] {
        let err = search_plan(
            &scopes,
            &SearchRequest::filter(SearchFilter::Attachment(AttachmentFilter::Name(
                name.into(),
            ))),
            AccountOperation::SearchMessages,
        )
        .expect_err("empty name");
        assert!(matches!(
            err.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        ));
    }
}

/// A blank typed operand would compile to a substring search matching every
/// message (`SUBJECT ""`); it is refused wherever it sits in the tree as
/// written, including beside a sibling the compiler would refuse first.
#[test]
fn blank_operands_are_malformed_wherever_they_sit() {
    let scopes = super::super::DavScopeIndex::default();
    let op = AccountOperation::SearchMessages;
    let plan = |filter: SearchFilter| search_plan(&scopes, &SearchRequest::filter(filter), op);
    let malformed = |filter: SearchFilter| {
        let err = plan(filter.clone()).expect_err("blank operand");
        assert!(
            matches!(
                err.kind(),
                AccountErrorKind::Request(RequestErrorKind::Malformed)
            ),
            "{filter:?}"
        );
        err
    };
    for value in ["", " \t"] {
        let leaves = [
            SearchFilter::From(value.into()),
            SearchFilter::To(value.into()),
            SearchFilter::Subject(value.into()),
            SearchFilter::Body(value.into()),
            SearchFilter::Labeled(LabelId(value.into())),
        ];
        for leaf in leaves {
            malformed(leaf.clone());
            malformed(SearchFilter::Not(Box::new(leaf.clone())));
            malformed(SearchFilter::Or(vec![
                SearchFilter::And(Vec::new()),
                leaf.clone(),
            ]));
            // The provider query sibling is refused for its own reason
            // if compiled first; the blank leaf is what the walk reports.
            let err = malformed(SearchFilter::And(vec![
                SearchFilter::ProviderQuery("FROM (a".into()),
                leaf,
            ]));
            assert!(format!("{err:?}").contains("needs a value"), "{err:?}");
        }
    }

    // `In` is judged on emptiness: the empty literal id and the escaped
    // spelling of the empty name are refused, a whitespace-only id is a
    // legal IMAP folder name this account lists verbatim.
    malformed(SearchFilter::In(ContainerId(String::new())));
    malformed(SearchFilter::In(ContainerId("~imap-wire:AA".into())));
    let spaced = plan(SearchFilter::In(ContainerId(" ".into()))).expect("folder named space");
    assert_eq!(spaced.folder.as_ref().map(MailboxName::as_str), Some(" "));
}

#[test]
fn a_provider_query_leaf_is_one_grouped_operand() {
    let scopes = super::super::DavScopeIndex::default();
    let op = AccountOperation::SearchMessages;
    let plan = |filter: SearchFilter| search_plan(&scopes, &SearchRequest::filter(filter), op);

    // A multi-key raw operand stays one operand of OR and of NOT.
    let or = plan(SearchFilter::Or(vec![
        SearchFilter::ProviderQuery("FROM a UNSEEN".into()),
        SearchFilter::Subject("q".into()),
    ]))
    .expect("plan");
    assert_eq!(or.criteria(), "OR ((FROM a UNSEEN)) (SUBJECT \"q\")");
    let not = plan(SearchFilter::Not(Box::new(SearchFilter::ProviderQuery(
        "FROM a UNSEEN".into(),
    ))))
    .expect("plan");
    assert_eq!(not.criteria(), "NOT ((FROM a UNSEEN))");

    for bad in ["", "  ", "FROM (a", "FROM {3}"] {
        let err = plan(SearchFilter::ProviderQuery(bad.into())).expect_err(bad);
        assert!(matches!(
            err.kind(),
            AccountErrorKind::Request(RequestErrorKind::Malformed)
        ));
    }
}

#[test]
fn flatten_thread_deep_chain_preserves_preorder() {
    let mut root = ThreadNode::new(Some(50_000), Vec::new());
    for uid in (1..50_000).rev() {
        root = ThreadNode::new(Some(uid), vec![root]);
    }
    let root = ThreadNode::new(None, vec![root, ThreadNode::new(Some(50_001), Vec::new())]);
    let mut uids = Vec::new();
    flatten_thread(&root, &mut uids);
    assert!(uids.into_iter().eq(1..=50_001));
    drop(root);
}

#[test]
fn search_continuations_bind_filter_provider_query_and_surface_but_not_limit() {
    let folder = MailboxName::new("INBOX").unwrap();
    let mut request = SearchRequest::filter(SearchFilter::Subject("quarterly".into()));
    request.provider_query = Some("UNSEEN".into());
    request.limit = Some(1);
    let mut pager = SearchPager::new(
        &request,
        None,
        crate::account::envelope::WireView::Legacy,
        AccountOperation::SearchMessages,
    )
    .unwrap();
    pager
        .accept(
            &folder,
            crate::types::UidValidity::new(7).unwrap(),
            vec![(1, 1), (2, 2)],
            |uid| uid,
        )
        .unwrap();
    request.page_cursor = pager.finish().next_cursor;
    assert!(request.page_cursor.is_some());
    request.limit = Some(20);
    assert!(
        SearchPager::<u32>::new(&request, None, LEGACY, AccountOperation::SearchMessages).is_ok()
    );
    let mut changed = request.clone();
    changed.filter = Some(SearchFilter::Subject("annual".into()));
    assert!(
        SearchPager::<u32>::new(&changed, None, LEGACY, AccountOperation::SearchMessages).is_err()
    );
    changed = request.clone();
    changed.provider_query = Some("SEEN".into());
    assert!(
        SearchPager::<u32>::new(&changed, None, LEGACY, AccountOperation::SearchMessages).is_err()
    );
    assert!(SearchPager::<u32>::new(&request, None, LEGACY, AccountOperation::Search).is_err());
}

#[test]
fn recipient_search_refuses_cursors_from_the_to_only_compiler() {
    let position = SearchPosition {
        folder: MailboxName::new("INBOX").unwrap(),
        view: LEGACY,
        uidvalidity: crate::types::UidValidity::new(7).unwrap(),
        held: None,
        key: crate::types::Uid::new(9).unwrap(),
    };
    let op = AccountOperation::SearchMessages;
    let mut request = SearchRequest::filter(SearchFilter::Not(Box::new(SearchFilter::Or(vec![
        SearchFilter::Subject("quarterly".into()),
        SearchFilter::To("a@b.test".into()),
    ]))));
    let old_binding = format!("{:?}|{:?}|{:?}", request.filter, request.provider_query, op);
    request.page_cursor =
        Some(encode_bound_position(&position, old_binding.as_bytes(), &[]).into());

    let error = SearchPager::<u32>::new(&request, None, LEGACY, op)
        .err()
        .expect("recipient searches must restart after the compiler changes");
    assert!(matches!(
        error.chain().outermost(),
        Cause::Request(RequestCause::InvalidArgument {
            field: Some("page_cursor"),
            ..
        })
    ));
}

#[test]
fn attachment_name_search_refuses_cursors_from_the_context_sensitive_evaluator() {
    let position = SearchPosition {
        folder: MailboxName::new("INBOX").unwrap(),
        view: LEGACY,
        uidvalidity: crate::types::UidValidity::new(7).unwrap(),
        held: None,
        key: crate::types::Uid::new(9).unwrap(),
    };
    let op = AccountOperation::SearchMessages;
    let mut request = SearchRequest::filter(SearchFilter::Not(Box::new(SearchFilter::Or(vec![
        SearchFilter::Subject("quarterly".into()),
        SearchFilter::Attachment(AttachmentFilter::Name("report".into())),
    ]))));
    let old_binding = format!("{:?}|{:?}|{:?}", request.filter, request.provider_query, op);
    request.page_cursor =
        Some(encode_bound_position(&position, old_binding.as_bytes(), &[]).into());

    let error = SearchPager::<u32>::new(&request, None, LEGACY, op)
        .err()
        .expect("attachment name searches must restart after matching semantics change");
    assert!(matches!(
        error.chain().outermost(),
        Cause::Request(RequestCause::InvalidArgument {
            field: Some("page_cursor"),
            ..
        })
    ));
}

#[test]
fn unbound_search_positions_are_refused_cleanly() {
    let position = SearchPosition {
        folder: MailboxName::new("INBOX").unwrap(),
        view: LEGACY,
        uidvalidity: crate::types::UidValidity::new(7).unwrap(),
        held: None,
        key: crate::types::Uid::new(9).unwrap(),
    };
    let mut request = SearchRequest::default();
    request.page_cursor = Some(position.encode().into());
    let error = SearchPager::<u32>::new(&request, None, LEGACY, AccountOperation::SearchMessages)
        .err()
        .expect("an unbound cursor must restart");
    assert!(matches!(
        error.chain().outermost(),
        Cause::Request(RequestCause::InvalidArgument {
            field: Some("page_cursor"),
            ..
        })
    ));
}

#[test]
fn search_quarantines_folder_failures_without_claiming_a_complete_total() {
    use bifrost_types::{AccountErrorBuilder, PrimaryCause, ResourceKind};
    let folder = MailboxName::new("Shared").unwrap();
    let gone = AccountErrorBuilder::new(PrimaryCause::Request(RequestCause::NotFound {
        what: ResourceKind::Mailbox,
        id: Some(folder.account_id()),
        evidence: bifrost_types::AbsenceEvidence::Unqualified,
    }))
    .operation(AccountOperation::SearchMessages)
    .try_build()
    .unwrap();
    let denied = super::super::error::test_support::personal_permission_denied();
    let scope = super::super::folder_scope(&folder);
    let revoked = denied.clone().revoke_foreign_scope(
        scope.clone(),
        Some(&bifrost_types::PrincipalId("owner".into())),
    );
    for error in [gone, denied, revoked] {
        let mut pager = SearchPager::new(
            &SearchRequest::default(),
            None,
            crate::account::envelope::WireView::Legacy,
            AccountOperation::SearchMessages,
        )
        .unwrap();
        pager
            .skip_or_fail(&folder, error.clone(), SearchPhase::Execution)
            .unwrap();
        pager
            .accept(
                &MailboxName::new("Z").unwrap(),
                crate::types::UidValidity::new(1).unwrap(),
                vec![(1, 1)],
                |uid| uid,
            )
            .unwrap();
        let page = pager.finish();
        assert_eq!(page.items, [1]);
        assert_eq!(page.estimated_total, None);
        assert_eq!(page.skipped_scopes.len(), 1);
        assert_eq!(
            page.skipped_scopes[0].scope,
            bifrost_types::ErrorScope::Cursor(scope.clone())
        );
        assert_eq!(page.skipped_scopes[0].error.kind(), error.kind());
    }
}

#[test]
fn search_does_not_quarantine_account_or_query_failures() {
    use super::super::error::test_support;
    let folder = MailboxName::new("INBOX").unwrap();
    for error in [
        test_support::discovery_transport(AccountOperation::SearchMessages),
        test_support::expired_auth(),
        pim_malformed(AccountOperation::SearchMessages, "bad query"),
        super::super::error::unsupported(AccountOperation::SearchMessages),
        search_cursor_voided(AccountOperation::SearchMessages, &folder),
    ] {
        let mut pager = SearchPager::<u32>::new(
            &SearchRequest::default(),
            None,
            LEGACY,
            AccountOperation::SearchMessages,
        )
        .unwrap();
        assert!(
            pager
                .skip_or_fail(&folder, error, SearchPhase::Execution)
                .is_err()
        );
    }
}

#[test]
fn discovery_gaps_join_folder_failures_once_and_respect_mail_restrictions() {
    use bifrost_types::ErrorScope;
    let folder = MailboxName::new("Shared/Inbox").unwrap();
    let error = super::super::error::test_support::personal_permission_denied();
    let skips = vec![
        SkippedScope {
            scope: ErrorScope::Namespace {
                prefix: "Shared/".into(),
            },
            error: error.clone(),
        },
        SkippedScope {
            scope: ErrorScope::Cursor(super::super::folder_scope(&folder)),
            error: error.clone(),
        },
        SkippedScope {
            scope: ErrorScope::ContactCollection,
            error: error.clone(),
        },
    ];
    for op in [AccountOperation::Search, AccountOperation::SearchMessages] {
        let mut pager =
            SearchPager::<u32>::new(&SearchRequest::default(), None, LEGACY, op).unwrap();
        pager.include_discovery_skips(&skips, None);
        pager.include_discovery_skips(&skips, None);
        pager
            .skip_or_fail(&folder, error.clone(), SearchPhase::Execution)
            .unwrap();
        let page = pager.finish();
        assert_eq!(page.skipped_scopes.len(), 2);
        assert_eq!(page.estimated_total, None);
        let inbox = MailboxName::new("INBOX").unwrap();
        let mut pager =
            SearchPager::<u32>::new(&SearchRequest::default(), Some(&inbox), LEGACY, op).unwrap();
        pager.include_discovery_skips(&skips, Some(&inbox));
        assert!(pager.finish().skipped_scopes.is_empty());
    }
}

#[tokio::test]
async fn search_pages_expose_open_discovery_gaps_on_both_surfaces() {
    use super::super::test_support::scripted_account_parts;
    use crate::connection::test_support::{driver_pair, preauth_greeting};
    let (conn, _peer) = driver_pair(&preauth_greeting("IMAP4rev1 THREAD=REFERENCES")).await;
    let mut parts = scripted_account_parts(conn, 1);
    parts.capabilities.pim_methods.search = true;
    parts.capabilities.pim_methods.search_messages = true;
    parts.discovery_skips.push(SkippedScope {
        scope: bifrost_types::ErrorScope::Account,
        error: super::super::error::test_support::discovery_transport(AccountOperation::Discover),
    });
    let account = ImapAccount::new(parts);
    let messages = search_messages(account.clone(), SearchRequest::default())
        .await
        .unwrap();
    let threads = search(account, SearchRequest::default()).await.unwrap();
    assert_eq!(messages.skipped_scopes.len(), 1);
    assert_eq!(threads.skipped_scopes.len(), 1);
    assert_eq!(messages.estimated_total, None);
    assert_eq!(threads.estimated_total, None);
}

#[test]
fn runtime_search_skips_survive_every_continuation_and_deduplicate_discovery() {
    for op in [AccountOperation::Search, AccountOperation::SearchMessages] {
        for kind in 0..=3 {
            let folder = MailboxName::new("A/shared").unwrap();
            let healthy = MailboxName::new("Z").unwrap();
            let skip = restored_runtime_skip(&folder, kind, op);
            let mut request = SearchRequest::default();
            request.limit = Some(1);
            let mut pager = SearchPager::new(
                &request,
                None,
                crate::account::envelope::WireView::Legacy,
                op,
            )
            .unwrap();
            pager
                .skip_or_fail(&folder, skip.error.clone(), SearchPhase::Execution)
                .unwrap();
            let epoch = crate::types::UidValidity::new(7).unwrap();
            pager
                .accept(&healthy, epoch, vec![(1, 1), (2, 2), (3, 3)], |uid| uid)
                .unwrap();
            let mut page = pager.finish();
            for expected in [2, 3] {
                request.page_cursor = page.next_cursor.take();
                assert!(request.page_cursor.is_some());
                let mut pager = SearchPager::new(
                    &request,
                    None,
                    crate::account::envelope::WireView::Legacy,
                    op,
                )
                .unwrap();
                // The quarantine lies before the resumed folder and will never
                // be visited again. Cursor state alone must disclose the gap.
                assert_eq!(
                    pager
                        .folders(vec![folder.clone(), healthy.clone()])
                        .as_slice(),
                    std::slice::from_ref(&healthy)
                );
                if expected == 3 {
                    pager.include_discovery_skips(std::slice::from_ref(&skip), None);
                }
                pager
                    .accept(&healthy, epoch, vec![(1, 1), (2, 2), (3, 3)], |uid| uid)
                    .unwrap();
                page = pager.finish();
                assert_eq!(page.items, [expected]);
                assert_eq!(page.skipped_scopes.len(), 1);
                assert_eq!(page.skipped_scopes[0].scope, skip.scope);
                assert_eq!(page.skipped_scopes[0].error.kind(), skip.error.kind());
                assert_eq!(page.estimated_total, None);
            }
            assert!(page.next_cursor.is_none());
        }
    }
}

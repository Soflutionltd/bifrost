use super::super::{search, search_messages};
use crate::sync::registry::{Registry, Slot};
use bifrost_types::{
    AccountErrorKind, AttachmentFilter, ContainerId, ObjectId, SearchFilter, SearchRequest,
    ThreadId,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

/// One message of the fixture mailbox.
#[derive(Clone)]
struct Mail {
    id: &'static str,
    thread: &'static str,
    received: i64,
    mailbox: &'static str,
    /// Part names; the structure is one `multipart/mixed` holding a text
    /// part and one part per name.
    names: &'static [&'static str],
}

/// A JMAP server double that evaluates the RFC 8621 conditions the
/// verifier sends here (`inMailbox`, `after`, `before`) and the AND/OR/NOT
/// operators, panics on any other condition, sorts by
/// `receivedAt` desc and pages by position, so paging and residual queries
/// are exercised against real set semantics rather than canned ids.
#[derive(Clone)]
struct Fixture {
    mails: Arc<Vec<Mail>>,
    requests: Arc<Mutex<Vec<serde_json::Value>>>,
    /// Drop `subParts` from every multipart part.
    truncate_structure: bool,
}

impl Fixture {
    fn new(mails: Vec<Mail>) -> Self {
        Self {
            mails: Arc::new(mails),
            requests: Arc::new(Mutex::new(Vec::new())),
            truncate_structure: false,
        }
    }

    fn calls(&self, method: &str) -> Vec<serde_json::Value> {
        self.requests
            .lock()
            .expect("requests")
            .iter()
            .filter(|call| call[0] == serde_json::json!(method))
            .map(|call| call[1].clone())
            .collect()
    }

    fn matches(mail: &Mail, filter: &serde_json::Value) -> bool {
        if let Some(operator) = filter.get("operator").and_then(|op| op.as_str()) {
            let conditions = filter["conditions"].as_array().expect("conditions");
            return match operator {
                "AND" => conditions.iter().all(|c| Self::matches(mail, c)),
                "OR" => conditions.iter().any(|c| Self::matches(mail, c)),
                "NOT" => !conditions.iter().any(|c| Self::matches(mail, c)),
                other => panic!("operator {other}"),
            };
        }
        let object = filter.as_object().expect("condition object");
        object.iter().all(|(key, value)| match key.as_str() {
            "inMailbox" => value == mail.mailbox,
            // Strict, as released Stalwart reads it; RFC 8621 says
            // inclusive, and the verifier must be right under both.
            "after" => mail.received > Self::second(value),
            "before" => mail.received < Self::second(value),
            other => panic!("the verifier must not send {other}"),
        })
    }

    fn second(value: &serde_json::Value) -> i64 {
        value
            .as_str()
            .expect("UTCDate")
            .parse::<jiff::Timestamp>()
            .expect("UTCDate parses")
            .as_second()
    }

    fn structure(&self, mail: &Mail) -> serde_json::Value {
        let mut parts = vec![serde_json::json!({"type": "text/plain"})];
        parts.extend(
            mail.names
                .iter()
                .map(|name| serde_json::json!({"type": "application/pdf", "name": name})),
        );
        if self.truncate_structure {
            serde_json::json!({"type": "multipart/mixed"})
        } else {
            serde_json::json!({"type": "multipart/mixed", "subParts": parts})
        }
    }
}

// A double's `expect` asserts what the client sent; it is not an error path.
#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for Fixture {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: serde_json::Value = serde_json::from_slice(&body).expect("request json");
        let call = request["methodCalls"][0].clone();
        self.requests.lock().expect("requests").push(call.clone());
        let name = call[0].as_str().expect("method name").to_string();
        let call_id = call[2].as_str().expect("call id").to_string();
        let args = &call[1];
        let arguments = match name.as_str() {
            "Email/query" => {
                assert_eq!(args["collapseThreads"], serde_json::json!(false));
                let mut hits: Vec<&Mail> = self
                    .mails
                    .iter()
                    .filter(|mail| args.get("filter").is_none_or(|f| Self::matches(mail, f)))
                    .collect();
                hits.sort_by_key(|mail| std::cmp::Reverse(mail.received));
                let position =
                    usize::try_from(args["position"].as_u64().unwrap_or(0)).expect("position");
                let limit = usize::try_from(args["limit"].as_u64().expect("limit")).expect("limit");
                let ids: Vec<&str> = hits
                    .iter()
                    .skip(position)
                    .take(limit)
                    .map(|mail| mail.id)
                    .collect();
                serde_json::json!({
                    "accountId": args["accountId"],
                    "queryState": "q-1",
                    "canCalculateChanges": false,
                    "position": position,
                    "total": hits.len(),
                    "ids": ids,
                })
            }
            "Email/get" => {
                let list: Vec<serde_json::Value> = args["ids"]
                    .as_array()
                    .expect("ids")
                    .iter()
                    .filter_map(|id| self.mails.iter().find(|mail| id == mail.id))
                    .map(|mail| {
                        serde_json::json!({
                            "id": mail.id,
                            "threadId": mail.thread,
                            "receivedAt": jiff::Timestamp::from_second(mail.received)
                                .expect("fixture time")
                                .to_string(),
                            "bodyStructure": self.structure(mail),
                        })
                    })
                    .collect();
                serde_json::json!({
                    "accountId": args["accountId"],
                    "state": "s-1",
                    "list": list,
                    "notFound": [],
                })
            }
            other => panic!("unexpected method {other}"),
        };
        Ok(bytes::Bytes::from(
            serde_json::json!({
                "sessionState": "session-1",
                "methodResponses": [[name, arguments, call_id]]
            })
            .to_string(),
        ))
    }
}

fn session() -> crate::core::session::Session {
    serde_json::from_value(serde_json::json!({
        "capabilities": {
            "urn:ietf:params:jmap:core": {
                "maxSizeUpload": 1000,
                "maxConcurrentUpload": 2,
                "maxSizeRequest": 100_000,
                "maxConcurrentRequests": 4,
                "maxCallsInRequest": 8,
                "maxObjectsInGet": 256,
                "maxObjectsInSet": 256,
                "collationAlgorithms": []
            },
            "urn:ietf:params:jmap:mail": {}
        },
        "accounts": {
            "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false,
                "accountCapabilities": {"urn:ietf:params:jmap:mail": {}}}
        },
        "primaryAccounts": {"urn:ietf:params:jmap:mail": "primary"},
        "username": "user@example.test",
        "apiUrl": "https://example.test/jmap/api",
        "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
        "uploadUrl": "https://example.test/upload/{accountId}",
        "eventSourceUrl": "https://example.test/eventsource",
        "state": "session-1"
    }))
    .expect("session parses")
}

fn registry(fixture: &Fixture) -> Arc<Registry> {
    let client = crate::client::Client::with_transport(
        fixture.clone(),
        session(),
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    Arc::new(Registry::from_test(
        Slot::new(client, "primary"),
        Arc::new(HashMap::<crate::core::id::AccountId, Slot>::new()),
    ))
}

fn mailbox() -> Vec<Mail> {
    vec![
        Mail {
            id: "M1",
            thread: "T1",
            received: 1_000_050,
            mailbox: "inbox",
            names: &["Invoice-May.PDF"],
        },
        Mail {
            id: "M2",
            thread: "T2",
            received: 1_000_040,
            mailbox: "archive",
            names: &["photo.jpg"],
        },
        Mail {
            id: "M3",
            thread: "T1",
            received: 1_000_030,
            mailbox: "inbox",
            names: &["invoice-april.pdf"],
        },
        Mail {
            id: "M4",
            thread: "T3",
            received: 1_000_020,
            mailbox: "archive",
            names: &[],
        },
        Mail {
            id: "M5",
            thread: "T4",
            received: 1_000_010,
            mailbox: "archive",
            names: &["final_invoice.pdf"],
        },
    ]
}

fn name(text: &str) -> SearchFilter {
    SearchFilter::Attachment(AttachmentFilter::Name(text.into()))
}

fn container(id: &str) -> SearchFilter {
    SearchFilter::In(ContainerId(
        crate::sync::foreign::encode_foreign("primary", id).0,
    ))
}

fn object(id: &str) -> ObjectId {
    ObjectId(crate::sync::foreign::encode_object("primary", id))
}

fn thread(id: &str) -> ThreadId {
    ThreadId(crate::sync::foreign::encode_object("primary", id))
}

/// Walk every page of a message search and return the hits in order.
async fn walk_messages(fixture: &Fixture, filter: SearchFilter, limit: u32) -> Vec<ObjectId> {
    let mut items = Vec::new();
    let mut cursor = None;
    for _ in 0..20 {
        let mut request = SearchRequest::filter(filter.clone());
        request.limit = Some(limit);
        request.page_cursor = cursor;
        let page = search_messages(registry(fixture), request)
            .await
            .expect("verified search succeeds");
        assert_eq!(page.estimated_total, None, "the universe total is not ours");
        items.extend(page.items);
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => return items,
        }
    }
    panic!("the walk did not terminate");
}

/// The defect: on a server without the Cyrus extension an attachment-name
/// search was refused outright. It now answers from part names,
/// case-insensitively, without sending any attachment condition.
#[tokio::test]
async fn attachment_name_search_is_answered_from_part_names() {
    let fixture = Fixture::new(mailbox());
    let hits = walk_messages(&fixture, name("INVOICE"), 50).await;
    assert_eq!(hits, vec![object("M1"), object("M3"), object("M5")]);
    let queries = fixture.calls("Email/query");
    assert_eq!(
        queries.len(),
        1,
        "a name-only filter needs no residual query"
    );
    assert!(queries[0].get("filter").is_none(), "{:?}", queries[0]);
}

/// `Not(Name)` is the complement inside the universe: a message without any
/// attachment matches, which is why `hasAttachment` cannot be the universe.
#[tokio::test]
async fn a_negated_name_keeps_messages_without_attachments() {
    let fixture = Fixture::new(mailbox());
    let hits = walk_messages(&fixture, SearchFilter::Not(Box::new(name("invoice"))), 50).await;
    assert_eq!(hits, vec![object("M2"), object("M4")]);
}

/// A name mixed with server conditions under `Or` is decided per message:
/// the server half is asked as one residual query, the name half locally.
#[tokio::test]
async fn a_name_under_or_with_a_folder_is_exact() {
    let fixture = Fixture::new(mailbox());
    let filter = SearchFilter::And(vec![
        SearchFilter::Or(vec![name("invoice"), container("archive")]),
        SearchFilter::Not(Box::new(SearchFilter::And(vec![
            container("archive"),
            name("photo"),
        ]))),
    ]);
    let hits = walk_messages(&fixture, filter, 50).await;
    // M1, M3, M5 by name; M4 by folder; M2 is in archive but named photo.
    assert_eq!(
        hits,
        vec![object("M1"), object("M3"), object("M4"), object("M5")]
    );
    assert!(
        fixture.calls("Email/query").len() > 1,
        "messages without the name are decided by a residual query"
    );
}

/// Paging by one: short pages carry a cursor and the walk yields the same
/// hits as one large page, each once.
#[tokio::test]
async fn single_item_pages_walk_every_hit_once() {
    let fixture = Fixture::new(mailbox());
    let hits = walk_messages(&fixture, name("invoice"), 1).await;
    assert_eq!(hits, vec![object("M1"), object("M3"), object("M5")]);
}

/// A thread search emits a thread at its first matching member, and the
/// cursor keeps it from reappearing when a later page reaches another
/// matching member of the same thread.
#[tokio::test]
async fn a_thread_matches_once_across_pages() {
    let fixture = Fixture::new(mailbox());
    let mut threads = Vec::new();
    let mut cursor = None;
    for _ in 0..20 {
        let mut request = SearchRequest::filter(name("invoice"));
        request.limit = Some(1);
        request.page_cursor = cursor;
        let page = search(registry(&fixture), request)
            .await
            .expect("verified thread search succeeds");
        assert!(page.unplaced.is_empty());
        threads.extend(page.page.items);
        cursor = page.page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(threads, vec![thread("T1"), thread("T4")]);
}

/// A matching candidate the server answered without a `threadId` is
/// verified like any other and reported unplaced, once, by its qualified
/// email id, while the walk goes on to later threads; a thread-less
/// candidate that does not match is not reported; and a message search
/// never needed the thread at all.
#[tokio::test]
async fn a_thread_less_match_is_reported_unplaced_and_the_walk_goes_on() {
    let mut mails = mailbox();
    mails[2].thread = "";
    mails[3].thread = "";
    let fixture = Fixture::new(mails);
    let mut threads = Vec::new();
    let mut unplaced = Vec::new();
    let mut cursor = None;
    for _ in 0..20 {
        let mut request = SearchRequest::filter(name("invoice"));
        request.limit = Some(1);
        request.page_cursor = cursor;
        let page = search(registry(&fixture), request)
            .await
            .expect("a thread-less match does not fail the page");
        assert!(
            page.page.items.len() + page.unplaced.len() <= 1,
            "the limit bounds unplaced hits too"
        );
        threads.extend(page.page.items);
        unplaced.extend(page.unplaced);
        cursor = page.page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(threads, vec![thread("T1"), thread("T4")]);
    assert_eq!(
        unplaced
            .iter()
            .map(|hit| hit.id.clone())
            .collect::<Vec<_>>(),
        vec![object("M3")]
    );
    assert_eq!(
        *unplaced[0].error.kind(),
        AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::ContractViolation)
    );
    let hits = walk_messages(&fixture, name("invoice"), 50).await;
    assert_eq!(hits, vec![object("M1"), object("M3"), object("M5")]);
}

/// A multipart part without its children is missing evidence, never "no
/// such name": under `Not(Name)` it would otherwise show excluded mail.
#[tokio::test]
async fn an_incomplete_body_structure_fails_the_page() {
    let mut fixture = Fixture::new(mailbox());
    fixture.truncate_structure = true;
    let error = search_messages(
        registry(&fixture),
        SearchRequest::filter(SearchFilter::Not(Box::new(name("invoice")))),
    )
    .await
    .expect_err("incomplete structure");
    assert!(format!("{error:?}").contains("subParts"), "{error:?}");
}

/// A cursor from a verified search cannot resume a server-evaluated one,
/// nor a verified search with other criteria.
#[tokio::test]
async fn a_verified_cursor_resumes_only_its_own_search() {
    let fixture = Fixture::new(mailbox());
    let mut request = SearchRequest::filter(name("invoice"));
    request.limit = Some(1);
    let page = search_messages(registry(&fixture), request)
        .await
        .expect("first page");
    let cursor = page.next_cursor.expect("more remain");

    let mut other = SearchRequest::filter(name("photo"));
    other.page_cursor = Some(cursor.clone());
    let error = search_messages(registry(&fixture), other)
        .await
        .expect_err("other criteria");
    assert!(
        matches!(error.kind(), AccountErrorKind::Request(_)),
        "{error:?}"
    );

    let mut plain = SearchRequest::filter(container("inbox"));
    plain.page_cursor = Some(cursor);
    let error = search_messages(registry(&fixture), plain)
        .await
        .expect_err("a verified cursor on a server search");
    assert!(
        matches!(error.kind(), AccountErrorKind::Request(_)),
        "{error:?}"
    );
}

/// A leaf no JMAP server can answer is refused before the walk, even where
/// only some candidates' residuals would expose it.
#[tokio::test]
async fn an_unanswerable_leaf_is_refused_before_the_wire() {
    let fixture = Fixture::new(mailbox());
    let filter = SearchFilter::Or(vec![
        name("invoice"),
        SearchFilter::And(vec![
            name("photo"),
            SearchFilter::Attachment(AttachmentFilter::MediaType(
                bifrost_types::MediaTypePattern::parse("application/pdf").expect("pattern"),
            )),
        ]),
    ]);
    let error = search_messages(registry(&fixture), SearchRequest::filter(filter))
        .await
        .expect_err("no attachment-type condition");
    assert!(
        matches!(error.kind(), AccountErrorKind::Unsupported(_)),
        "{error:?}"
    );
    assert!(fixture.calls("Email/query").is_empty());
}

/// A page filled by the last position of a known list is terminal.
#[tokio::test]
async fn a_page_filled_at_the_end_of_the_list_is_terminal() {
    let fixture = Fixture::new(mailbox());
    let mut request = SearchRequest::filter(name("final"));
    request.limit = Some(1);
    let page = search_messages(registry(&fixture), request)
        .await
        .expect("search succeeds");
    assert_eq!(page.items, vec![object("M5")]);
    assert!(page.next_cursor.is_none());
}

/// A walk that reads to the end refuses a page that starts elsewhere or
/// ends before the reported total.
#[test]
fn a_contradictory_page_is_not_completion() {
    let op = bifrost_types::AccountOperation::SearchMessages;
    assert!(super::checked_page(0, 3, 2, Some(10), op).is_err());
    assert!(super::checked_page(4, 4, 0, Some(10), op).is_err());
    assert_eq!(super::checked_page(10, 10, 0, Some(10), op).ok(), Some(10));
    assert_eq!(super::checked_page(0, 0, 2, None, op).ok(), Some(2));
}

/// Case folding is per character, so a final sigma in a name still
/// contains the same letter searched alone.
#[test]
fn name_matching_folds_without_final_sigma_context() {
    let names = vec![super::fold_case("ΟΣ.pdf")];
    assert!(super::name_matches(&names, "Σ.pdf"));
}

/// The fold: widening keeps every possible hit, and constants absorb.
#[test]
fn widening_follows_negation_parity() {
    use super::{Folded, widen};
    let folded = |filter: &SearchFilter| match widen(filter) {
        Folded::Const(value) => Some(value),
        Folded::Filter(_) => None,
    };
    assert_eq!(folded(&name("a")), Some(true));
    assert_eq!(folded(&SearchFilter::Not(Box::new(name("a")))), Some(true));
    assert_eq!(
        folded(&SearchFilter::And(vec![
            name("a"),
            SearchFilter::Not(Box::new(name("a")))
        ])),
        Some(true)
    );
    assert!(matches!(
        widen(&SearchFilter::And(vec![name("a"), container("inbox")])),
        Folded::Filter(SearchFilter::In(_))
    ));
    assert!(matches!(
        widen(&SearchFilter::Or(vec![name("a"), container("inbox")])),
        Folded::Const(true)
    ));
}

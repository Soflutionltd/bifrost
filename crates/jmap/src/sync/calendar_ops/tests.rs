use super::*;
use crate::account::Account as JmapProtoAccount;
use crate::calendar::CalendarRights;
use crate::calendar_event::{
    CalendarEvent as JmapCalendarEvent, CalendarEventCreate, CalendarEventId, CalendarEventPatch,
};
use crate::sync::page_cursor::PageKind;
use bifrost_types::calendar::{OccurrenceKey, ViewerZone};
use bifrost_types::{
    AccountError, AccountErrorKind, AccountOperation, AttendeeRole, CalendarAddress, CalendarEvent,
    CalendarId, CalendarProvenance, EventAttendee, EventAvailability, EventCreate, EventId,
    EventOrganizer, EventPatch, EventRange, EventRecurrence, EventSearchRequest, EventStatus,
    EventTime, EventVisibility, Page, ProtocolKind, RecurrenceEdit, ReminderRelativeTo,
    ReminderTrigger, RsvpStatus,
};
use serde_json::{Map, Value, json};

fn time(value: &str) -> EventTime {
    EventTime::from_observed(value.to_string(), None)
}

/// An id of the `primary` test account as every door mints it.
fn pq(native: &str) -> String {
    crate::sync::foreign::encode_object("primary", native)
}

/// The native id the account door strips a read's qualified id to.
fn native(id: &EventId) -> EventId {
    EventId(crate::sync::foreign::native_object(&id.0).to_owned())
}

/// Answers `CalendarEvent/query` with a fixed id list and total, and
/// `CalendarEvent/get` with events in calendar `other`. A query carrying an
/// `inCalendar` condition for any other calendar matches nothing, as a
/// server applying the condition would answer.
struct SearchTransport;

fn in_calendar_condition(filter: &Value) -> Option<&str> {
    filter
        .get("inCalendar")
        .and_then(Value::as_str)
        .or_else(|| {
            filter
                .get("conditions")?
                .as_array()?
                .iter()
                .find_map(in_calendar_condition)
        })
}

// A double's `expect` asserts what the client sent; it is not an error path.
#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for SearchTransport {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: Value = serde_json::from_slice(&body).expect("request json");
        let call = request["methodCalls"][0].clone();
        let name = call[0].as_str().expect("method name").to_string();
        let call_id = call[2].as_str().expect("call id").to_string();
        let arguments = match name.as_str() {
            "CalendarEvent/query"
                if in_calendar_condition(&call[1]["filter"]).is_some_and(|c| c != "other") =>
            {
                json!({
                    "accountId": "primary",
                    "queryState": "q1",
                    "canCalculateChanges": false,
                    "position": 0,
                    "total": 0,
                    "ids": []
                })
            }
            "CalendarEvent/query" => json!({
                "accountId": "primary",
                "queryState": "q1",
                "canCalculateChanges": false,
                "position": 0,
                "total": 9,
                "ids": ["e1", "e2"]
            }),
            "CalendarEvent/get" => json!({
                "accountId": "primary",
                "state": "s1",
                "list": [{
                    "id": "e1",
                    "calendarIds": {"other": true},
                    "start": "2026-06-01T09:00:00",
                    "duration": "PT1H"
                }, {
                    "id": "e2",
                    "calendarIds": {"other": true},
                    "status": "cancelled",
                    "start": "2026-06-02T09:00:00",
                    "duration": "PT1H"
                }],
                "notFound": []
            }),
            other => panic!("unexpected method {other}"),
        };
        let response = json!({
            "sessionState": "session-1",
            "methodResponses": [[name, arguments, call_id]]
        });
        Ok(bytes::Bytes::from(response.to_string()))
    }
}

fn search_account() -> CalendarRoute {
    let session: crate::core::session::Session = serde_json::from_value(json!({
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
            "urn:ietf:params:jmap:calendars": {}
        },
        "accounts": {
            "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false,
                "accountCapabilities": {"urn:ietf:params:jmap:calendars": {}}}
        },
        "primaryAccounts": {"urn:ietf:params:jmap:calendars": "primary"},
        "username": "user@example.test",
        "apiUrl": "https://example.test/jmap/api",
        "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
        "uploadUrl": "https://example.test/upload/{accountId}",
        "eventSourceUrl": "https://example.test/eventsource",
        "state": "session-1"
    }))
    .expect("session parses");
    let client = crate::client::Client::with_transport(
        SearchTransport,
        session,
        "https://example.test/.well-known/jmap",
    )
    .expect("client builds");
    CalendarRoute::primary(JmapProtoAccount::new(client, "primary"))
}

#[tokio::test]
async fn single_event_reads_correlate_identity_and_reject_unanswered_ids() {
    let account = search_account();
    let event = get_raw_event(
        &account,
        CalendarEventId::new("e2"),
        "e2",
        AccountOperation::EventGet,
    )
    .await
    .expect("second returned event");
    assert_eq!(event.0.id(), Some(CalendarEventId::new("e2")));
    for operation in [
        AccountOperation::EventGet,
        AccountOperation::EventUpdate,
        AccountOperation::EventRsvp,
    ] {
        let error = get_raw_event(
            &account,
            CalendarEventId::new("absent"),
            "absent",
            operation,
        )
        .await
        .expect_err("unrelated events do not answer this id");
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::PartialResponse,)
        );
        assert_eq!(
            error.scope(),
            Some(&bifrost_types::ErrorScope::Event {
                id: EventId(pq("absent")),
            })
        );
        assert_eq!(error.operation(), Some(operation));
    }
}

#[tokio::test]
async fn read_minted_event_versions_round_trip_through_writes() {
    let transport = ScriptedQueryTransport::new(vec![
        ScriptedPage {
            ids: vec!["one"],
            position: 0,
            total: 1,
            query_state: "query-only",
        };
        2
    ]);
    let range = EventRange::new(
        CalendarId("cal".into()),
        EventTime::from_observed("2026-06-01T00:00:00Z", None),
        EventTime::from_observed("2026-06-02T00:00:00Z", None),
        ViewerZone::utc(),
    );
    let events = [
        get(transport.account(), EventId("one".into()))
            .await
            .unwrap(),
        events_in_range(transport.account(), range)
            .await
            .unwrap()
            .items
            .remove(0),
        search(transport.account(), EventSearchRequest::new("one"))
            .await
            .unwrap()
            .items
            .remove(0),
    ];
    for event in events {
        let version = event
            .version
            .expect("CalendarEvent/get exposes its type state");
        assert_eq!(
            version
                .expected_jmap_state("primary", AccountOperation::EventUpdate)
                .unwrap(),
            "s1"
        );
        assert!(
            version
                .expected_jmap_state("primary", AccountOperation::ContactUpdate)
                .is_err()
        );
        update(
            transport.account(),
            native(&event.id),
            EventPatch {
                expected_version: Some(version.clone()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        delete_if_version(
            transport.account(),
            native(&event.id),
            Some(version.clone()),
        )
        .await
        .unwrap();
        rsvp_if_version(
            transport.account(),
            native(&event.id),
            RsvpStatus::Accepted,
            Some(version),
        )
        .await
        .unwrap();
    }
    for (_, args) in transport
        .calls()
        .iter()
        .filter(|(method, _)| method == "CalendarEvent/set")
    {
        assert_eq!(args["ifInState"], "s1", "use /get state, never queryState");
    }
}

/// BITES the unusable-id refusal for calendars, as for address books.
#[test]
fn a_calendar_without_a_usable_id_fails_the_listing() {
    for calendar in [
        json!({"name": "Payroll"}),
        json!({"id": "", "name": "Payroll"}),
    ] {
        let calendar: crate::calendar::Calendar =
            serde_json::from_value(calendar).expect("calendar");
        assert!(matches!(
            calendar_from_jmap(calendar),
            Err(crate::Error::MissingResponseField(_))
        ));
    }
}

/// BITES reply delivery. An answer to an invitation is sent to the organizer
/// (`sendSchedulingMessages: true`); a change back to `needs-action` sends
/// nothing, as draft-26 s5.9.2 defines no REPLY for it. Every RSVP write is
/// guarded by the state its participant was chosen from.
#[tokio::test]
async fn an_rsvp_is_sent_as_a_reply_unless_it_resets_to_needs_action() {
    // A status change on the organizer's copy would send a meeting update.
    for (status, origin, send) in [
        (RsvpStatus::Accepted, false, true),
        (RsvpStatus::NeedsAction, false, false),
        (RsvpStatus::Accepted, true, false),
    ] {
        let transport = ScriptedQueryTransport::new(Vec::new());
        let transport = if origin {
            transport.with_origin()
        } else {
            transport
        };
        rsvp(transport.account(), EventId("one".into()), status)
            .await
            .expect("rsvp");
        let sets: Vec<Value> = transport
            .calls()
            .into_iter()
            .filter(|(method, _)| method == "CalendarEvent/set")
            .map(|(_, args)| args)
            .collect();
        assert_eq!(sets.len(), 1);
        assert_eq!(sets[0]["sendSchedulingMessages"], json!(send), "{status:?}");
        assert_eq!(sets[0]["ifInState"], json!("s1"), "{status:?}");
    }
}

/// BITES the delegate wiring. On a colleague's calendar the participant is
/// chosen from that account's `ParticipantIdentity` addresses.
#[tokio::test]
async fn a_shared_calendar_rsvp_answers_for_the_owners_identity() {
    let transport = ScriptedQueryTransport::new(Vec::new());
    let shared = CalendarRoute::shared((*transport.account()).clone());
    rsvp(shared, EventId("one".into()), RsvpStatus::Declined)
        .await
        .expect("rsvp");
    let calls = transport.calls();
    assert_eq!(
        calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        [
            "CalendarEvent/get",
            "ParticipantIdentity/get",
            "CalendarEvent/set"
        ]
    );
    assert_eq!(
        calls[2].1["update"]["one"]["participants/p1/participationStatus"],
        json!("declined")
    );

    // The owner is absent from the invitation. Refuse before the write.
    let transport =
        ScriptedQueryTransport::new(Vec::new()).with_identity("mailto:boss@example.test");
    let shared = CalendarRoute::shared((*transport.account()).clone());
    let error = rsvp(shared, EventId("one".into()), RsvpStatus::Declined)
        .await
        .expect_err("no participant is the owner");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventRsvp)
    );
    assert!(
        transport
            .calls()
            .iter()
            .all(|(method, _)| method != "CalendarEvent/set")
    );
}

#[tokio::test]
async fn caller_event_state_is_enforced_without_replacing_it() {
    for state in [Some("old"), Some("s1"), None] {
        let transport = ScriptedQueryTransport::new(Vec::new());
        let expected = state.map(|state| {
            bifrost_types::ServerVersion::jmap_state(
                "primary",
                bifrost_types::ObjectType::CalendarEvent,
                state,
            )
        });
        let stale = state == Some("old");
        let result = update(
            transport.account(),
            EventId("one".into()),
            EventPatch {
                expected_version: expected.clone(),
                ..Default::default()
            },
        )
        .await;
        if stale {
            assert_eq!(
                *result.unwrap_err().kind(),
                bifrost_types::AccountErrorKind::ConcurrencyConflict
            );
        } else {
            result.unwrap();
        }
        let result =
            delete_if_version(transport.account(), EventId("one".into()), expected.clone()).await;
        if stale {
            assert_eq!(
                *result.unwrap_err().kind(),
                bifrost_types::AccountErrorKind::ConcurrencyConflict
            );
        } else {
            result.unwrap();
        }

        let result = rsvp_if_version(
            transport.account(),
            EventId("one".into()),
            RsvpStatus::Accepted,
            expected.clone(),
        )
        .await;
        if stale {
            assert_eq!(
                *result.unwrap_err().kind(),
                bifrost_types::AccountErrorKind::ConcurrencyConflict
            );
        } else {
            result.unwrap();
        }

        let guards: Vec<Option<String>> = transport
            .calls()
            .iter()
            .filter(|(method, _)| method == "CalendarEvent/set")
            .map(|(_, args)| {
                args.get("ifInState")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .collect();
        // Update and RSVP pin their snapshot. Delete sends the caller's
        // version directly, including a stale version for the server to reject.
        let caller = state.map(str::to_owned);
        let expected_guards = if stale {
            vec![caller]
        } else {
            vec![Some("s1".to_owned()), caller, Some("s1".to_owned())]
        };
        assert_eq!(guards, expected_guards, "caller state {state:?}");
    }
}

/// The scripted server answers `CalendarEvent/set` for "one" only, so a
/// write to "two" comes back omitted from every map. The omission does
/// not prove the write failed: update, RSVP and delete must report the
/// partial response (which reconciles or retries), never the terminal
/// `MissingField` a bare `IdNotFound` classified as.
#[tokio::test]
async fn an_omitted_event_set_answer_is_a_partial_response() {
    let partial = bifrost_types::AccountErrorKind::Protocol(
        bifrost_types::ProtocolErrorKind::PartialResponse,
    );
    for expected in [
        None,
        Some(bifrost_types::ServerVersion::jmap_state(
            "primary",
            bifrost_types::ObjectType::CalendarEvent,
            "s1",
        )),
    ] {
        let transport = ScriptedQueryTransport::new(Vec::new());
        let update = update(
            transport.account(),
            EventId("two".into()),
            EventPatch {
                expected_version: expected.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(update.kind(), &partial, "{update:?}");
        let rsvp = rsvp_if_version(
            transport.account(),
            EventId("two".into()),
            RsvpStatus::Accepted,
            expected.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(rsvp.kind(), &partial, "{rsvp:?}");
        let delete =
            delete_if_version(transport.account(), EventId("two".into()), expected.clone())
                .await
                .unwrap_err();
        assert_eq!(delete.kind(), &partial, "{delete:?}");
    }
    // The scripted set answers no create either: an omitted create may
    // have landed, so it reconciles rather than terminating.
    let transport = ScriptedQueryTransport::new(Vec::new());
    let create = create(
        transport.account(),
        create_with("2026-06-02T12:00:00Z", "2026-06-02T13:00:00Z"),
    )
    .await
    .unwrap_err();
    assert_eq!(create.kind(), &partial, "{create:?}");
    assert!(create.recovery().requires_reconciliation(), "{create:?}");
}

/// A create answered in the success map without a usable id is refused,
/// never handed back as `EventId("")`.
#[tokio::test]
async fn a_created_event_without_a_usable_id_is_an_unidentified_success() {
    let call = |created: Value| async move {
        let transport = ScriptedQueryTransport::new(Vec::new()).with_created(created);
        create(
            transport.account(),
            create_with("2026-06-02T12:00:00Z", "2026-06-02T13:00:00Z"),
        )
        .await
    };
    for entry in [json!({}), json!({"id": ""})] {
        let created = call(json!({"c0": entry}))
            .await
            .expect("an acknowledged create is a success");
        crate::sync::error::assert_unidentified_create(&created);
    }
    let created = call(json!({"c0": {"id": "event-1"}}))
        .await
        .expect("a usable created id");
    assert_eq!(created.id(), Some(&EventId(pq("event-1"))));
}

#[tokio::test]
async fn wrong_event_version_kind_is_refused_before_io() {
    let transport = ScriptedQueryTransport::new(Vec::new());
    for expected_version in [
        bifrost_types::ServerVersion::etag(
            bifrost_types::Protocol::Jmap,
            bifrost_types::ObjectType::CalendarEvent,
            "s1",
        ),
        bifrost_types::ServerVersion::jmap_state(
            "primary",
            bifrost_types::ObjectType::CalendarEvent,
            String::new(),
        ),
        bifrost_types::ServerVersion::jmap_state(
            "shared",
            bifrost_types::ObjectType::CalendarEvent,
            "s1",
        ),
        bifrost_types::ServerVersion::jmap_state(
            "primary",
            bifrost_types::ObjectType::Contact,
            "s1",
        ),
    ] {
        let error = update(
            transport.account(),
            EventId("one".into()),
            EventPatch {
                expected_version: Some(expected_version),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(
            *error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
    }
    assert!(transport.calls().is_empty());
}

/// BITES the server-side calendar condition. A requested calendar is an
/// `inCalendar` condition on the query, so the filtered walk matches nothing
/// here while the unfiltered one matches two. Dropping the condition from the
/// wire returns the account-wide hits. No total is reported either way: the
/// server counts series, and a series can project to several items.
#[tokio::test]
async fn a_calendar_filtered_search_sends_the_condition_and_reports_no_total() {
    let unfiltered = search(
        search_account(),
        EventSearchRequest {
            include_cancelled: true,
            ..EventSearchRequest::new("standup")
        },
    )
    .await
    .expect("search");
    assert_eq!(unfiltered.items.len(), 2);
    assert_eq!(unfiltered.estimated_total, None);

    let filtered = search(
        search_account(),
        EventSearchRequest {
            calendar_id: Some(CalendarId("wanted".to_string())),
            include_cancelled: true,
            ..EventSearchRequest::new("standup")
        },
    )
    .await
    .expect("search");
    assert!(filtered.items.is_empty());
    assert_eq!(filtered.estimated_total, None);
}

/// On a colleague's calendar the requested calendar arrives native and the
/// membership recheck compares native memberships; only the events handed
/// back carry the owner. Qualifying before the recheck would drop every hit.
#[tokio::test]
async fn a_shared_calendar_search_filters_natively_and_qualifies_its_results() {
    let shared = CalendarRoute::shared((*search_account()).clone());
    let page = search(
        shared,
        EventSearchRequest {
            calendar_id: Some(CalendarId("other".to_string())),
            include_cancelled: true,
            ..EventSearchRequest::new("standup")
        },
    )
    .await
    .expect("search");
    let qualified = |native: &str| format!("primary\u{1f}{native}");
    assert_eq!(
        page.items
            .iter()
            .map(|event| (event.id.0.clone(), event.calendar_id.0.clone()))
            .collect::<Vec<_>>(),
        [
            (qualified("e1"), qualified("other")),
            (qualified("e2"), qualified("other"))
        ]
    );
    assert_eq!(page.items[0].native_id, "e1");
}

/// The default search drops cancelled events client-side, and the
/// server total (which counts them) is suppressed: the consumer could not
/// reconcile it against the pages it receives.
#[tokio::test]
async fn a_default_search_drops_cancelled_events_and_reports_no_total() {
    let page = search(search_account(), EventSearchRequest::new("standup"))
        .await
        .expect("search");
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].native_id, "e1");
    assert_eq!(page.items[0].status, EventStatus::Confirmed);
    assert_eq!(page.estimated_total, None);
}

#[tokio::test]
async fn an_include_cancelled_search_keeps_cancelled_events() {
    let page = search(
        search_account(),
        EventSearchRequest {
            include_cancelled: true,
            ..EventSearchRequest::new("standup")
        },
    )
    .await
    .expect("search");
    assert_eq!(
        page.items
            .iter()
            .map(|event| event.native_id.as_str())
            .collect::<Vec<_>>(),
        ["e1", "e2"]
    );
    assert_eq!(page.items[1].status, EventStatus::Cancelled);
}

#[test]
fn jmap_event_status_absent_is_confirmed_and_unrecognized_is_unknown() {
    assert_eq!(event_status(None), EventStatus::Confirmed);
    assert_eq!(event_status(Some("tentative")), EventStatus::Tentative);
    assert_eq!(event_status(Some("x-weird")), EventStatus::Unknown);
}

fn create_payload(event: &EventCreate) -> CalendarEventCreate {
    jmap_create_from_event(event, AccountOperation::EventCreate).expect("create payload")
}

/// Builds the JMAP patch using only the context the `EventPatch` itself
/// carries, which is what `update` does when it does not need to read the
/// current event.
fn patch_with_patch_context(
    patch: &EventPatch,
    operation: AccountOperation,
) -> Result<CalendarEventPatch, AccountError> {
    jmap_patch_from_event_patch(patch, &event_context_from_patch(patch, None), operation)
}

fn event(start: &str, end: &str, expected_all_day: bool) -> CalendarEvent {
    assert_eq!(time(start).is_all_day(), expected_all_day);
    CalendarEvent {
        id: EventId("e1".to_string()),
        calendar_id: CalendarId("c1".to_string()),
        native_id: "e1".to_string(),
        uid: None,
        version: None,
        provenance: CalendarProvenance {
            provider: ProtocolKind::Jmap,
            native: "e1".to_string(),
            calendar_native: Some("c1".to_string()),
        },
        title: None,
        description: None,
        location: None,
        start: time(start),
        end: Some(time(end)).filter(|end| !end.value().is_empty()),
        status: EventStatus::Confirmed,
        availability: EventAvailability::Busy,
        visibility: EventVisibility::Default,
        self_response: RsvpStatus::Unknown,
        organizer: None,
        attendees: Vec::new(),
        reminders: Vec::new(),
        recurrence: EventRecurrence::default(),
        html_link: None,
        raw_ical: None,
    }
}

#[test]
fn duration_handles_all_day_dates() {
    // All-day ends are exclusive: a single all-day event is start D /
    // end D+1 (P1D); a three-day event is start D / end D+3 (P3D).
    let op = AccountOperation::EventCreate;
    let dur = |start: &str, end: &str, all_day: bool| {
        event_duration(&time(start), &time(end), all_day, op).expect("valid times")
    };
    assert_eq!(dur("2026-06-02", "2026-06-03", true), "P1D");
    assert_eq!(dur("2026-06-02", "2026-06-05", true), "P3D");
    assert_eq!(dur("2026-06-02", "2026-06-05", false), "P3D");
}

fn assert_malformed_field(error: &AccountError, expected: &str) {
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    ));
    let text = format!("{error:?}");
    assert!(
        text.contains(&format!("field: Some(\"{expected}\")")),
        "expected field {expected}: {text}"
    );
}

/// Fails if `event_duration` falls back to a zero-length duration for a
/// time it cannot parse.
#[test]
fn unparseable_bounds_are_malformed_naming_the_field() {
    let op = AccountOperation::EventCreate;
    let bad_end = event_duration(&time("2026-06-02T12:00:00Z"), &time("tomorrow"), false, op)
        .expect_err("garbage end");
    assert_malformed_field(&bad_end, "end");
    let bad_start = event_duration(
        &time("not-a-time"),
        &time("2026-06-02T12:00:00Z"),
        false,
        op,
    )
    .expect_err("garbage start");
    assert_malformed_field(&bad_start, "start");
    let bad_date = validate_start(Some(&time("2026-13-45")), true, op).expect_err("bad date");
    assert_malformed_field(&bad_date, "start");
}

/// Fails if an end before its start is clamped instead of refused.
#[test]
fn end_before_start_is_malformed() {
    let op = AccountOperation::EventCreate;
    for (start, end, all_day) in [
        ("2026-06-02T13:00:00Z", "2026-06-02T12:00:00Z", false),
        ("2026-06-02T13:00:00", "2026-06-02T12:00:00", false),
        ("2026-06-05", "2026-06-02", true),
    ] {
        let error =
            event_duration(&time(start), &time(end), all_day, op).expect_err("end before start");
        assert_malformed_field(&error, "end");
    }
}

/// Fails if a local date-time pair still collapses to `PT0S` (it did not
/// parse as an instant) or if mixed shapes are silently compared.
#[test]
fn local_and_offset_times_have_real_durations() {
    let op = AccountOperation::EventCreate;
    assert_eq!(
        event_duration(
            &time("2026-06-02T12:00:00"),
            &time("2026-06-02T13:30:00"),
            false,
            op
        )
        .expect("local"),
        "PT5400S"
    );
    assert_eq!(
        event_duration(
            &time("2026-06-02T12:00:00+02:00"),
            &time("2026-06-02T12:00:00Z"),
            false,
            op
        )
        .expect("offset"),
        "PT7200S"
    );
    let mixed = event_duration(
        &time("2026-06-02T12:00:00"),
        &time("2026-06-02T13:00:00Z"),
        false,
        op,
    )
    .expect_err("mixed shapes");
    assert_malformed_field(&mixed, "end");
}

/// Fails if create or patch send a request-bound value for an
/// unparseable time.
#[test]
fn create_and_patch_refuse_unparseable_times() {
    let error = jmap_create_from_event(
        &create_with("2026-06-02T12:00:00Z", "later"),
        AccountOperation::EventCreate,
    )
    .expect_err("bad end");
    assert_malformed_field(&error, "end");
    let error = jmap_create_from_event(
        &create_with("garbage", "2026-06-02T12:00:00Z"),
        AccountOperation::EventCreate,
    )
    .expect_err("bad start");
    assert_malformed_field(&error, "start");
    let error = patch_with_patch_context(
        &EventPatch {
            start: Some(time("2026-06-02T12:00:00Z")),
            end: Some(time("garbage")),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect_err("bad patch end");
    assert_malformed_field(&error, "end");
    let error = patch_with_patch_context(
        &EventPatch {
            start: Some(time("garbage")),
            end: Some(time("")),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect_err("bad patch start with blank end");
    assert_malformed_field(&error, "start");
}

#[test]
fn week_durations_preserve_timed_and_all_day_event_ends() {
    for (start, duration, all_day, expected) in [
        ("2026-06-02T12:00:00", "P1W", false, "2026-06-09T12:00:00"),
        ("2026-06-02T00:00:00", "P1W1D", true, "2026-06-10"),
        (
            "2026-06-02T12:00:00",
            "P1WT1H",
            false,
            "2026-06-09T13:00:00",
        ),
        (
            "2026-03-01T12:00:00",
            "P1W1DT1H",
            false,
            "2026-03-09T13:00:00",
        ),
    ] {
        let event = JmapCalendarEvent {
            properties: serde_json::from_value(json!({
                "id": "weekly",
                "start": start,
                "duration": duration,
                "timeZone": "America/New_York",
                "showWithoutTime": all_day
            }))
            .expect("event properties"),
        };
        let projected =
            event_from_jmap(event, AccountOperation::EventGet).expect("supported event");
        assert_eq!(projected.end.expect("event end").value(), expected);
    }
    assert_eq!(parse_duration_seconds("P2W"), Some(1_209_600));
    assert_eq!(parse_duration_seconds("P18446744073709551615W"), None);
    assert_eq!(parse_duration_seconds("PT1W"), None);
}

#[test]
fn end_from_duration_handles_timed_and_all_day_events() {
    assert_eq!(
        end_from_start_duration("2026-06-02T12:00:00Z", "PT90M", false, None).unwrap(),
        "2026-06-02T13:30:00+00:00"
    );
    // Exclusive end: start 2026-06-02 + P3D = 2026-06-05.
    assert_eq!(
        end_from_start_duration("2026-06-02", "P3D", true, None).unwrap(),
        "2026-06-05"
    );
}

#[test]
fn end_from_duration_rejects_invalid_start_but_preserves_absence() {
    for all_day in [false, true] {
        for start in ["not a time", " ", "2026-99-99", "2026-06-02T99:99:99"] {
            assert_eq!(end_from_start_duration(start, "PT90M", all_day, None), None);
        }
        assert_eq!(
            end_from_start_duration("", "PT90M", all_day, None),
            Some(String::new())
        );
    }
}

#[test]
fn jmap_local_datetime_reads_as_a_wall_clock_never_anchored_to_utc() {
    assert_eq!(
        shared_time_from_jmap("2026-06-02T12:00:00", false),
        "2026-06-02T12:00:00"
    );
    assert_eq!(shared_time_from_jmap("2026-06-02", true), "2026-06-02");
    for (zone, kind_is_zoned) in [(None, false), (Some("Europe/Oslo"), true)] {
        let mut properties =
            json!({ "id": "e", "start": "2026-06-02T09:00:00", "duration": "PT1H" });
        if let Some(zone) = zone {
            properties["timeZone"] = json!(zone);
        }
        let event = JmapCalendarEvent {
            properties: serde_json::from_value(properties).expect("event properties"),
        };
        let projected = event_from_jmap(event, AccountOperation::EventGet).expect("event");
        assert_eq!(projected.start.value(), "2026-06-02T09:00:00");
        assert_eq!(projected.start.instant(), None, "{zone:?}");
        assert_eq!(
            matches!(
                projected.start.kind(),
                bifrost_types::EventTimeKind::Zoned(..)
            ),
            kind_is_zoned
        );
        assert_eq!(
            matches!(
                projected.start.kind(),
                bifrost_types::EventTimeKind::Floating(_)
            ),
            !kind_is_zoned
        );
        assert_eq!(projected.end.expect("end").value(), "2026-06-02T10:00:00");
    }
}

#[test]
fn shared_rfc3339_writes_as_jmap_local_datetime() {
    assert_eq!(
        written_start("2026-06-02T12:00:00+02:00", Some("Europe/Oslo")).expect("writable"),
        ("2026-06-02T12:00:00".into(), Some("Europe/Oslo".into()))
    );
}

fn written_start(
    value: &str,
    zone: Option<&str>,
) -> Result<(String, Option<String>), AccountError> {
    let time = EventTime::from_observed(value.to_string(), zone.map(str::to_string));
    jmap_time_from_shared(&time, false, AccountOperation::EventCreate)
        .map(|(start, zone)| (start.to_string(), zone))
}

/// An explicit instant is written as its wall clock in the zone sent beside
/// it, so the server resolves the same instant whatever offset the value was
/// spelled in; with no zone it goes out in `Etc/UTC`, not floating; an
/// unknown zone keeps the value's own clock.
#[test]
fn an_offset_start_is_written_in_the_zone_sent_beside_it() {
    let own = |value: &str, zone: Option<&str>| written_start(value, zone).expect("writable");
    assert_eq!(
        own("2026-06-02T12:00:00+00:00", Some("Europe/Oslo")),
        ("2026-06-02T14:00:00".into(), Some("Europe/Oslo".into()))
    );
    assert_eq!(
        own("2026-06-02T12:00:00Z", Some("America/New_York")),
        (
            "2026-06-02T08:00:00".into(),
            Some("America/New_York".into())
        )
    );
    assert_eq!(
        own("2026-06-02T09:00:00+01:00", None),
        ("2026-06-02T08:00:00".into(), Some("Etc/UTC".into()))
    );
    assert_eq!(
        own("2026-06-02T09:00:00+01:00", Some("Not/AZone")),
        ("2026-06-02T09:00:00".into(), Some("Not/AZone".into()))
    );
    // A wall clock is written untouched with its own annotation.
    assert_eq!(
        own("2026-06-02T09:00:00", None),
        ("2026-06-02T09:00:00".into(), None)
    );
}

/// The second 02:30 of Oslo's 2026 fall-back cannot be written in Oslo:
/// JSCalendar resolves that wall clock to the first one, an hour earlier.
#[test]
fn an_offset_start_in_a_repeated_hour_is_refused() {
    let error = written_start("2026-10-25T02:30:00+01:00", Some("Europe/Oslo"))
        .expect_err("the second pass of the hour is unrepresentable");
    assert!(matches!(error.kind(), AccountErrorKind::Unsupported(_)));
    assert_eq!(
        written_start("2026-10-25T02:30:00+02:00", Some("Europe/Oslo")).expect("first pass"),
        ("2026-10-25T02:30:00".into(), Some("Europe/Oslo".into()))
    );
}

/// A zoneless offset start is written in `Etc/UTC`, so its UTC `UNTIL` is
/// converted in that clock and a floating `UNTIL` no longer matches it.
#[test]
fn a_zoneless_offset_start_takes_its_until_in_utc() {
    let start = time("2026-06-02T09:00:00+01:00");
    let rule =
        jmap_recurrence_rule_from_rrule("FREQ=DAILY;UNTIL=20260610T080000Z", Some(&start), false)
            .expect("utc until");
    assert_eq!(rule["until"], "2026-06-10T08:00:00");
    assert!(
        jmap_recurrence_rule_from_rrule("FREQ=DAILY;UNTIL=20260610T080000", Some(&start), false)
            .is_none()
    );
}

fn okey(value: &str) -> OccurrenceKey {
    value.parse().expect("occurrence key")
}

/// Supplied recurrence keys are on the clock of the start the caller spelled,
/// so a zoneless `09:00+01:00` start written as `08:00 Etc/UTC` has its
/// `09:00` exclusion written as the `08:00` key the UTC series generates; a
/// start in a named zone keeps its keys as they are.
#[test]
fn supplied_recurrence_keys_are_rekeyed_onto_the_written_clock() {
    let op = AccountOperation::EventCreate;
    let keyed = EventRecurrence {
        rrule: Some("FREQ=DAILY".into()),
        exdate: vec![okey("2026-06-03T09:00:00"), okey("2026-06-05")],
        ..EventRecurrence::default()
    };
    let moved = time("2026-06-02T09:00:00+01:00");
    let overrides = recurrence_overrides_from_shared(&keyed, Some(&moved), op).expect("rekeys");
    assert_eq!(
        Value::Object(overrides),
        json!({
            "2026-06-03T08:00:00": { "excluded": true },
            "2026-06-05T00:00:00": { "excluded": true },
        })
    );
    let named = EventTime::from_observed(
        "2026-06-02T09:00:00+00:00".to_string(),
        Some("Europe/Oslo".to_string()),
    );
    let overrides = recurrence_overrides_from_shared(&keyed, Some(&named), op).expect("as is");
    assert!(overrides.contains_key("2026-06-03T09:00:00"));
    // A period has no override form, and one key cannot be both added and
    // excluded.
    let period = EventRecurrence {
        rdate: vec![bifrost_types::calendar::RecurrenceDate::Period(
            bifrost_types::calendar::Period {
                start: "2026-06-03T09:00:00".parse().unwrap(),
                end: bifrost_types::calendar::PeriodEnd::At("2026-06-03T10:00:00".parse().unwrap()),
            },
        )],
        ..EventRecurrence::default()
    };
    assert!(matches!(
        recurrence_overrides_from_shared(&period, Some(&named), op)
            .unwrap_err()
            .kind(),
        AccountErrorKind::Unsupported(_)
    ));
    let both = EventRecurrence {
        rdate: vec![okey("2026-06-03T09:00:00").into()],
        exdate: vec![okey("2026-06-03T09:00:00"), okey("2026-06-03T09:00:00")],
        ..EventRecurrence::default()
    };
    assert!(recurrence_overrides_from_shared(&both, Some(&named), op).is_err());
    let twice = EventRecurrence {
        exdate: vec![okey("2026-06-03T09:00:00"), okey("2026-06-03T09:00:00")],
        ..EventRecurrence::default()
    };
    assert_eq!(
        recurrence_overrides_from_shared(&twice, Some(&named), op)
            .expect("coalesced")
            .len(),
        1
    );
}

/// The series-move gate as `update` runs it: on the encoded patch of a
/// start (and optionally restated recurrence) against the stored event.
fn rekey_gate(
    start: &EventTime,
    supplied: Option<&EventRecurrence>,
    stored: &JmapCalendarEvent,
) -> Result<CalendarEventPatch, AccountError> {
    let op = AccountOperation::EventUpdate;
    let patch = EventPatch {
        start: Some(start.clone()),
        // An empty end keeps the stored duration (the time patch rule).
        end: Some(EventTime::from_observed(String::new(), None)),
        recurrence: supplied.map(|recurrence| {
            if recurrence.is_schedule_empty() {
                RecurrenceEdit::Clear
            } else {
                RecurrenceEdit::Set(recurrence.clone())
            }
        }),
        ..EventPatch::default()
    };
    let encoded =
        jmap_patch_from_event_patch(&patch, &event_context_from_patch(&patch, Some(stored)), op)?;
    refuse_rekeyed_overrides(
        &encoded,
        patch.start.as_ref(),
        patch.recurrence_write(),
        stored,
        op,
    )?;
    Ok(encoded)
}

fn stored_event(value: Value) -> JmapCalendarEvent {
    serde_json::from_value(value).expect("stored event")
}

/// Keys the write leaves STORED are on the stored clock, and nothing says
/// which clock the caller means them on once the written start moves, so
/// that write is refused; a start written on the stored pair passes.
#[test]
fn a_moved_start_clock_over_stored_recurrence_keys_is_refused() {
    let moved = time("2026-06-02T09:00:00+01:00");
    let stored = stored_event(json!({
        "id": "e1",
        "start": "2026-06-02T09:00:00",
        "timeZone": "Europe/Paris",
        "recurrenceOverrides": { "2026-06-03T09:00:00": { "excluded": true } }
    }));
    let error = rekey_gate(&moved, None, &stored).expect_err("stored keys would be orphaned");
    assert!(matches!(error.kind(), AccountErrorKind::Unsupported(_)));
    let excluded = stored_event(json!({
        "id": "e1",
        "start": "2026-06-02T09:00:00",
        "excludedDates": { "2026-06-03T09:00:00": true }
    }));
    let error =
        rekey_gate(&moved, None, &excluded).expect_err("stored excluded dates would be orphaned");
    assert!(matches!(error.kind(), AccountErrorKind::Unsupported(_)));
    // Already stored on the clock the start is written on: the keys match.
    let in_utc = stored_event(json!({
        "id": "e1",
        "start": "2026-06-02T08:00:00",
        "timeZone": "Etc/UTC",
        "excludedDates": { "2026-06-03T08:00:00": true }
    }));
    rekey_gate(&moved, None, &in_utc).expect("same stored clock");
}

/// A start that names the series zone is on that zone's clock however its
/// instant is spelled, so a write landing on the stored pair passes with its
/// kept keys and `until`, and one that lands an hour later is a move.
#[test]
fn a_named_zone_start_spelled_in_another_offset_keeps_its_clock() {
    let stored = stored_event(json!({
        "id": "e1",
        "start": "2026-06-01T08:00:00",
        "timeZone": "Etc/UTC",
        "recurrenceRules": [{
            "@type": "RecurrenceRule",
            "frequency": "daily",
            "until": "2026-07-01T08:00:00"
        }],
        "excludedDates": { "2026-06-03T08:00:00": true }
    }));
    for spelled in ["2026-06-01T09:00:00+01:00", "2026-06-01T08:00:00+00:00"] {
        let start = EventTime::from_observed(spelled.to_string(), Some("Etc/UTC".to_string()));
        rekey_gate(&start, None, &stored)
            .unwrap_or_else(|error| panic!("{spelled} keeps the series clock: {error}"));
    }
    let later = EventTime::from_observed(
        "2026-06-01T10:00:00+01:00".to_string(),
        Some("Etc/UTC".to_string()),
    );
    assert!(rekey_gate(&later, None, &stored).is_err(), "08:00 to 09:00");
    // The same instant with no zone is written in UTC from a +01:00 clock,
    // which leaves the caller's meaning for the kept keys unstated.
    let zoneless = time("2026-06-01T10:00:00+01:00");
    assert!(rekey_gate(&zoneless, None, &stored).is_err());
}

/// A series moved within its zone or into another one keeps stored keys and
/// an `until` that no longer name its meetings, so the move is refused until
/// the caller restates the recurrence, whose keys are then written on the new
/// clock. A stored exclusion rule outlives the restatement and still refuses.
#[test]
fn a_named_zone_series_move_over_kept_keys_is_refused() {
    let paris =
        |wall: &str| EventTime::from_observed(wall.to_string(), Some("Europe/Paris".to_string()));
    let stored = |extra: Value| {
        let mut event = json!({
            "id": "e1",
            "start": "2026-06-01T09:00:00",
            "timeZone": "Europe/Paris",
            "recurrenceRules": [{ "@type": "RecurrenceRule", "frequency": "daily" }],
        });
        for (key, value) in extra.as_object().expect("object") {
            event[key] = value.clone();
        }
        stored_event(event)
    };
    let excluded = stored(json!({ "excludedDates": { "2026-06-03T09:00:00": true } }));
    let until = stored(json!({
        "recurrenceRules": [{
            "@type": "RecurrenceRule",
            "frequency": "daily",
            "until": "2026-06-30T09:00:00"
        }]
    }));
    let added = stored(json!({ "recurrenceOverrides": { "2026-06-04T15:00:00": {} } }));
    let new_york = EventTime::from_observed(
        "2026-06-01T10:00:00".to_string(),
        Some("America/New_York".to_string()),
    );
    for event in [&excluded, &until, &added] {
        for moved in [
            paris("2026-06-01T10:00:00"),
            new_york.clone(),
            paris("2026-06-02T09:00:00"),
        ] {
            let error = rekey_gate(&moved, None, event)
                .expect_err("kept recurrence data would name other meetings");
            assert!(matches!(error.kind(), AccountErrorKind::Unsupported(_)));
        }
        // An echo of the stored start, and a series with nothing kept, pass.
        rekey_gate(&paris("2026-06-01T09:00:00"), None, event).expect("unmoved");
    }
    rekey_gate(&paris("2026-06-01T10:00:00"), None, &stored(json!({}))).expect("nothing kept");

    let restated = EventRecurrence {
        rrule: Some("FREQ=DAILY".into()),
        exdate: vec![okey("2026-06-03T10:00:00")],
        ..EventRecurrence::default()
    };
    let encoded = rekey_gate(&paris("2026-06-01T10:00:00"), Some(&restated), &excluded)
        .expect("a restated recurrence passes");
    let written = serde_json::to_value(&encoded).expect("patch");
    assert_eq!(
        written["recurrenceOverrides"],
        json!({ "2026-06-03T10:00:00": { "excluded": true } }),
        "{written}"
    );
    let ruled = stored(json!({
        "excludedRecurrenceRules": [{ "@type": "RecurrenceRule", "frequency": "weekly" }]
    }));
    assert!(rekey_gate(&paris("2026-06-01T10:00:00"), Some(&restated), &ruled).is_err());
}

#[test]
fn malformed_excluded_rules_fail_hydration_and_clock_moves() {
    let start =
        |wall: &str| EventTime::from_observed(wall.to_string(), Some("Europe/Paris".into()));
    let restated = EventRecurrence {
        rrule: Some("FREQ=DAILY".into()),
        ..Default::default()
    };
    for (rules, supported) in [
        (Value::Null, true),
        (json!([]), true),
        (json!({}), false),
        (json!(false), false),
        (json!("weekly"), false),
    ] {
        let event = jmap_event(json!({
            "id": "e1",
            "start": "2026-06-01T09:00:00",
            "timeZone": "Europe/Paris",
            "duration": "PT1H",
            "recurrenceRule": { "frequency": "daily" },
            "excludedRecurrenceRules": rules,
        }));
        let read = series_from_jmap(event.clone(), AccountOperation::EventGet);
        if supported {
            assert!(read.is_ok(), "{rules}");
        } else {
            let error = read.expect_err("unprojectable exclusions");
            assert_eq!(
                *error.kind(),
                AccountErrorKind::Unsupported(AccountOperation::EventGet),
            );
        }
        for recurrence in [None, Some(&restated)] {
            let moved = rekey_gate(&start("2026-06-01T10:00:00"), recurrence, &event);
            assert_eq!(moved.is_ok(), supported, "{rules}");
            assert!(rekey_gate(&start("2026-06-01T09:00:00"), recurrence, &event).is_ok());
        }
    }
}

#[tokio::test]
async fn malformed_excluded_dates_are_incomplete_and_block_schedule_writes() {
    for (dates, malformed) in [
        (Value::Null, false),
        (json!({}), false),
        (json!([]), true),
        (json!(false), true),
    ] {
        let properties = json!({
            "start": "2026-06-01T09:00:00",
            "duration": "PT1H",
            "recurrenceRule": {"frequency": "daily"},
            "excludedDates": dates,
        });
        let mut event = properties.clone();
        event["id"] = json!("one");
        let series = series_from_jmap(jmap_event(event), AccountOperation::EventGet)
            .expect("readable master");
        assert_eq!(series.master.recurrence.incomplete, malformed, "{dates}");
        if !malformed {
            continue;
        }
        let mut transport = ScriptedQueryTransport::new(Vec::new()).with_origin();
        transport.event_properties = serde_json::from_value(properties).expect("properties");
        for patch in [
            EventPatch {
                start: Some(time("2026-06-01T10:00:00")),
                end: Some(time("2026-06-01T11:00:00")),
                ..Default::default()
            },
            EventPatch {
                recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                    rrule: Some("FREQ=WEEKLY".into()),
                    ..Default::default()
                })),
                ..Default::default()
            },
            EventPatch {
                recurrence: Some(RecurrenceEdit::Clear),
                ..Default::default()
            },
        ] {
            let error = update(transport.account(), EventId("one".into()), patch)
                .await
                .expect_err("unsafe schedule write");
            assert_eq!(
                *error.kind(),
                AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
            );
        }
        assert_eq!(
            transport
                .calls()
                .iter()
                .map(|(method, _)| method.as_str())
                .collect::<Vec<_>>(),
            ["CalendarEvent/get"; 3]
        );
    }
}

#[test]
fn zoneless_series_uses_fixed_zone_only_when_utc_changes_its_rule() {
    let monday = time("2026-06-01T00:30:00+01:00");
    let rule = |rrule: &str| EventRecurrence {
        rrule: Some(rrule.into()),
        ..EventRecurrence::default()
    };
    let op = AccountOperation::EventCreate;
    let mut event = EventCreate {
        calendar_id: CalendarId("cal".into()),
        title: None,
        description: None,
        location: None,
        start: monday.clone(),
        end: time("2026-05-31T20:30:00-04:00"),
        status: EventStatus::Confirmed,
        availability: EventAvailability::Busy,
        visibility: EventVisibility::Default,
        organizer: None,
        attendees: Vec::new(),
        recurrence: EventRecurrence {
            exdate: vec![okey("2026-06-08T00:30:00")],
            ..rule("FREQ=WEEKLY;BYDAY=MO;UNTIL=20260628T233000Z")
        },
    };
    let fixed = jmap_create_from_event(&event, op).expect("fixed-offset recurrence");
    assert_eq!(fixed.properties["start"], "2026-06-01T00:30:00");
    assert_eq!(fixed.properties["timeZone"], "Etc/GMT-1");
    assert_eq!(fixed.properties["duration"], "PT3600S");
    assert_eq!(
        fixed.properties["recurrenceRule"]["until"],
        "2026-06-29T00:30:00"
    );
    assert_eq!(
        fixed.properties["recurrenceOverrides"]["2026-06-08T00:30:00"]["excluded"],
        true
    );

    let mut raw = fixed.properties.clone();
    raw.insert("id".into(), json!("e1"));
    let fixed_read = stored_event(Value::Object(raw));
    let master = series_from_jmap(fixed_read.clone(), op)
        .expect("read back")
        .master;
    assert_eq!(master.start.timezone(), Some("Etc/GMT-1"));
    assert_eq!(master.start.resolved_instant(), monday.instant());
    assert_eq!(
        master.end.as_ref().and_then(EventTime::resolved_instant),
        event.end.instant()
    );
    assert_eq!(master.recurrence.exdate, event.recurrence.exdate);
    let saved =
        rekey_gate(&monday, None, &fixed_read).expect("offset echo with kept keys and cutoff");
    assert!(!saved.properties.contains_key("start"));
    assert!(!saved.properties.contains_key("timeZone"));
    let clear = rekey_gate(&monday, Some(&EventRecurrence::default()), &fixed_read)
        .expect("clear recurrence by offset echo");
    assert_eq!(clear.properties["recurrenceRule"], Value::Null);
    assert!(!clear.properties.contains_key("timeZone"));
    let replaced = rekey_gate(
        &monday,
        Some(&rule("FREQ=DAILY;UNTIL=20260628T233000Z")),
        &fixed_read,
    )
    .expect("replace recurrence by offset echo");
    assert_eq!(
        replaced.properties["recurrenceRule"]["until"],
        "2026-06-29T00:30:00"
    );
    assert!(!replaced.properties.contains_key("timeZone"));
    assert!(rekey_gate(&time("2026-06-01T00:45:00+01:00"), None, &fixed_read).is_err());

    event.end = time("2026-06-01T01:30:00");
    assert!(
        jmap_create_from_event(&event, op).is_err(),
        "end has no zone of its own"
    );
    event.end = time("2026-06-01T00:30:00Z");
    let update = rekey_gate(
        &monday,
        Some(&event.recurrence),
        &stored_event(json!({
            "id": "e1", "start": "2026-06-01T09:00:00", "timeZone": "Etc/UTC",
        })),
    )
    .expect("update switches to the fixed clock");
    for property in ["start", "timeZone", "recurrenceRule", "recurrenceOverrides"] {
        assert_eq!(
            update.properties[property], fixed.properties[property],
            "{property}"
        );
    }

    event.start = time("2026-06-01T00:30:00+01:30");
    let error = jmap_create_from_event(&event, op).expect_err("fractional start still refused");
    assert!(matches!(error.kind(), AccountErrorKind::Unsupported(_)));

    event.start = monday.clone();
    event.recurrence.rrule = Some("FREQ=WEEKLY;COUNT=3".into());
    let utc = jmap_create_from_event(&event, op).expect("equivalent UTC wire clock");
    assert_eq!(utc.properties["start"], "2026-05-31T23:30:00");
    assert_eq!(utc.properties["timeZone"], "Etc/UTC");
    assert_eq!(
        utc.properties["recurrenceOverrides"]["2026-06-07T23:30:00"]["excluded"],
        true
    );
    let sunday_rule = EventRecurrence {
        exdate: vec![okey("2026-06-07T23:30:00")],
        ..rule("FREQ=WEEKLY;BYDAY=SU")
    };
    let utc_echo = rekey_gate(
        &monday,
        Some(&sunday_rule),
        &stored_event(json!({
            "id": "e1", "start": "2026-05-31T23:30:00", "timeZone": "Etc/UTC",
            "recurrenceRules": [{ "@type": "RecurrenceRule", "frequency": "weekly",
                "byDay": [{ "@type": "NDay", "day": "su" }] }],
        })),
    )
    .expect("UTC echo stays on Sunday when the recurrence is restated");
    assert_eq!(utc_echo.properties["start"], "2026-05-31T23:30:00");
    assert_eq!(utc_echo.properties["timeZone"], "Etc/UTC");
    assert_eq!(
        utc_echo.properties["recurrenceRules"][0]["byDay"][0]["day"],
        "su"
    );
    assert_eq!(
        utc_echo.properties["recurrenceOverrides"]["2026-06-07T23:30:00"]["excluded"],
        true
    );

    let stored = |rule: Value| -> JmapCalendarEvent {
        serde_json::from_value(json!({
            "id": "e1",
            "start": "2026-06-01T00:30:00",
            "timeZone": "Europe/Paris",
            "recurrenceRules": [rule],
        }))
        .expect("stored event")
    };
    let by_monday = stored(
        json!({ "@type": "RecurrenceRule", "frequency": "weekly", "byDay": [{ "@type": "NDay", "day": "mo" }] }),
    );
    let kept = rekey_gate(&monday, None, &by_monday).expect("kept rule gets a fixed clock");
    assert_eq!(kept.properties["timeZone"], "Etc/GMT-1");
    let undecodable =
        stored(json!({ "@type": "RecurrenceRule", "frequency": "weekly", "byDay": false }));
    assert!(rekey_gate(&monday, None, &undecodable).is_err());
    rekey_gate(&monday, Some(&rule("FREQ=WEEKLY")), &by_monday)
        .expect("a restated rule is checked as supplied");
    let plain = stored(json!({ "@type": "RecurrenceRule", "frequency": "weekly" }));
    rekey_gate(&monday, None, &plain).expect("proven alike");
    let until = stored(
        json!({ "@type": "RecurrenceRule", "frequency": "weekly", "until": "2026-07-01T00:00:00" }),
    );
    assert!(rekey_gate(&monday, None, &until).is_err());
    // An exclusion rule outlives a restated recurrence, so it is refused even
    // then.
    let excluding = stored_event(json!({
        "id": "e1",
        "start": "2026-06-01T00:30:00",
        "timeZone": "Europe/Paris",
        "recurrenceRules": [{ "@type": "RecurrenceRule", "frequency": "daily" }],
        "excludedRecurrenceRules": [{ "@type": "RecurrenceRule", "frequency": "weekly" }],
    }));
    assert!(rekey_gate(&monday, Some(&rule("FREQ=DAILY")), &excluding).is_err());
}

/// No unparsed text reaches the wire as a `start`: an empty or
/// unparseable time is refused as `Request(Malformed)` naming `start`,
/// whichever caller reached the writer. Restoring the raw fallback
/// returns the input string instead.
#[test]
fn an_unparseable_start_is_refused_not_written_raw() {
    for value in ["", "next tuesday", "2026-13-40"] {
        for is_all_day in [false, true] {
            let error =
                jmap_time_from_shared(&time(value), is_all_day, AccountOperation::EventUpdate)
                    .expect_err("an unparseable start is refused");
            assert_malformed_field(&error, "start");
            assert_eq!(error.operation(), Some(AccountOperation::EventUpdate));
        }
    }
}

fn utc_window(start: &str, end: &str) -> RangeWindow {
    viewer_window(start, end, ViewerZone::utc())
}

fn viewer_window(start: &str, end: &str, zone: ViewerZone) -> RangeWindow {
    EventRange::new(CalendarId("cal".to_string()), time(start), time(end), zone)
        .window()
        .expect("plannable window")
}

fn filter_labels(window: &RangeWindow) -> (String, String) {
    let value =
        serde_json::to_value(range_filter(&CalendarId("cal".to_string()), window).expect("filter"))
            .expect("filter json");
    (
        value["conditions"][1]["after"].as_str().unwrap().to_owned(),
        value["conditions"][2]["before"]
            .as_str()
            .unwrap()
            .to_owned(),
    )
}

/// Filter labels are on the viewer's clock: an Oslo viewer's June 2 is
/// Oslo's midnights, an offset bound is its instant's Oslo wall clock, and
/// the lower label sits one second below the start for the strict `after`.
#[test]
fn range_filter_labels_are_on_the_viewers_clock() {
    let oslo = ViewerZone::new("Europe/Oslo").unwrap();
    assert_eq!(
        filter_labels(&viewer_window("2026-06-02", "2026-06-03", oslo.clone())),
        (
            "2026-06-01T23:59:59".to_owned(),
            "2026-06-03T00:00:00".to_owned()
        )
    );
    let offset = EventRange::new(
        CalendarId("cal".to_string()),
        EventTime::from_observed("2026-06-02T12:00:00+02:00", Some("Europe/Oslo".into())),
        time("2026-06-02T13:00:00+02:00"),
        oslo,
    )
    .window()
    .unwrap();
    assert_eq!(
        filter_labels(&offset),
        (
            "2026-06-02T11:59:59".to_owned(),
            "2026-06-02T13:00:00".to_owned()
        )
    );
}

/// The query names the viewer's zone, so the server reads floating events
/// and the filter labels on the viewer's clock rather than Etc/UTC.
#[tokio::test]
async fn a_range_query_names_the_viewers_time_zone() {
    let transport = ScriptedQueryTransport::new(vec![ScriptedPage {
        ids: vec![],
        position: 0,
        total: 0,
        query_state: "q",
    }]);
    let range = EventRange::new(
        CalendarId("cal".into()),
        time("2026-06-02"),
        time("2026-06-03"),
        ViewerZone::new("Europe/Oslo").unwrap(),
    );
    events_in_range(transport.account(), range)
        .await
        .expect("range");
    let query = &transport.queries()[0];
    assert_eq!(query["timeZone"], "Europe/Oslo", "{query}");
    assert_eq!(
        query["filter"]["conditions"][1]["after"],
        "2026-06-01T23:59:59"
    );
}

/// An empty or unparseable bound is refused before any request, naming the
/// bound, instead of being sent raw; so is a zoned bound nobody resolves.
#[test]
fn range_bounds_are_planned_or_refused() {
    for value in ["", "soon", "2026-06-02T25:00:00"] {
        let error = EventRange::new(
            CalendarId("cal".to_string()),
            time("2026-06-02T00:00:00Z"),
            time(value),
            ViewerZone::utc(),
        )
        .window()
        .map_err(range_window_error)
        .expect_err("an unparseable bound is refused");
        assert_malformed_field(&error, "end");
        assert_eq!(error.operation(), Some(AccountOperation::EventsInRange));
    }
    let error = EventRange::new(
        CalendarId("cal".to_string()),
        EventTime::from_observed("2026-06-02T00:00:00", Some("Not/AZone".into())),
        time("2026-06-03T00:00:00Z"),
        ViewerZone::utc(),
    )
    .window()
    .map_err(range_window_error)
    .expect_err("an unresolved zone is refused");
    assert_malformed_field(&error, "start");
}

#[test]
fn range_filter_uses_overlap_not_lexicographic_start() {
    let event = event("2026-06-01T23:00:00Z", "2026-06-02T01:00:00Z", false);
    assert!(utc_window("2026-06-02T00:00:00Z", "2026-06-02T23:59:59Z").admits(&event));
}

#[test]
fn range_filter_includes_all_day_on_window_start() {
    // Single all-day event on 2026-06-02 under the exclusive contract:
    // start 2026-06-02, end 2026-06-03.
    let on_the_day = event("2026-06-02", "2026-06-03", true);
    // The day before is what the one-second widening lets in; the guard
    // drops it by its label.
    let before = event("2026-06-01", "2026-06-02", true);
    assert!(utc_window("2026-06-02T00:00:00Z", "2026-06-03T00:00:00Z").admits(&on_the_day));
    assert!(!utc_window("2026-06-02T00:00:00Z", "2026-06-03T00:00:00Z").admits(&before));
}

#[test]
fn range_filter_excludes_events_touching_only_an_exclusive_boundary() {
    let before = event("2026-06-01T23:00:00Z", "2026-06-02T00:00:00Z", false);
    let after = event("2026-06-03T00:00:00Z", "2026-06-03T01:00:00Z", false);
    let window = utc_window("2026-06-02T00:00:00Z", "2026-06-03T00:00:00Z");
    assert!(!window.admits(&before));
    assert!(!window.admits(&after));
}

#[test]
fn range_query_filter_includes_calendar_and_time_bounds() {
    let value = serde_json::to_value(
        range_filter(
            &CalendarId("cal".to_string()),
            &utc_window("2026-06-02T00:00:00Z", "2026-06-03T00:00:00Z"),
        )
        .expect("parseable bounds"),
    )
    .expect("filter json");

    assert_eq!(value["operator"].as_str(), Some("AND"));
    assert_eq!(value["conditions"][0]["inCalendar"].as_str(), Some("cal"));
    assert_eq!(
        value["conditions"][1]["after"].as_str(),
        Some("2026-06-01T23:59:59")
    );
    assert_eq!(
        value["conditions"][2]["before"].as_str(),
        Some("2026-06-03T00:00:00")
    );
}

fn event_ids(values: &[&str]) -> Vec<CalendarEventId> {
    values.iter().map(|id| CalendarEventId::new(*id)).collect()
}

fn cursor(anchor: &str, query_state: &str) -> crate::sync::page_cursor::PageCursor {
    crate::sync::page_cursor::PageCursor {
        anchor: anchor.to_string(),
        query_state: query_state.to_string(),
    }
}

/// Build a page cursor the way a real page would have minted it, so no
/// test hand-writes the encoding. It belongs to `walk_range`'s walk.
fn page_cursor(anchor: &str, query_state: &str) -> bifrost_types::PageCursor {
    crate::sync::page_cursor::bind_account(
        CalendarPages::next_cursor(
            None,
            0,
            &event_ids(&[anchor]),
            Some(1_000),
            query_state,
            &walked_range_criteria(),
            AccountOperation::EventsInRange,
        )
        .expect("valid envelope"),
        "primary",
    )
    .expect("cursor")
}

/// The first page positions at zero; a continuation carries the anchor
/// and NO position, so an event destroyed behind the cursor cannot shift
/// the window.
#[test]
fn a_continuation_page_queries_by_anchor_not_position() {
    let first = serde_json::to_value(CalendarPages::anchor_query(
        crate::calendar_event::CalendarEventQuery::new().limit(2),
        None,
    ))
    .expect("query serializes");
    assert_eq!(first.get("position"), Some(&json!(0)));
    assert_eq!(first.get("anchor"), None);

    let next = serde_json::to_value(CalendarPages::anchor_query(
        crate::calendar_event::CalendarEventQuery::new().limit(2),
        Some(&cursor("e2", "q1")),
    ))
    .expect("query serializes");
    assert_eq!(next.get("anchor"), Some(&json!("e2")));
    assert_eq!(next.get("anchorOffset"), Some(&json!(1)));
    assert_eq!(next.get("position"), None);
}

/// One scripted `CalendarEvent/query` answer: the ids it serves, the
/// position it claims to have served from, the server-side total, and
/// the `queryState` that result order belongs to.
#[derive(Clone)]
struct ScriptedPage {
    ids: Vec<&'static str>,
    position: u64,
    total: usize,
    query_state: &'static str,
}

/// A `CalendarEvent/query` server that answers from a script, one entry
/// per query, and records every method call it received.
///
/// A script rather than a simulated list because the interesting cases
/// are not "what would a correct server serve" - they are the answers a
/// server gives when its result ORDER moved between two pages, which is
/// precisely the situation no single list can represent.
#[derive(Clone)]
struct ScriptedQueryTransport {
    pages: std::sync::Arc<std::sync::Mutex<std::collections::VecDeque<ScriptedPage>>>,
    calls: std::sync::Arc<std::sync::Mutex<Vec<(String, Value)>>>,
    /// The `created` map a `CalendarEvent/set` answers with; `None`
    /// leaves every create unanswered.
    created: Option<Value>,
    /// The one `calendarAddress` `ParticipantIdentity/get` lists.
    identity: &'static str,
    /// The `isOrigin` every hydrated event carries.
    is_origin: bool,
    /// The `recurrenceOverrides` every hydrated event carries, if any.
    overrides: Option<Value>,
    event_properties: Map<String, Value>,
}

impl ScriptedQueryTransport {
    fn new(pages: Vec<ScriptedPage>) -> Self {
        Self {
            pages: std::sync::Arc::new(std::sync::Mutex::new(pages.into())),
            calls: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            created: None,
            identity: "MAILTO:attendee@EXAMPLE.test",
            is_origin: false,
            overrides: None,
            event_properties: Map::new(),
        }
    }

    fn with_overrides(mut self, overrides: Value) -> Self {
        self.overrides = Some(overrides);
        self
    }

    fn with_origin(mut self) -> Self {
        self.is_origin = true;
        self
    }

    fn with_created(mut self, created: Value) -> Self {
        self.created = Some(created);
        self
    }

    fn with_identity(mut self, identity: &'static str) -> Self {
        self.identity = identity;
        self
    }

    fn calls(&self) -> Vec<(String, Value)> {
        self.calls.lock().expect("calls").clone()
    }

    fn queries(&self) -> Vec<Value> {
        self.calls()
            .into_iter()
            .filter(|(name, _)| name == "CalendarEvent/query")
            .map(|(_, args)| args)
            .collect()
    }

    fn account(&self) -> CalendarRoute {
        let client = crate::client::Client::with_transport(
            self.clone(),
            calendar_session(),
            "https://example.test/.well-known/jmap",
        )
        .expect("client builds");
        CalendarRoute::primary(JmapProtoAccount::new(client, "primary"))
    }
}

// A double's `expect` asserts what the client sent; it is not an error path.
#[allow(clippy::unwrap_in_result)]
impl crate::test_wire::ServerDouble for ScriptedQueryTransport {
    fn api_request(
        &self,
        _url: &str,
        body: Vec<u8>,
    ) -> Result<bytes::Bytes, crate::test_wire::Refused> {
        let request: Value = serde_json::from_slice(&body).expect("request json");
        let call = request["methodCalls"][0].clone();
        let name = call[0].as_str().expect("method name").to_string();
        let call_id = call[2].as_str().expect("call id").to_string();
        self.calls
            .lock()
            .expect("calls")
            .push((name.clone(), call[1].clone()));
        let arguments = match name.as_str() {
            "CalendarEvent/query" => {
                let page = self
                    .pages
                    .lock()
                    .expect("pages")
                    .pop_front()
                    .expect("script has a page for this query");
                json!({
                    "accountId": "primary",
                    "queryState": page.query_state,
                    "canCalculateChanges": false,
                    "position": page.position,
                    "total": page.total,
                    "ids": page.ids
                })
            }
            "CalendarEvent/get" => {
                let list: Vec<Value> = call[1]["ids"]
                    .as_array()
                    .expect("ids")
                    .iter()
                    .map(|id| {
                        let mut event = json!({
                            "id": id,
                            "calendarIds": {"cal": true},
                            "isOrigin": self.is_origin,
                            "start": "2026-06-01T09:00:00",
                            "duration": "PT1H",
                            "participants": {"p1": {
                                "email": "attendee@example.test",
                                "calendarAddress": "mailto:attendee@example.test",
                                "roles": {"attendee": true},
                                "participationStatus": "needs-action"
                            }}
                        });
                        if let Some(overrides) = &self.overrides {
                            event["recurrenceOverrides"] = overrides.clone();
                        }
                        event
                            .as_object_mut()
                            .expect("event object")
                            .extend(self.event_properties.clone());
                        event
                    })
                    .collect();
                json!({
                    "accountId": "primary",
                    "state": "s1",
                    "list": list,
                    "notFound": []
                })
            }
            "CalendarEvent/set" => {
                // A fixed server state, independent of the production guard wiring.
                if call[1]
                    .get("ifInState")
                    .is_some_and(|state| state.as_str() != Some("s1"))
                {
                    return Ok(bytes::Bytes::from(
                        json!({
                            "sessionState": "session-1",
                            "methodResponses": [["error", {"type": "stateMismatch"}, call_id]]
                        })
                        .to_string(),
                    ));
                }
                let mut answer = json!({
                    "accountId": "primary", "oldState": "s1", "newState": "s2",
                    "updated": {"one": null}, "destroyed": ["one"]
                });
                if let Some(created) = &self.created {
                    answer["created"] = created.clone();
                }
                answer
            }
            "ParticipantIdentity/get" => json!({
                "accountId": "primary",
                "state": "i1",
                "list": [{"id": "pi1", "calendarAddress": self.identity}],
                "notFound": []
            }),
            other => panic!("unexpected method {other}"),
        };
        let response = json!({
            "sessionState": "session-1",
            "methodResponses": [[name, arguments, call_id]]
        });
        Ok(bytes::Bytes::from(response.to_string()))
    }
}

fn calendar_session() -> crate::core::session::Session {
    serde_json::from_value(json!({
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
            "urn:ietf:params:jmap:calendars": {}
        },
        "accounts": {
            "primary": {"name": "Primary", "isPersonal": true, "isReadOnly": false,
                "accountCapabilities": {"urn:ietf:params:jmap:calendars": {}}}
        },
        "primaryAccounts": {"urn:ietf:params:jmap:calendars": "primary"},
        "username": "user@example.test",
        "apiUrl": "https://example.test/jmap/api",
        "downloadUrl": "https://example.test/download/{accountId}/{blobId}/{name}/{type}",
        "uploadUrl": "https://example.test/upload/{accountId}",
        "eventSourceUrl": "https://example.test/eventsource",
        "state": "session-1"
    }))
    .expect("session parses")
}

fn walked_range(page_cursor: Option<bifrost_types::PageCursor>) -> EventRange {
    EventRange {
        calendar_id: CalendarId("cal".to_string()),
        start: time("2026-01-01T00:00:00Z"),
        end: time("2027-01-01T00:00:00Z"),
        viewer_zone: ViewerZone::utc(),
        limit: Some(2),
        page_cursor,
    }
}

/// The criteria `walk_range` binds its cursors to.
fn walked_range_criteria() -> String {
    let range = walked_range(None);
    let window = range.window().expect("window");
    crate::sync::page_cursor::walk_criteria(&(
        &range_filter(&range.calendar_id, &window).expect("filter"),
        window.zone().name(),
        window.start(),
        window.end(),
        window.dates(),
    ))
}

async fn walk_range(
    transport: &ScriptedQueryTransport,
    page_cursor: Option<bifrost_types::PageCursor>,
) -> Result<Page<CalendarEvent>, AccountError> {
    events_in_range(transport.account(), walked_range(page_cursor)).await
}

/// The happy path, and the only shape a continuation is allowed to
/// succeed on: the result set did NOT move, so both pages report the
/// same `queryState`. The walk sees every event exactly once, and it got
/// there by anchoring on page one's last id rather than by offsetting.
///
/// The earlier version of this fixture deleted an event between the
/// pages while continuing to answer `q1`. That models a server claiming
/// its ordered result list did not change while it did - a
/// contradiction, not a scenario worth pinning.
#[tokio::test]
async fn an_unmoved_result_set_pages_through_every_event_once() {
    let transport = ScriptedQueryTransport::new(vec![
        ScriptedPage {
            ids: vec!["e0", "e1"],
            position: 0,
            total: 4,
            query_state: "q1",
        },
        ScriptedPage {
            ids: vec!["e2", "e3"],
            position: 2,
            total: 4,
            query_state: "q1",
        },
    ]);

    let mut seen: Vec<String> = Vec::new();
    let mut cursor: Option<bifrost_types::PageCursor> = None;
    loop {
        let page = walk_range(&transport, cursor.take()).await.expect("page");
        seen.extend(page.items.iter().map(|event| event.id.0.clone()));
        match page.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }

    assert_eq!(
        seen,
        vec![pq("e0"), pq("e1"), pq("e2"), pq("e3")],
        "walk saw {seen:?}"
    );

    let queries = transport.queries();
    assert_eq!(queries.len(), 2, "expected two pages");
    assert_eq!(queries[0].get("position"), Some(&json!(0)));
    assert_eq!(queries[1].get("anchor"), Some(&json!("e1")));
    assert_eq!(queries[1].get("anchorOffset"), Some(&json!(1)));
    assert_eq!(queries[1].get("position"), None);
}

/// The defect the state pin exists for. Page one serves `[e0, e1]`; `e2`
/// is then edited so the server's order becomes `[e2, e0, e1, e3]` and
/// the state moves to `q2`. Resuming after `e1` legitimately returns
/// `[e3]` - the anchor is exactly where the server says it is - and `e2`
/// is gone from the walk forever.
///
/// The anchor cannot see this: nothing about `e1`'s position reveals that
/// something crossed it. Only the moved `queryState` does, so the page is
/// refused as a `ConcurrencyConflict` instead of silently dropping `e2`.
#[tokio::test]
async fn an_item_reordered_across_the_anchor_refuses_the_continuation() {
    let transport = ScriptedQueryTransport::new(vec![
        ScriptedPage {
            ids: vec!["e0", "e1"],
            position: 0,
            total: 4,
            query_state: "q1",
        },
        ScriptedPage {
            ids: vec!["e3"],
            position: 3,
            total: 4,
            query_state: "q2",
        },
    ]);

    let first = walk_range(&transport, None).await.expect("first page");
    let cursor = first.next_cursor.expect("a second page is promised");

    let error = walk_range(&transport, Some(cursor))
        .await
        .expect_err("a moved result set must not page on");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::ConcurrencyConflict
    );
}

/// The check runs BEFORE anything is exposed. An implementation that
/// compared the state after hydrating would pass the test above and still
/// hand the caller rows out of a list it had already decided was the
/// wrong one, so the bite here is the absence of the `CalendarEvent/get`:
/// the refused page hydrates nothing and, being an `Err`, carries neither
/// items nor a successor cursor.
#[tokio::test]
async fn a_moved_result_set_is_refused_before_the_page_is_hydrated() {
    let transport = ScriptedQueryTransport::new(vec![ScriptedPage {
        ids: vec!["e7", "e8"],
        position: 2,
        total: 9,
        query_state: "q2",
    }]);

    let error = walk_range(&transport, Some(page_cursor("e1", "q1")))
        .await
        .expect_err("a moved result set must not page on");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::ConcurrencyConflict
    );

    let methods: Vec<String> = transport
        .calls()
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(
        methods,
        vec!["CalendarEvent/query".to_string()],
        "the refused page must not hydrate: {methods:?}"
    );
}

/// A page that looks final - no ids at all, and a total the walk has
/// already reached - is still refused when the state moved. Otherwise a
/// walk whose tail was reordered away reports clean completion, which is
/// the silent version of the same loss.
#[tokio::test]
async fn an_empty_final_page_under_a_moved_state_is_still_refused() {
    let transport = ScriptedQueryTransport::new(vec![ScriptedPage {
        ids: vec![],
        position: 2,
        total: 2,
        query_state: "q2",
    }]);

    let error = walk_range(&transport, Some(page_cursor("e1", "q1")))
        .await
        .expect_err("an empty page under a moved state must not read as done");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::ConcurrencyConflict
    );
}

/// A first page captures the response's own `queryState` into the cursor
/// it mints, so the continuation has something to compare against at
/// all, and anchors on the last id the QUERY answered with.
#[tokio::test]
async fn a_first_page_pins_the_state_and_anchors_on_the_query_result() {
    let transport = ScriptedQueryTransport::new(vec![ScriptedPage {
        ids: vec!["e0", "e1"],
        position: 0,
        total: 4,
        query_state: "q-first",
    }]);

    let page = walk_range(&transport, None).await.expect("first page");
    let minted = page.next_cursor.expect("a second page is promised");
    assert_eq!(
        CalendarPages::decode_page_cursor(
            crate::sync::page_cursor::unbind_account(
                Some(minted),
                "primary",
                AccountOperation::EventsInRange
            )
            .expect("bound to the walked account"),
            &walked_range_criteria(),
            AccountOperation::EventsInRange
        )
        .expect("decodes"),
        Some(cursor("e1", "q-first"))
    );
}

#[test]
fn create_payload_stamps_jscalendar_types() {
    let create = create_payload(&EventCreate {
        calendar_id: CalendarId("cal".to_string()),
        title: None,
        description: None,
        location: Some("Room".to_string()),
        start: time("2026-06-02T12:00:00Z"),
        end: time("2026-06-02T13:00:00Z"),
        status: EventStatus::Confirmed,
        availability: EventAvailability::Busy,
        visibility: EventVisibility::Default,
        organizer: None,
        attendees: vec![EventAttendee {
            address: CalendarAddress::Email("a@example.test".to_string()),
            name: None,
            role: AttendeeRole::Required,
            status: RsvpStatus::NeedsAction,
        }],
        recurrence: EventRecurrence {
            // 2026-06-02 is a Tuesday: the rule must generate the start.
            rrule: Some("FREQ=WEEKLY;BYDAY=TU".to_string()),
            rdate: Vec::new(),
            exdate: Vec::new(),
            recurrence_id: None,
            incomplete: false,
        },
    });

    assert_eq!(create.properties.get("@type"), Some(&json!("Event")));
    assert!(!create.properties.contains_key("organizerCalendarAddress"));
    assert_eq!(
        create.properties["locations"]["loc1"]["@type"],
        json!("Location")
    );
    assert_eq!(
        create.properties["participants"]["p0"]["@type"],
        json!("Participant")
    );
    assert_eq!(
        create.properties["recurrenceRule"]["@type"],
        json!("RecurrenceRule")
    );
    assert_eq!(
        create.properties["recurrenceRule"]["byDay"][0]["@type"],
        json!("NDay")
    );
}

#[test]
fn event_patch_recomputes_duration_from_both_bounds() {
    let patch = patch_with_patch_context(
        &EventPatch {
            start: Some(time("2026-06-02T12:00:00Z")),
            end: Some(time("2026-06-02T13:30:00Z")),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect("patch");

    assert_eq!(
        patch.properties.get("start").and_then(Value::as_str),
        Some("2026-06-02T12:00:00")
    );
    assert_eq!(
        patch.properties.get("duration").and_then(Value::as_str),
        Some("PT5400S")
    );
}

fn create_with(start: &str, end: &str) -> EventCreate {
    EventCreate {
        calendar_id: CalendarId("cal".to_string()),
        title: None,
        description: None,
        location: None,
        start: time(start),
        end: time(end),
        status: EventStatus::Confirmed,
        availability: EventAvailability::Busy,
        visibility: EventVisibility::Default,
        organizer: None,
        attendees: Vec::new(),
        recurrence: EventRecurrence::default(),
    }
}

/// The read path itself can hand a consumer an empty time: a server that
/// omits the mandatory `start` projects an empty start and no end. This
/// pins that the empty-start write handling below is reachable from this
/// crate's own output, not just from other providers.
#[test]
fn a_server_event_without_start_projects_an_empty_start_and_no_end() {
    let raw: JmapCalendarEvent = serde_json::from_value(json!({
        "id": "e1",
        "calendarIds": {"c1": true},
        "duration": "PT1H"
    }))
    .expect("event parses");
    let event = event_from_jmap(raw, AccountOperation::EventGet).expect("projects");
    assert!(event.start.value().is_empty());
    assert_eq!(event.end, None);
}

/// The all-day assertion fails when projection derives the mode only from a date.
#[test]
fn a_server_event_without_start_retains_its_all_day_mode() {
    for all_day in [true, false] {
        let raw: JmapCalendarEvent = serde_json::from_value(json!({
            "id": "e1",
            "calendarIds": {"c1": true},
            "showWithoutTime": all_day,
            "duration": "PT1H"
        }))
        .expect("event parses");
        let event = event_from_jmap(raw, AccountOperation::EventGet).expect("projects");
        assert_eq!(event.is_all_day(), all_day);
        assert!(event.start.is_unspecified());
        assert_eq!(event.start.value(), "");
        assert_eq!(event.start.local_datetime(), None);
        assert!(event.start.validate().is_err());
        assert_eq!(event.end, None);
    }
}

/// Fails if `validate_start` is removed from `write_event_create`:
/// `start: ""` would be sent to the server.
#[test]
fn create_with_an_empty_start_is_malformed() {
    let error = jmap_create_from_event(
        &create_with("  ", "2026-06-02T13:00:00Z"),
        AccountOperation::EventCreate,
    )
    .expect_err("empty start");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    ));
}

/// Fails if the blank-end refusal is removed from `write_event_create`:
/// the create would carry `duration: PT0S`, a zero-length event.
#[test]
fn create_with_an_empty_end_is_unsupported_not_a_zero_length_event() {
    let error = jmap_create_from_event(
        &create_with("2026-06-02T12:00:00Z", ""),
        AccountOperation::EventCreate,
    )
    .expect_err("empty end");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventCreate)
    ));
}

/// Fails if `validate_start` is removed from
/// `jmap_patch_from_event_patch`.
#[test]
fn patch_with_an_empty_start_is_malformed() {
    let error = patch_with_patch_context(
        &EventPatch {
            start: Some(time("")),
            end: Some(time("2026-06-02T13:00:00Z")),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect_err("empty start");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
    ));
}

/// A read-modify-write echoing start with an empty end applies the start
/// and leaves the stored `duration` alone. Fails if the blank-end filter
/// is removed: the patch would carry `duration: PT0S` (or be refused as a
/// single-bound patch).
#[test]
fn patch_echoing_start_with_an_empty_end_omits_duration() {
    let patch = patch_with_patch_context(
        &EventPatch {
            title: Some(Some("Renamed".to_string())),
            start: Some(time("2026-06-02T12:00:00Z")),
            end: Some(time("")),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect("echo is written");
    assert_eq!(
        patch.properties.get("start").and_then(Value::as_str),
        Some("2026-06-02T12:00:00")
    );
    assert!(patch.properties.get("duration").is_none());
}

/// An empty end alone is a no-op for the time fields, not an error and
/// not a duration write.
#[test]
fn patch_with_only_an_empty_end_writes_no_time_fields() {
    let patch = patch_with_patch_context(
        &EventPatch {
            title: Some(Some("Renamed".to_string())),
            end: Some(time("")),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect("empty end alone is omitted");
    assert!(patch.properties.get("duration").is_none());
    assert!(patch.properties.get("start").is_none());
}

#[test]
fn event_patch_rejects_single_bound_time_change() {
    for patch in [
        EventPatch {
            start: Some(time("2026-06-02T12:00:00Z")),
            ..EventPatch::default()
        },
        EventPatch {
            end: Some(time("2026-06-02T13:00:00Z")),
            ..EventPatch::default()
        },
    ] {
        let error = patch_with_patch_context(&patch, AccountOperation::EventUpdate)
            .expect_err("single-bound time patch should reject");
        assert!(matches!(
            error.kind(),
            bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        ));
    }
}

#[test]
fn recurrence_rule_normalizes_until_to_event_local_datetime() {
    let zoned_start = EventTime::from_observed(
        "2025-01-01T09:00:00+01:00".to_string(),
        Some("Europe/Oslo".to_string()),
    );
    let utc = jmap_recurrence_rule_from_rrule(
        "FREQ=DAILY;UNTIL=20260601T070000Z",
        Some(&zoned_start),
        false,
    )
    .expect("UTC until");
    assert_eq!(utc["until"].as_str(), Some("2026-06-01T09:00:00"));

    let floating_start = EventTime::from_observed("2025-01-01T09:00:00".to_string(), None);
    let floating = jmap_recurrence_rule_from_rrule(
        "FREQ=DAILY;UNTIL=20260101T000000",
        Some(&floating_start),
        false,
    )
    .expect("floating until");
    assert_eq!(floating["until"].as_str(), Some("2026-01-01T00:00:00"));
    let date_only = jmap_recurrence_rule_from_rrule(
        "FREQ=DAILY;UNTIL=20260101",
        Some(&time("2025-01-01")),
        true,
    )
    .expect("date until");
    assert_eq!(date_only["until"].as_str(), Some("2026-01-01T00:00:00"));
}

/// A UTC cutoff in the Oslo fall-back hour: the first pass has a label that
/// reads back to it, the second pass has none (its label would resolve an
/// hour early and cut the meetings between), so it is refused.
#[test]
fn a_utc_until_in_the_second_pass_of_a_fold_is_refused() {
    let start = EventTime::from_observed(
        "2026-01-01T09:00:00+01:00".to_string(),
        Some("Europe/Oslo".to_string()),
    );
    let first =
        jmap_recurrence_rule_from_rrule("FREQ=HOURLY;UNTIL=20261025T003000Z", Some(&start), false)
            .expect("first pass");
    assert_eq!(first["until"].as_str(), Some("2026-10-25T02:30:00"));
    assert!(
        jmap_recurrence_rule_from_rrule("FREQ=HOURLY;UNTIL=20261025T013000Z", Some(&start), false)
            .is_none()
    );
}

/// A written rule must generate the series start the server will hold: on
/// create against the written start, on update against the patch start or
/// the stored one.
#[test]
fn a_rule_that_does_not_generate_the_start_is_refused() {
    let operation = AccountOperation::EventUpdate;
    // 2026-06-01 is a Monday.
    let stored = jmap_event(json!({
        "start": "2026-06-01T09:00:00", "duration": "PT1H", "timeZone": "Europe/Oslo"
    }));
    let encode = |edit: RecurrenceEdit| {
        let patch = EventPatch {
            recurrence: Some(edit),
            ..Default::default()
        };
        jmap_patch_from_event_patch(
            &patch,
            &event_context_from_patch(&patch, Some(&stored)),
            operation,
        )
    };
    let set = |rrule: &str| {
        RecurrenceEdit::Set(EventRecurrence {
            rrule: Some(rrule.into()),
            ..EventRecurrence::default()
        })
    };
    let rule = |rrule: &str| RecurrenceEdit::Rule(rrule.parse().expect("rule"));
    for edit in [set("FREQ=WEEKLY;BYDAY=TU"), rule("FREQ=WEEKLY;BYDAY=TU")] {
        let error = encode(edit).expect_err("Tuesday rule over a Monday start");
        assert!(matches!(error.kind(), AccountErrorKind::Request(_)));
    }
    for edit in [set("FREQ=WEEKLY;BYDAY=MO"), rule("FREQ=WEEKLY;BYDAY=MO,TU")] {
        encode(edit).expect("the start is an occurrence");
    }
    // A start moved onto the pattern with the rule passes.
    let patch = EventPatch {
        start: Some(time("2026-06-02T09:00:00")),
        end: Some(time("2026-06-02T10:00:00")),
        recurrence: Some(set("FREQ=WEEKLY;BYDAY=TU")),
        ..Default::default()
    };
    jmap_patch_from_event_patch(
        &patch,
        &event_context_from_patch(&patch, Some(&stored)),
        operation,
    )
    .expect("moved onto the pattern");
}

/// An all-day toggle keeps the labels kept data names, so it passes the
/// move guard, unless a kept rule that read before would no longer read.
#[test]
fn an_all_day_toggle_is_refused_only_when_a_kept_rule_stops_reading() {
    let operation = AccountOperation::EventUpdate;
    let gate = |stored: &JmapCalendarEvent| {
        let mut encoded = CalendarEventPatch::default();
        encoded.show_without_time(true);
        refuse_rekeyed_overrides(&encoded, None, None, stored, operation)
    };
    let series = |until: &str| {
        stored_event(json!({
            "id": "e1",
            "start": "2026-06-01T00:00:00",
            "recurrenceRules": [{"@type": "RecurrenceRule", "frequency": "daily", "until": until}],
            "excludedDates": { "2026-06-03T00:00:00": true }
        }))
    };
    gate(&series("2026-07-01T00:00:00")).expect("a midnight cutoff and key keep their labels");
    let error = gate(&series("2026-07-01T09:00:00")).expect_err("the cutoff has no all-day form");
    assert!(matches!(error.kind(), AccountErrorKind::Unsupported(_)));
}

/// A start moved under a kept rule onto a date it does not select is
/// refused on `start`; one moved along the pattern passes, and so does a
/// move of a series already held off its pattern.
#[test]
fn a_start_moved_off_the_kept_rule_is_refused() {
    let series = |start: &str| {
        stored_event(json!({
            "id": "e1",
            "start": start,
            "timeZone": "Etc/UTC",
            "recurrenceRules": [{
                "@type": "RecurrenceRule",
                "frequency": "weekly",
                "byDay": [{"@type": "NDay", "day": "mo"}]
            }]
        }))
    };
    let mondays = series("2026-06-01T09:00:00");
    let error = rekey_gate(&time("2026-06-02T09:00:00Z"), None, &mondays)
        .expect_err("a Tuesday start under a Monday rule");
    assert!(
        matches!(
            error.kind(),
            AccountErrorKind::Request(bifrost_types::RequestErrorKind::Malformed)
        ),
        "{error:?}"
    );
    rekey_gate(&time("2026-06-08T10:00:00Z"), None, &mondays).expect("the next Monday");
    rekey_gate(
        &time("2026-06-03T09:00:00Z"),
        None,
        &series("2026-06-02T09:00:00"),
    )
    .expect("a series already off its pattern");
}

#[test]
fn event_patch_clears_nullable_fields_with_null() {
    let patch = patch_with_patch_context(
        &EventPatch {
            title: Some(None),
            description: Some(None),
            location: Some(None),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect("patch");

    assert_eq!(patch.properties.get("title"), Some(&Value::Null));
    assert_eq!(patch.properties.get("description"), Some(&Value::Null));
    assert_eq!(patch.properties.get("locations"), Some(&Value::Null));
}

#[test]
fn recurrence_rule_writes_jscalendar_object() {
    let rule = jmap_recurrence_rule_from_rrule(
        "FREQ=MONTHLY;INTERVAL=2;COUNT=5;BYDAY=MO,WE;BYMONTH=6;BYMONTHDAY=2",
        None,
        false,
    )
    .expect("rrule should convert");

    assert_eq!(rule["frequency"].as_str(), Some("monthly"));
    assert_eq!(rule["interval"].as_u64(), Some(2));
    assert_eq!(rule["count"].as_u64(), Some(5));
    assert_eq!(rule["byDay"][0]["day"].as_str(), Some("mo"));
    assert_eq!(rule["byDay"][1]["day"].as_str(), Some("we"));
    // RFC 8984 section 4.3.3: byMonth is String[], byMonthDay is Int[].
    assert_eq!(rule["byMonth"][0].as_str(), Some("6"));
    assert_eq!(rule["byMonthDay"][0].as_i64(), Some(2));
}

#[test]
fn recurrence_rule_reads_rfc8984_string_by_month() {
    // RFC 8984 types byMonth as String[]; a conforming server's
    // `["12"]` must convert, and an "L"-suffixed leap month (no RRULE
    // representation) must refuse rather than silently drop.
    let rrule = rrule_from_jmap_recurrence_rule(
        &json!({
            "@type": "RecurrenceRule",
            "frequency": "yearly",
            "byMonth": ["12"],
            "byMonthDay": [24]
        }),
        "2026-12-24T18:00:00",
        false,
        Some("UTC"),
    )
    .expect("string byMonth should convert")
    .expect("rrule");
    assert_eq!(rrule, "FREQ=YEARLY;BYMONTH=12;BYMONTHDAY=24");

    // Legacy integer entries stay readable.
    let rrule = rrule_from_jmap_recurrence_rule(
        &json!({"frequency": "yearly", "byMonth": [6]}),
        "2026-06-01T09:00:00",
        false,
        None,
    )
    .expect("integer byMonth should convert")
    .expect("rrule");
    assert_eq!(rrule, "FREQ=YEARLY;BYMONTH=6");

    let leap = rrule_from_jmap_recurrence_rule(
        &json!({"frequency": "yearly", "byMonth": ["5L"]}),
        "2026-05-01T09:00:00",
        false,
        None,
    );
    assert!(leap.is_err(), "leap-month byMonth must refuse");
}

#[test]
fn recurrence_rule_reads_jscalendar_object_as_rrule() {
    let rrule = rrule_from_jmap_recurrence_rule(
        &json!({
            "frequency": "monthly",
            "interval": 1,
            "count": 3,
            "byDay": [{"day": "tu", "nthOfPeriod": 2}],
            "byMonthDay": [14]
        }),
        "2025-01-01T09:00:00",
        false,
        None,
    )
    .expect("jscalendar rule should convert")
    .expect("rrule");

    assert_eq!(
        rrule,
        "FREQ=MONTHLY;INTERVAL=1;COUNT=3;BYDAY=2TU;BYMONTHDAY=14"
    );
}

#[test]
fn zoned_jscalendar_until_writes_inclusive_utc_ical_until() {
    let rrule = rrule_from_jmap_recurrence_rule(
        &json!({
            "@type": "RecurrenceRule",
            "frequency": "daily",
            "until": "2026-06-01T09:00:00"
        }),
        "2025-01-01T09:00:00",
        false,
        Some("Europe/Oslo"),
    )
    .expect("supported rule")
    .expect("rrule");
    assert_eq!(rrule, "FREQ=DAILY;UNTIL=20260601T070000Z");
}

#[test]
fn unknown_jscalendar_recurrence_component_is_not_silently_dropped() {
    let error = rrule_from_jmap_recurrence_rule(
        &json!({
            "@type": "RecurrenceRule",
            "frequency": "daily",
            "byHour": [9]
        }),
        "2025-01-01T09:00:00",
        false,
        None,
    )
    .expect_err("unknown recurrence component must reject");
    assert_eq!(
        error,
        "JMAP recurrence rule contains an unsupported component"
    );
}

#[test]
fn an_all_day_start_is_written_as_a_jscalendar_local_datetime() {
    // Absolute wire values, not a round trip: both directions previously
    // shared a bare-DATE assumption, so a round trip proved nothing.
    assert_eq!(
        jmap_time_from_shared(&time("2026-06-02"), true, AccountOperation::EventCreate)
            .expect("writable")
            .0,
        "2026-06-02T00:00:00"
    );
    // And a conformant server's midnight LocalDateTime reads back as the
    // shared bare date.
    assert_eq!(
        shared_time_from_jmap("2026-06-02T00:00:00", true),
        "2026-06-02"
    );
    // The exclusive all-day end still lands a day out from either form.
    assert_eq!(
        end_from_start_duration("2026-06-02T00:00:00", "P1D", true, None).unwrap(),
        "2026-06-03"
    );
    assert_eq!(
        end_from_start_duration("2026-06-02", "P1D", true, None).unwrap(),
        "2026-06-03"
    );
}

#[test]
fn recurrence_only_patch_with_until_demands_the_current_event() {
    // A patch that touches nothing but the RRULE cannot supply the start
    // timezone or the all-day flag, so `update` must read them back.
    let recurrence_only = EventPatch {
        recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
            rrule: Some("FREQ=DAILY;UNTIL=20260601T070000Z".to_string()),
            ..EventRecurrence::default()
        })),
        ..EventPatch::default()
    };
    // Without that read the payload builder refuses the cutoff.
    let error = patch_with_patch_context(&recurrence_only, AccountOperation::EventUpdate)
        .expect_err("no context, no conversion");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
    ));

    // A recurrence patch with no UNTIL needs nothing extra.
    let countable = EventPatch {
        recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
            rrule: Some("FREQ=DAILY;COUNT=3".to_string()),
            ..EventRecurrence::default()
        })),
        ..EventPatch::default()
    };
    patch_with_patch_context(&countable, AccountOperation::EventUpdate)
        .expect("no cutoff to convert");
}

#[test]
fn recurrence_context_falls_back_to_the_current_event() {
    let current = JmapCalendarEvent {
        properties: serde_json::from_value(json!({
            "id": "e1",
            "start": "2025-01-01T09:00:00",
            "timeZone": "Europe/Oslo",
            "showWithoutTime": false
        }))
        .expect("event"),
    };
    let patch = EventPatch {
        recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
            rrule: Some("FREQ=DAILY;UNTIL=20260601T070000Z".to_string()),
            ..EventRecurrence::default()
        })),
        ..EventPatch::default()
    };
    let context = event_context_from_patch(&patch, Some(&current));
    assert_eq!(
        context.start.as_ref().and_then(|start| start.timezone()),
        Some("Europe/Oslo")
    );
    assert!(!context.is_all_day);

    let built = jmap_patch_from_event_patch(&patch, &context, AccountOperation::EventUpdate)
        .expect("patch");
    // 07:00 UTC is 09:00 Oslo summer wall clock; the inclusive bound holds.
    assert_eq!(
        built.properties["recurrenceRule"]["until"].as_str(),
        Some("2026-06-01T09:00:00")
    );
}

#[test]
fn typed_time_patches_own_the_wire_mode_without_a_sibling_flag() {
    for (start, end, all_day, wire_start, duration) in [
        (
            "2026-06-02",
            "2026-06-03",
            true,
            "2026-06-02T00:00:00",
            "P1D",
        ),
        (
            "2026-06-02T12:00:00",
            "2026-06-02T13:00:00",
            false,
            "2026-06-02T12:00:00",
            "PT3600S",
        ),
    ] {
        for stored_mode in [true, false] {
            let current = JmapCalendarEvent {
                properties: serde_json::from_value(json!({
                    "id": "e1", "start": "2026-06-01T00:00:00",
                    "showWithoutTime": stored_mode
                }))
                .expect("event"),
            };
            let patch = EventPatch {
                start: Some(time(start)),
                end: Some(time(end)),
                ..EventPatch::default()
            };
            let context = event_context_from_patch(&patch, Some(&current));
            let built =
                jmap_patch_from_event_patch(&patch, &context, AccountOperation::EventUpdate)
                    .expect("patch");
            assert_eq!(built.properties["showWithoutTime"], json!(all_day));
            assert_eq!(built.properties["start"].as_str(), Some(wire_start));
            assert_eq!(built.properties["duration"].as_str(), Some(duration));
        }
    }
}

#[test]
fn calendar_wire_mode_changes_require_two_nonblank_bounds() {
    let operation = AccountOperation::EventUpdate;
    for stored_mode in [false, true] {
        let stored = stored_event(json!({
            "id": "e1", "start": "2026-06-01T09:00:00", "duration": "PT1H",
            "showWithoutTime": stored_mode
        }));
        let start = if stored_mode {
            "2026-06-01T09:00:00"
        } else {
            "2026-06-01"
        };
        for (start, end) in [(None, None), (Some(time(start)), Some(time("")))] {
            let patch = EventPatch {
                is_all_day: Some(!stored_mode),
                start,
                end,
                ..Default::default()
            };
            let error = jmap_patch_from_event_patch(
                &patch,
                &event_context_from_patch(&patch, Some(&stored)),
                operation,
            )
            .expect_err("a mode change needs both bounds");
            assert!(matches!(error.kind(), AccountErrorKind::Unsupported(_)));
        }
        let echo = EventPatch {
            is_all_day: Some(stored_mode),
            ..Default::default()
        };
        assert!(
            jmap_patch_from_event_patch(
                &echo,
                &event_context_from_patch(&echo, Some(&stored)),
                operation,
            )
            .is_ok()
        );
    }
}

/// A weekly series in Oslo with one retitled occurrence, one moved and
/// lengthened, one answered by a single attendee, and one exclusion.
fn edited_series() -> JmapCalendarEvent {
    jmap_event(json!({
        "id": "e1",
        "uid": "series-uid",
        "calendarIds": {"cal": true},
        "title": "Shift",
        "start": "2026-06-01T09:00:00",
        "timeZone": "Europe/Oslo",
        "duration": "PT1H",
        "recurrenceRule": {"@type": "RecurrenceRule", "frequency": "weekly"},
        "participants": {
            "p1": {"@type": "Participant", "email": "a@example.test",
                "calendarAddress": "mailto:a@example.test",
                "roles": {"attendee": true}, "participationStatus": "accepted"}
        },
        "recurrenceOverrides": {
            "2026-06-08T09:00:00": {"title": "Swapped shift"},
            "2026-06-15T09:00:00": {"start": "2026-06-16T14:00:00", "duration": "PT2H"},
            "2026-06-22T09:00:00": {"participants/p1/participationStatus": "declined",
                "uid": "ignored", "recurrenceRule": null},
            "2026-06-29T09:00:00": {"excluded": true}
        }
    }))
}

/// A projected Oslo wall clock, carrying the instant the projection attaches.
fn oslo(value: &str) -> EventTime {
    EventTime::from_observed(
        shared_time_from_jmap(value, false),
        Some("Europe/Oslo".into()),
    )
    .converted(false)
    .resolved_in(&jiff::tz::TimeZone::get("Europe/Oslo").expect("tzdb knows Oslo"))
}

/// BITES the projection of patched overrides (bz bifrost#18): each edited
/// occurrence is its own event under `{native}#{key}`, inheriting the master
/// and taking the key as its start unless the patch moves it, while the
/// master keeps its rule and the exclusion. Restricted pointers are ignored.
#[test]
fn patched_overrides_project_as_occurrences_of_their_series() {
    let series = series_from_jmap(edited_series(), AccountOperation::EventsInRange)
        .expect("an edited series projects");
    assert_eq!(series.master.id.0, "e1");
    assert_eq!(series.master.title.as_deref(), Some("Shift"));
    assert!(series.master.recurrence.rrule.is_some());
    assert_eq!(
        series.master.recurrence.exdate,
        [okey("2026-06-29T09:00:00")]
    );
    assert!(series.master.recurrence.rdate.is_empty());

    let ids = series
        .instances
        .iter()
        .map(|event| event.id.0.as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        [
            "e1#2026-06-08T09:00:00",
            "e1#2026-06-15T09:00:00",
            "e1#2026-06-22T09:00:00"
        ]
    );
    for (event, key) in series.instances.iter().zip([
        "2026-06-08T09:00:00",
        "2026-06-15T09:00:00",
        "2026-06-22T09:00:00",
    ]) {
        assert_eq!(event.native_id, "e1");
        assert_eq!(event.provenance.native, "e1");
        assert_eq!(event.uid.as_deref(), Some("series-uid"));
        assert_eq!(event.recurrence.recurrence_id, Some(okey(key)));
        assert!(event.recurrence.rrule.is_none());
        assert!(event.recurrence.exdate.is_empty());
    }

    let retitled = &series.instances[0];
    assert_eq!(retitled.title.as_deref(), Some("Swapped shift"));
    assert_eq!(retitled.start, oslo("2026-06-08T09:00:00"));
    assert_eq!(retitled.end, Some(oslo("2026-06-08T10:00:00")));

    let moved = &series.instances[1];
    assert_eq!(moved.title.as_deref(), Some("Shift"));
    assert_eq!(moved.start, oslo("2026-06-16T14:00:00"));
    assert_eq!(moved.end, Some(oslo("2026-06-16T16:00:00")));

    let answered = &series.instances[2];
    assert_eq!(answered.attendees[0].status, RsvpStatus::Declined);
    assert_eq!(series.master.attendees[0].status, RsvpStatus::Accepted);
}

/// An exception that cannot be projected fails its whole series: a master
/// without it would expand a meeting back into the slot it was moved from.
#[test]
fn an_unprojectable_occurrence_fails_its_series() {
    for overrides in [
        json!({"2026-06-08T09:00:00": {"excluded": true, "title": "moved"}}),
        json!({"2026-06-08T09:00:00": {"start": null}}),
        json!({"2026-06-08T09:00:00": {"locations/none/name": "Room"}}),
        json!({"2026-06-08T09:00:00": {"title~2": "bad escape"}}),
        json!({"not-a-date": {"title": "x"}}),
        json!({"2026-06-08T09:00:00": "not an object"}),
        json!("not a map"),
    ] {
        let event = jmap_event(json!({
            "id": "e1",
            "start": "2026-06-01T09:00:00",
            "duration": "PT1H",
            "recurrenceOverrides": overrides
        }));
        let error = series_from_jmap(event, AccountOperation::EventGet)
            .expect_err("the series must fail whole");
        assert_eq!(
            *error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EventGet),
            "{overrides}"
        );
    }
    // `null` is the property's default, not a malformed map.
    let event = jmap_event(json!({
        "id": "e1",
        "start": "2026-06-01T09:00:00",
        "recurrenceOverrides": null
    }));
    assert!(series_from_jmap(event, AccountOperation::EventGet).is_ok());
}

/// A listed occurrence id reads that occurrence even when a sibling is
/// malformed; a key that names no patched occurrence is no occurrence.
#[test]
fn an_occurrence_reads_on_its_own() {
    let event = jmap_event(json!({
        "id": "e1",
        "start": "2026-06-01T09:00:00",
        "duration": "PT1H",
        "recurrenceOverrides": {
            "2026-06-08T09:00:00": {"title": "Swapped"},
            "2026-06-15T09:00:00": {"excluded": true, "title": "bad"},
            "2026-06-22T09:00:00": {"excluded": true},
            "2026-06-29T09:00:00": {}
        }
    }));
    let operation = AccountOperation::EventGet;
    let read = occurrence_from_jmap(&event, "2026-06-08T09:00:00", operation)
        .expect("readable")
        .expect("a patched occurrence");
    assert_eq!(read.id.0, "e1#2026-06-08T09:00:00");
    assert_eq!(read.title.as_deref(), Some("Swapped"));
    for absent in [
        "2026-06-22T09:00:00",
        "2026-06-29T09:00:00",
        "2026-07-06T09:00:00",
    ] {
        assert!(
            occurrence_from_jmap(&event, absent, operation)
                .expect("readable")
                .is_none()
        );
    }
    assert!(occurrence_from_jmap(&event, "2026-06-15T09:00:00", operation).is_err());
    assert_eq!(
        split_occurrence_id("e1#2026-06-08T09:00:00"),
        ("e1", Some("2026-06-08T09:00:00"))
    );
    assert_eq!(split_occurrence_id("e1"), ("e1", None));
}

#[test]
fn patch_objects_apply_by_rfc_8984_pointer_rules() {
    let apply = |patch: Value| {
        let mut target: Map<String, Value> = serde_json::from_value(json!({
            "title": "t",
            "locations": {"a/b": {"name": "x"}, "l~1": {"name": "y"}},
            "keywords": ["k"]
        }))
        .expect("target");
        let patch: Map<String, Value> = serde_json::from_value(patch).expect("patch");
        let edits = patch.iter().collect::<Vec<_>>();
        apply_patch_object(&mut target, &edits).map(|()| target)
    };
    let applied = apply(json!({
        "locations/a~1b/name": "slash",
        "locations/l~01/name": "tilde",
        "title": null,
        "description": "new"
    }))
    .expect("applies");
    assert_eq!(applied["locations"]["a/b"]["name"], "slash");
    assert_eq!(applied["locations"]["l~1"]["name"], "tilde");
    assert!(!applied.contains_key("title"));
    assert_eq!(applied["description"], "new");
    // A null leaf that is already absent is a no-op.
    assert!(apply(json!({"color": null})).is_ok());

    for refused in [
        json!({"locations/missing/name": "x"}),
        json!({"keywords/0": "y"}),
        json!({"locations/a~1b": {}, "locations/a~1b/name": "x"}),
        json!({"title~": "x"}),
    ] {
        assert!(apply(refused.clone()).is_err(), "{refused}");
    }
}

/// BITES the series-edit guard: a write that would rebase or orphan a
/// stored exception is refused, a write with no such effect passes.
#[test]
fn series_edits_that_would_undo_an_exception_are_refused() {
    let current = edited_series();
    let patch = |properties: Value| CalendarEventPatch {
        properties: serde_json::from_value(properties).expect("patch"),
    };
    for disturbing in [
        json!({"start": "2026-06-01T10:00:00"}),
        json!({"timeZone": "Europe/London"}),
        json!({"showWithoutTime": true}),
        json!({"recurrenceRule": null}),
        json!({"recurrenceOverrides": null}),
        json!({"participants": {}}),
        json!({"locations": {"x": {"name": "Room"}}}),
    ] {
        assert!(
            patch_disturbs_occurrences(&patch(disturbing.clone()), &current),
            "{disturbing}"
        );
    }
    for harmless in [
        json!({"title": "Renamed", "duration": "PT2H"}),
        json!({"start": "2026-06-01T09:00:00", "timeZone": "Europe/Oslo",
            "showWithoutTime": false, "duration": "PT90M"}),
        json!({"locations": null}),
    ] {
        assert!(
            !patch_disturbs_occurrences(&patch(harmless.clone()), &current),
            "{harmless}"
        );
    }
    // No patched occurrence, nothing to disturb.
    let plain = jmap_event(json!({
        "id": "e2",
        "start": "2026-06-01T09:00:00",
        "recurrenceOverrides": {"2026-06-08T09:00:00": {"excluded": true}}
    }));
    assert!(!patch_disturbs_occurrences(
        &patch(json!({"start": "2026-06-01T10:00:00"})),
        &plain
    ));
    // Unclassifiable override data is presumed to hold one.
    let malformed = jmap_event(json!({"id": "e3", "recurrenceOverrides": []}));
    assert!(patch_disturbs_occurrences(
        &patch(json!({"recurrenceOverrides": {}})),
        &malformed
    ));
}

/// A range page keeps a series whole: an exception moved out of the window
/// travels with its admitted master, and a master outside the window comes
/// back when an exception moved into it.
#[test]
fn a_range_admits_a_series_whole() {
    let one_off = jmap_event(json!({
        "id": "e1",
        "start": "2026-06-01T09:00:00",
        "timeZone": "Europe/Oslo",
        "duration": "PT1H",
        "recurrenceOverrides": {"2026-07-01T09:00:00": {"title": "added and edited"}}
    }));
    // The projection's own zoned times decide: each carries the instant its
    // Oslo wall clock names, so the guard can exclude a zoned row.
    let series = series_from_jmap(one_off, AccountOperation::EventsInRange).expect("series");
    let range = utc_window;
    // Only the edited addition falls in July; the whole series comes back.
    let july = range("2026-07-01T00:00:00Z", "2026-07-02T00:00:00Z");
    assert!(!july.admits(&series.master));
    assert!(range_admits_series(&july, &series));
    let august = range("2026-08-01T00:00:00Z", "2026-08-02T00:00:00Z");
    assert!(!range_admits_series(&august, &series));
}

/// BITES the update wiring of the series-edit guard: a series start change
/// over a stored exception is refused after the read and never written, a
/// duration-only change goes through pinned to the read's state.
#[tokio::test]
async fn an_update_that_would_undo_an_exception_is_refused_after_the_read() {
    let transport = ScriptedQueryTransport::new(Vec::new())
        .with_origin()
        .with_overrides(json!({"2026-06-08T09:00:00": {"title": "Swapped"}}));
    let error = update(
        transport.account(),
        EventId("e1".into()),
        EventPatch {
            start: Some(time("2026-06-01T10:00:00")),
            end: Some(time("2026-06-01T11:00:00")),
            ..Default::default()
        },
    )
    .await
    .expect_err("a rebasing edit is refused");
    assert_eq!(
        *error.kind(),
        AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
    );
    let names = |transport: &ScriptedQueryTransport| {
        transport
            .calls()
            .into_iter()
            .map(|(name, _)| name)
            .collect::<Vec<_>>()
    };
    assert_eq!(names(&transport), ["CalendarEvent/get"]);

    let transport = ScriptedQueryTransport::new(Vec::new())
        .with_origin()
        .with_overrides(json!({"2026-06-08T09:00:00": {"title": "Swapped"}}));
    // The double answers no update, so the outcome is a partial response;
    // what matters is that the write was sent, and how it was guarded.
    let _ = update(
        transport.account(),
        EventId("e1".into()),
        EventPatch {
            start: Some(time("2026-06-01T09:00:00")),
            end: Some(time("2026-06-01T11:00:00")),
            ..Default::default()
        },
    )
    .await;
    let calls = transport.calls();
    let (_, set) = calls
        .iter()
        .find(|(name, _)| name == "CalendarEvent/set")
        .expect("written");
    assert_eq!(set["ifInState"], "s1");
}

/// A recurrence write replaces `recurrenceOverrides` and clears
/// `excludedDates` from the shared lists, so over a stored key the read had to
/// drop it is refused after the read, never sent: it would delete the
/// exclusion the reader could not carry.
#[tokio::test]
async fn a_recurrence_write_over_an_unreadable_stored_key_is_refused() {
    let transport = ScriptedQueryTransport::new(Vec::new())
        .with_origin()
        .with_overrides(json!({"not a key": {"excluded": true}}));
    let error = update(
        transport.account(),
        EventId("e1".into()),
        EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=WEEKLY".into()),
                ..EventRecurrence::default()
            })),
            ..Default::default()
        },
    )
    .await
    .expect_err("the dropped exclusion would be deleted");
    assert_eq!(
        *error.kind(),
        AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
    );
    assert!(
        transport
            .calls()
            .iter()
            .all(|(name, _)| name != "CalendarEvent/set")
    );
}

/// A listed occurrence id reads that occurrence through its master; a key
/// the series no longer holds is a locally concluded `NotFound`.
#[tokio::test]
async fn an_occurrence_id_reads_through_its_master() {
    let transport = ScriptedQueryTransport::new(Vec::new())
        .with_overrides(json!({"2026-06-08T09:00:00": {"title": "Swapped"}}));
    let read = get(
        transport.account(),
        EventId("e1#2026-06-08T09:00:00".into()),
    )
    .await
    .expect("the occurrence reads");
    assert_eq!(read.id.0, pq("e1#2026-06-08T09:00:00"));
    assert_eq!(read.title.as_deref(), Some("Swapped"));
    assert!(read.version.is_some());
    let (_, sent) = &transport.calls()[0];
    assert_eq!(sent["ids"], json!(["e1"]));

    let missing = get(
        transport.account(),
        EventId("e1#2026-06-15T09:00:00".into()),
    )
    .await
    .expect_err("no such occurrence");
    assert_eq!(
        *missing.kind(),
        AccountErrorKind::NotFound(bifrost_types::ResourceKind::Event)
    );
    assert!(!missing.permits_absence_inference(bifrost_types::ResourceKind::Event));
    assert_eq!(
        missing.scope(),
        Some(&bifrost_types::ErrorScope::Event {
            id: EventId(pq("e1#2026-06-15T09:00:00"))
        })
    );
}

/// The one `CalendarEvent/set` a write sent, if any.
fn sent_set(transport: &ScriptedQueryTransport) -> Option<Value> {
    transport
        .calls()
        .into_iter()
        .find(|(name, _)| name == "CalendarEvent/set")
        .map(|(_, args)| args)
}

/// BITES the occurrence write path: an edit of one occurrence replaces its
/// override entry on the master, pinned to the read, keeping what the entry
/// already patched and leaving the series alone.
#[tokio::test]
async fn an_occurrence_update_rewrites_its_override_entry() {
    let transport = ScriptedQueryTransport::new(Vec::new())
        .with_origin()
        .with_overrides(json!({
            "2026-06-08T09:00:00": {"title": "Swapped", "locations": {"l1": {"name": "A"}}}
        }));
    let _ = update(
        transport.account(),
        EventId("e1#2026-06-08T09:00:00".into()),
        EventPatch {
            title: Some(Some("Retitled".into())),
            description: Some(None),
            location: Some(Some("Room 2".into())),
            ..Default::default()
        },
    )
    .await;
    let set = sent_set(&transport).expect("written");
    assert_eq!(set["ifInState"], "s1");
    let patch = set["update"]["e1"]
        .as_object()
        .expect("the master is patched");
    assert_eq!(patch.len(), 1, "{patch:?}");
    let entry = &patch["recurrenceOverrides/2026-06-08T09:00:00"];
    assert_eq!(entry["title"], "Retitled");
    // A clear stays in the entry, removing the inherited value.
    assert_eq!(entry["description"], Value::Null);
    assert_eq!(
        entry["locations"]
            .as_object()
            .expect("locations")
            .values()
            .next()
            .expect("one")["name"],
        "Room 2"
    );
    assert!(entry.get("showWithoutTime").is_none());
}

/// A time echo with a title change adds no all-day pin, and a write with
/// nothing left after echoes is a no-op after the read.
#[tokio::test]
async fn an_occurrence_echo_writes_nothing_it_did_not_change() {
    let transport = ScriptedQueryTransport::new(Vec::new())
        .with_origin()
        .with_overrides(json!({"2026-06-08T09:00:00": {"title": "Swapped"}}));
    let id = || EventId("e1#2026-06-08T09:00:00".into());
    let read = get(transport.account(), id()).await.expect("reads");
    let _ = update(
        transport.account(),
        id(),
        EventPatch {
            title: Some(Some("Retitled".into())),
            start: Some(read.start.clone()),
            end: read.end.clone(),
            attendees: Some(read.attendees.clone()),
            ..Default::default()
        },
    )
    .await;
    let set = sent_set(&transport).expect("written");
    let entry = &set["update"]["e1"]["recurrenceOverrides/2026-06-08T09:00:00"];
    assert_eq!(entry, &json!({"title": "Retitled"}));

    let transport = ScriptedQueryTransport::new(Vec::new())
        .with_origin()
        .with_overrides(json!({"2026-06-08T09:00:00": {"title": "Swapped"}}));
    update(
        transport.account(),
        id(),
        EventPatch {
            attendees: Some(read.attendees.clone()),
            location: Some(read.location.clone()),
            ..Default::default()
        },
    )
    .await
    .expect("an echo is a no-op");
    assert!(sent_set(&transport).is_none());
}

#[tokio::test]
async fn scheduling_identity_occurrence_echo() {
    let mut transport = ScriptedQueryTransport::new(Vec::new())
        .with_overrides(json!({"2026-06-08T09:00:00": {"title": "Swapped"}}));
    transport.event_properties.insert(
        "participants".into(),
        json!({"p1": {
            "calendarAddress": "https://CAL.example.test/a/../ada",
            "roles": {"required": true}
        }}),
    );
    let id = EventId("e1#2026-06-08T09:00:00".into());
    let mut attendees = get(transport.account(), id.clone())
        .await
        .expect("occurrence reads")
        .attendees;
    attendees[0].address = CalendarAddress::Uri("https://cal.example.test/ada".into());
    update(
        transport.account(),
        id.clone(),
        EventPatch {
            attendees: Some(attendees.clone()),
            ..Default::default()
        },
    )
    .await
    .expect("equivalent address is an echo");

    attendees[0].name = Some("Edited name".into());
    let error = update(
        transport.account(),
        id,
        EventPatch {
            attendees: Some(attendees),
            ..Default::default()
        },
    )
    .await
    .expect_err("real attendee edit is refused");
    assert_eq!(
        *error.kind(),
        AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
    );
    assert!(sent_set(&transport).is_none());
}

/// Deleting an occurrence excludes its key on the master; answering one
/// writes the status inside its entry and replies.
#[tokio::test]
async fn an_occurrence_delete_excludes_and_an_answer_patches_its_entry() {
    let transport = ScriptedQueryTransport::new(Vec::new())
        .with_overrides(json!({"2026-06-08T09:00:00": {"title": "Swapped"}}));
    let id = || EventId("e1#2026-06-08T09:00:00".into());
    let _ = delete(transport.account(), id()).await;
    let set = sent_set(&transport).expect("written");
    assert_eq!(set["ifInState"], "s1");
    assert!(set.get("destroy").is_none_or(Value::is_null));
    assert_eq!(
        set["update"]["e1"],
        json!({"recurrenceOverrides/2026-06-08T09:00:00": {"excluded": true}})
    );

    let transport = ScriptedQueryTransport::new(Vec::new())
        .with_overrides(json!({"2026-06-08T09:00:00": {"title": "Swapped"}}));
    let _ = rsvp(transport.account(), id(), RsvpStatus::Declined).await;
    let set = sent_set(&transport).expect("written");
    assert_eq!(set["sendSchedulingMessages"], true);
    assert_eq!(
        set["update"]["e1"],
        json!({"recurrenceOverrides/2026-06-08T09:00:00": {
            "title": "Swapped",
            "participants/p1/participationStatus": "declined"
        }})
    );
}

/// A key the series no longer patches is a local `NotFound` for every
/// write, and a change the override cannot carry is refused unwritten.
#[tokio::test]
async fn occurrence_writes_refuse_what_they_cannot_reach() {
    let transport = ScriptedQueryTransport::new(Vec::new())
        .with_overrides(json!({"2026-06-08T09:00:00": {"title": "Swapped"}}));
    let gone = || EventId("e1#2026-06-15T09:00:00".into());
    let update_error = update(
        transport.account(),
        gone(),
        EventPatch {
            title: Some(Some("x".into())),
            ..Default::default()
        },
    )
    .await
    .expect_err("absent");
    let delete_error = delete(transport.account(), gone())
        .await
        .expect_err("absent");
    let rsvp_error = rsvp(transport.account(), gone(), RsvpStatus::Declined)
        .await
        .expect_err("absent");
    for error in [update_error, delete_error, rsvp_error] {
        assert_eq!(
            *error.kind(),
            AccountErrorKind::NotFound(bifrost_types::ResourceKind::Event)
        );
        assert_eq!(
            error.scope(),
            Some(&bifrost_types::ErrorScope::Event {
                id: EventId(pq(&gone().0))
            })
        );
    }
    let id = || EventId("e1#2026-06-08T09:00:00".into());
    for patch in [
        EventPatch {
            calendar_id: Some(bifrost_types::CalendarId("other".into())),
            ..Default::default()
        },
        EventPatch {
            attendees: Some(Vec::new()),
            ..Default::default()
        },
        EventPatch {
            recurrence: Some(RecurrenceEdit::Clear),
            ..Default::default()
        },
    ] {
        let error = update(transport.account(), id(), patch)
            .await
            .expect_err("refused");
        assert_eq!(
            *error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
    }
    assert!(sent_set(&transport).is_none());
}

#[test]
fn override_edits_compose_by_pointer() {
    let map = |value: Value| -> Map<String, Value> { serde_json::from_value(value).expect("map") };
    let entry = map(json!({
        "participants": {"p1": {"participationStatus": "accepted", "name": "A"}},
        "locations/l1/name": "Old",
        "title": "T"
    }));
    let composed = compose_override(
        &entry,
        &map(json!({
            "participants/p1/participationStatus": "declined",
            "participants/p1/name": null,
            "locations": null,
            "title": "U",
            "description": null
        })),
    )
    .expect("composes");
    assert_eq!(
        Value::Object(composed),
        json!({
            "participants": {"p1": {"participationStatus": "declined"}},
            "locations": null,
            "title": "U",
            "description": null
        })
    );
    assert!(
        compose_override(
            &map(json!({"participants": {}})),
            &map(json!({"participants/p9": {"name": "x"}}))
        )
        .is_ok()
    );
    assert!(
        compose_override(
            &map(json!({"participants": {}})),
            &map(json!({"participants/p9/roles/owner": true}))
        )
        .is_err()
    );
}

/// A recurrence copied from an incomplete read carries only the dates the
/// read could keep; replaying it would rewrite the series without the rest,
/// so it is refused before the snapshot read. The same schedule built whole
/// goes on to the read.
#[tokio::test]
async fn an_incomplete_recurrence_write_is_refused_before_io() {
    let transport = ScriptedQueryTransport::new(Vec::new());
    let recurrence = |incomplete| EventRecurrence {
        rrule: Some("FREQ=DAILY".to_string()),
        exdate: vec![okey("2026-06-04T12:00:00")],
        incomplete,
        ..EventRecurrence::default()
    };
    let error = update(
        transport.account(),
        EventId("e1".into()),
        EventPatch {
            recurrence: Some(RecurrenceEdit::Set(recurrence(true))),
            ..Default::default()
        },
    )
    .await
    .expect_err("partial copy refused");
    assert_eq!(
        *error.kind(),
        AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
    );
    assert!(transport.calls().is_empty());
    // Whole, the same write goes on to the snapshot read; its outcome is not
    // what this pins.
    let _ = update(
        transport.account(),
        EventId("e1".into()),
        EventPatch {
            recurrence: Some(RecurrenceEdit::Set(recurrence(false))),
            ..Default::default()
        },
    )
    .await;
    assert!(!transport.calls().is_empty());
}

/// A create copied from a read marked `incomplete` is refused before any
/// I/O, with a rule or with nothing at all.
#[tokio::test]
async fn an_incomplete_recurrence_create_is_refused_before_io() {
    for rrule in [Some("FREQ=DAILY".to_string()), None] {
        let transport = ScriptedQueryTransport::new(Vec::new());
        let mut event = create_with("2026-06-02T12:00:00Z", "2026-06-02T13:00:00Z");
        event.recurrence = EventRecurrence {
            rrule,
            incomplete: true,
            ..EventRecurrence::default()
        };
        let error = create(transport.account(), event)
            .await
            .expect_err("partial copy refused");
        assert_eq!(
            *error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EventCreate)
        );
        assert!(transport.calls().is_empty());
    }
}

fn jmap_event(properties: Value) -> JmapCalendarEvent {
    JmapCalendarEvent {
        properties: serde_json::from_value(properties).expect("event"),
    }
}

/// One unrepresentable event must cost its own row and nothing else,
/// and every submitted id the server answered in neither `list` nor
/// `notFound` must reach `failed_ids` rather than vanish - absence
/// from `items` reads as a deletion downstream.
#[test]
fn unconvertible_and_unanswered_event_ids_ride_failed_ids() {
    let hydrated = reconcile_events(
        vec![
            "e0".to_string(),
            "e1".to_string(),
            "e2".to_string(),
            "e3".to_string(),
            "e4".to_string(),
        ],
        &[CalendarEventId::new("e0")],
        vec![
            jmap_event(json!({
                "id": "e1",
                "start": "2026-06-01T09:00:00",
                "duration": "PT1H"
            })),
            // Refused by `series_from_jmap`: an override that both
            // excludes and edits its occurrence is malformed.
            jmap_event(json!({
                "id": "e2",
                "start": "2026-06-01T09:00:00",
                "duration": "PT1H",
                "recurrenceOverrides": {
                    "2026-06-03T09:00:00": {"excluded": true, "title": "moved"}
                }
            })),
            jmap_event(json!({
                "id": "e4",
                "start": "2026-06-01T09:00:00",
                "duration": "PT1\u{e9}"
            })),
        ],
        None,
        AccountOperation::EventSearch,
    );

    assert_eq!(hydrated.series.len(), 1);
    assert_eq!(hydrated.series[0].master.id.0, "e1");
    let mut failed_ids = hydrated.failed_ids;
    failed_ids.sort();
    assert_eq!(
        failed_ids,
        vec![
            "e0".to_string(),
            "e2".to_string(),
            "e3".to_string(),
            "e4".to_string()
        ]
    );
}

/// A declared `notFound` id and an id the answer simply omitted are
/// the same loss, and must not be counted twice when they overlap.
#[test]
fn a_not_found_event_id_is_reported_once() {
    let hydrated = reconcile_events(
        vec!["e0".to_string()],
        &[CalendarEventId::new("e0")],
        Vec::new(),
        Some("cal"),
        AccountOperation::EventsInRange,
    );
    assert!(hydrated.series.is_empty());
    assert_eq!(hydrated.failed_ids, vec!["e0".to_string()]);
}

/// BITES the scoped projection. An event in calendars `a` and `b` walked in
/// `b` is shown in `b` (the old lexically-first pick said `a`); one that left
/// `b` after the query is out of the view; one with no usable membership is
/// a hydration failure, not a move.
#[test]
fn a_scoped_walk_projects_its_own_calendar_and_rechecks_membership() {
    let event = |id: &str, calendars: Value| {
        jmap_event(json!({
            "id": id,
            "calendarIds": calendars,
            "start": "2026-06-01T09:00:00",
            "duration": "PT1H"
        }))
    };
    let hydrated = reconcile_events(
        ["both", "moved", "empty", "malformed", "false-member"]
            .map(str::to_string)
            .to_vec(),
        &[],
        vec![
            event("both", json!({"a": true, "b": true})),
            event("moved", json!({"a": true})),
            event("empty", json!({})),
            event("malformed", json!({"b": false})),
            // Not a move out of `b`: a `false` member is malformed.
            event("false-member", json!({"a": true, "b": false})),
        ],
        Some("b"),
        AccountOperation::EventSearch,
    );
    assert_eq!(hydrated.series.len(), 1);
    assert_eq!(hydrated.series[0].master.id.0, "both");
    assert_eq!(hydrated.series[0].master.calendar_id.0, "b");
    assert_eq!(
        hydrated.series[0]
            .master
            .provenance
            .calendar_native
            .as_deref(),
        Some("b")
    );
    let mut failed_ids = hydrated.failed_ids;
    failed_ids.sort();
    assert_eq!(
        failed_ids,
        ["empty", "false-member", "malformed"].map(str::to_string)
    );
}

#[test]
fn recurrence_patch_clears_or_writes_recurrence_rules() {
    let clear = patch_with_patch_context(
        &EventPatch {
            recurrence: Some(RecurrenceEdit::Clear),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect("patch");
    assert_eq!(clear.properties.get("recurrenceRule"), Some(&Value::Null));
    assert_eq!(
        clear.properties.get("recurrenceOverrides"),
        Some(&Value::Null)
    );

    let legacy = stored_event(json!({"recurrenceRules": [{"frequency": "daily"}]}));
    let patch = EventPatch {
        recurrence: Some(RecurrenceEdit::Clear),
        ..EventPatch::default()
    };
    let clear_legacy = jmap_patch_from_event_patch(
        &patch,
        &event_context_from_patch(&patch, Some(&legacy)),
        AccountOperation::EventUpdate,
    )
    .expect("legacy clear");
    assert_eq!(
        clear_legacy.properties.get("recurrenceRules"),
        Some(&Value::Null)
    );
    assert!(!clear_legacy.properties.contains_key("recurrenceRule"));

    // A recurrence read back with no rule and no dates and copied into a
    // patch writes no schedule: nothing recurrence-shaped reaches the wire.
    let copied = patch_with_patch_context(
        &EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                incomplete: true,
                ..EventRecurrence::default()
            })),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect("patch");
    assert_eq!(copied.properties.get("recurrenceRule"), None);
    assert_eq!(copied.properties.get("recurrenceOverrides"), None);

    let write = patch_with_patch_context(
        &EventPatch {
            recurrence: Some(RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=DAILY;COUNT=2".to_string()),
                rdate: vec![okey("2026-06-03T12:00:00").into()],
                exdate: vec![okey("2026-06-04T12:00:00")],
                recurrence_id: None,
                incomplete: false,
            })),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect("patch");
    // The read folds `excludedDates` into `exdate`, so a replacement clears
    // it rather than leave a removed exclusion in force.
    assert_eq!(write.properties.get("excludedDates"), Some(&Value::Null));
    let rule = &write.properties["recurrenceRule"];
    assert_eq!(rule["frequency"].as_str(), Some("daily"));
    assert_eq!(rule["count"].as_u64(), Some(2));
    assert_eq!(
        write.properties["recurrenceOverrides"]["2026-06-03T12:00:00"],
        json!({})
    );
    assert_eq!(
        write.properties["recurrenceOverrides"]["2026-06-04T12:00:00"]["excluded"].as_bool(),
        Some(true)
    );
}

/// The payload builders must reject a failed RRULE conversion on their
/// own, not clear or drop the recurrence. The callers validate first,
/// but an invariant that holds only by call order is not a guard: a
/// future caller that built a payload without validating would have
/// silently erased (patch) or omitted (create) the recurrence.
#[test]
fn payload_builders_reject_a_failed_rrule_conversion_instead_of_clearing() {
    let bad_recurrence = EventRecurrence {
        rrule: Some("FREQ=DAILY;BYHOUR=9".to_string()),
        ..EventRecurrence::default()
    };

    let error = patch_with_patch_context(
        &EventPatch {
            recurrence: Some(RecurrenceEdit::Set(bad_recurrence.clone())),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect_err("a failed conversion must not become a clear");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
    ));

    // An explicit clear still clears.
    let clear = patch_with_patch_context(
        &EventPatch {
            recurrence: Some(RecurrenceEdit::Clear),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect("clearing patch");
    assert_eq!(clear.properties.get("recurrenceRule"), Some(&Value::Null));

    let error = jmap_create_from_event(
        &EventCreate {
            calendar_id: CalendarId("cal".to_string()),
            title: None,
            description: None,
            location: None,
            // On the rule's hour, so only the unmappable part refuses it.
            start: time("2026-06-02T09:00:00Z"),
            end: time("2026-06-02T10:00:00Z"),
            status: EventStatus::Confirmed,
            availability: EventAvailability::Busy,
            visibility: EventVisibility::Default,
            organizer: None,
            attendees: Vec::new(),
            recurrence: bad_recurrence,
        },
        AccountOperation::EventCreate,
    )
    .expect_err("a failed conversion must not become an omission");
    assert!(matches!(
        error.kind(),
        bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventCreate)
    ));
}

/// JSCalendar keeps the organizer in the same `participants` map as the
/// attendees, so a whole-map attendee write must carry the owner entries
/// over or the patch silently deletes the organizer from the event.
/// Driven through the whole path `update` takes - the fetch decision,
/// the context extraction, and the patch builder - so an ablation of
/// any one stage fails it.
#[test]
fn an_attendee_patch_preserves_the_owner_participant() {
    let current = JmapCalendarEvent {
        properties: serde_json::from_value(json!({
            "id": "e1",
            "start": "2026-06-01T09:00:00",
            "participants": {
                "owner": {
                    "@type": "Participant",
                    "email": "owner@example.test",
                    "roles": {"owner": true}
                },
                "x1": {
                    "@type": "Participant",
                    "email": "old@example.test",
                    "roles": {"attendee": true}
                }
            }
        }))
        .expect("event"),
    };
    let patch = EventPatch {
        attendees: Some(vec![EventAttendee {
            address: CalendarAddress::Email("a@example.test".to_string()),
            name: None,
            role: AttendeeRole::Required,
            status: RsvpStatus::NeedsAction,
        }]),
        ..EventPatch::default()
    };
    let context = event_context_from_patch(&patch, Some(&current));
    let built = jmap_patch_from_event_patch(&patch, &context, AccountOperation::EventUpdate)
        .expect("patch");
    let participants = built.properties["participants"]
        .as_object()
        .expect("participants map");

    assert_eq!(
        participants["owner"]["email"].as_str(),
        Some("owner@example.test"),
        "the owner participant survives an attendee write"
    );
    assert_eq!(
        participants["owner"]["roles"]["owner"].as_bool(),
        Some(true)
    );
    assert_eq!(participants["p0"]["email"].as_str(), Some("a@example.test"));
    assert_eq!(
        participants.len(),
        2,
        "non-owner participants are replaced by the new attendee list"
    );
}

/// The read path surfaces an owner as a `Chair` attendee, so a
/// read-modify-write of the attendee list includes the organizer's
/// email. That entry must update the kept owner participant in place -
/// keeping its owner role and key - rather than duplicating it or
/// demoting it to a plain chair.
#[test]
fn an_attendee_matching_the_owner_updates_it_in_place() {
    let owners: Map<String, Value> = serde_json::from_value(json!({
        "owner": {
            "@type": "Participant",
            "email": "owner@example.test",
            "roles": {"owner": true},
            "participationStatus": "needs-action"
        }
    }))
    .expect("owners");

    let merged = reconcile_participants(
        Some(&owners),
        &[EventAttendee {
            address: CalendarAddress::Email("Owner@Example.Test".to_string()),
            name: Some("The Owner".to_string()),
            role: AttendeeRole::Chair,
            status: RsvpStatus::Accepted,
        }],
    )
    .expect("participants");

    assert_eq!(merged.len(), 1, "no duplicate participant for the owner");
    assert_eq!(merged["owner"]["roles"]["owner"].as_bool(), Some(true));
    assert_eq!(
        merged["owner"]["participationStatus"].as_str(),
        Some("accepted")
    );
    assert_eq!(merged["owner"]["name"].as_str(), Some("The Owner"));
}

/// Fresh attendee keys must never collide with a kept owner key, even
/// when the server happened to store its owner participant under the
/// same `p{n}` shape the attendee writer mints.
#[test]
fn fresh_attendee_keys_skip_a_colliding_owner_key() {
    let owners: Map<String, Value> = serde_json::from_value(json!({
        "p0": {
            "@type": "Participant",
            "email": "owner@example.test",
            "roles": {"owner": true}
        }
    }))
    .expect("owners");

    let merged = reconcile_participants(
        Some(&owners),
        &[EventAttendee {
            address: CalendarAddress::Email("a@example.test".to_string()),
            name: None,
            role: AttendeeRole::Required,
            status: RsvpStatus::NeedsAction,
        }],
    )
    .expect("participants");

    assert_eq!(merged.len(), 2);
    assert_eq!(
        merged["p0"]["email"].as_str(),
        Some("owner@example.test"),
        "the owner keeps its key"
    );
    assert_eq!(merged["p1"]["email"].as_str(), Some("a@example.test"));
}

#[test]
fn calendar_wire_attendee_patch_preserves_scheduling_identity_and_provider_fields() {
    let event = stored_event(json!({
        "id": "e1",
        "participants": {
            "p0": {"email": "removed@example.test"},
            "p1": {
                "email": "a@example.test",
                "calendarAddress": "mailto:scheduler@example.test",
                "roles": {"attendee": true},
                "expectReply": false,
                "participationStatus": "accepted",
                "delegatedFrom": {"p9": true}
            },
            "p9": {"calendarAddress": "urn:example:delegate"}
        }
    }));
    let patch = EventPatch {
        attendees: Some(vec![
            EventAttendee {
                address: CalendarAddress::Email("new@example.test".into()),
                name: None,
                role: AttendeeRole::Required,
                status: RsvpStatus::NeedsAction,
            },
            // p1 is scheduled at its calendarAddress, which is the identity
            // it projects as; its contact email is not.
            EventAttendee {
                address: CalendarAddress::Email("scheduler@example.test".into()),
                name: Some("A".into()),
                role: AttendeeRole::Optional,
                status: RsvpStatus::Tentative,
            },
            // p9 projects as a URI attendee; listing it unchanged keeps it.
            EventAttendee {
                address: CalendarAddress::Uri("urn:example:delegate".into()),
                name: None,
                role: AttendeeRole::Unknown,
                status: RsvpStatus::Unknown,
            },
        ]),
        ..Default::default()
    };
    let encoded = jmap_patch_from_event_patch(
        &patch,
        &event_context_from_patch(&patch, Some(&event)),
        AccountOperation::EventUpdate,
    )
    .expect("attendee patch");
    let participants = encoded.properties["participants"].as_object().unwrap();
    assert!(!participants.contains_key("p0"));
    assert_eq!(participants["p2"]["email"], "new@example.test");
    assert_eq!(
        participants["p2"]["calendarAddress"],
        "mailto:new@example.test"
    );
    assert_eq!(participants["p1"]["name"], "A");
    assert_eq!(participants["p1"]["roles"], json!({"optional": true}));
    assert_eq!(participants["p1"]["participationStatus"], "tentative");
    assert_eq!(
        participants["p1"]["calendarAddress"],
        "mailto:scheduler@example.test"
    );
    assert_eq!(participants["p1"]["expectReply"], false);
    assert_eq!(participants["p1"]["delegatedFrom"], json!({"p9": true}));
    assert_eq!(participants["p9"], event.participants().unwrap()["p9"]);
    assert_eq!(participants.len(), 3);
    let rsvp = jmap_rsvp_patch_from_participants(
        Some(participants),
        &["mailto:scheduler@example.test".into()],
        RsvpStatus::Declined,
    )
    .expect("stored scheduling address still resolves");
    assert_eq!(
        rsvp.properties["participants/p1/participationStatus"],
        "declined"
    );
}

#[tokio::test]
async fn series_attendee_edit_preserves_missing_status() {
    let mut transport = ScriptedQueryTransport::new(Vec::new()).with_origin();
    transport.event_properties.insert(
        "participants".into(),
        json!({
            "p1": {"email": "retained@example.test", "roles": {"attendee": true}},
            "p2": {"email": "edited@example.test", "roles": {"attendee": true},
                   "participationStatus": "accepted"}
        }),
    );
    let id = EventId("one".into());
    let mut projected = get(transport.account(), id.clone())
        .await
        .unwrap()
        .attendees;
    assert_eq!(projected[0].status, RsvpStatus::Unknown);
    projected[1].name = Some("Guest".into());
    update(
        transport.account(),
        id.clone(),
        EventPatch {
            attendees: Some(projected.clone()),
            ..Default::default()
        },
    )
    .await
    .expect("edit with an unchanged missing status");
    let set = sent_set(&transport).expect("attendee edit sent");
    let participants = &set["update"]["one"]["participants"];
    assert!(
        !participants["p1"]
            .as_object()
            .unwrap()
            .contains_key("participationStatus")
    );
    assert_eq!(participants["p2"]["name"], "Guest");
    assert_eq!(participants["p2"]["participationStatus"], "accepted");

    let mut new_attendee = projected[0].clone();
    new_attendee.address = CalendarAddress::Email("new@example.test".into());
    let mut changed_status = projected[1].clone();
    changed_status.status = RsvpStatus::Unknown;
    for attendee in [new_attendee, changed_status] {
        let error = update(
            transport.account(),
            id.clone(),
            EventPatch {
                attendees: Some(vec![attendee]),
                ..Default::default()
            },
        )
        .await
        .expect_err("unknown status cannot be authored");
        assert!(matches!(error.kind(), AccountErrorKind::Unsupported(_)));
    }
    assert_eq!(
        transport
            .calls()
            .iter()
            .filter(|(name, _)| name == "CalendarEvent/set")
            .count(),
        1
    );
}

#[test]
fn series_attendee_edit_preserves_missing_role() {
    for roles in [None, Some(json!({"attendee": false, "extension": false}))] {
        let mut stored = Map::new();
        let mut retained = json!({"email": "retained@example.test"});
        if let Some(roles) = roles {
            retained["roles"] = roles;
        }
        stored.insert("p1".into(), retained);
        stored.insert(
            "p2".into(),
            json!({"email": "edited@example.test", "roles": {"attendee": true}}),
        );
        let mut projected = attendees(Some(&stored)).unwrap();
        assert_eq!(projected[0].role, AttendeeRole::Unknown);
        projected[1].name = Some("Guest".into());

        let edited = reconcile_participants(Some(&stored), &projected).unwrap();
        assert_eq!(edited["p1"], stored["p1"]);
        assert_eq!(edited["p2"]["name"], "Guest");

        projected[0].address = CalendarAddress::Email("new@example.test".into());
        projected[0].status = RsvpStatus::NeedsAction;
        assert_eq!(
            reconcile_participants(Some(&stored), &projected),
            Err("JMAP cannot serialize an unknown attendee role")
        );

        projected.remove(0);
        projected[0].role = AttendeeRole::Unknown;
        assert_eq!(
            reconcile_participants(Some(&stored), &projected),
            Err("JMAP cannot serialize an unknown attendee role")
        );
    }
}

#[test]
fn mailto_only_attendees_project_and_can_be_edited_or_removed() {
    let stored = serde_json::from_value(json!({
        "attendee": {
            "calendarAddress": "MAILTO:guest%2Btag@example.test",
            "roles": {"attendee": true},
            "participationStatus": "accepted"
        },
        "owner": {
            "email": null,
            "calendarAddress": "mailto:chair@example.test",
            "roles": {"owner": true}
        },
        "delegate": {"calendarAddress": "urn:example:delegate"},
        "invalid": {"calendarAddress": "mailto:a%0A@example.test"}
    }))
    .unwrap();
    let mut projected = attendees(Some(&stored)).unwrap();
    assert_eq!(projected.len(), 3);
    assert_eq!(
        projected[0].address,
        CalendarAddress::Email("guest+tag@example.test".into())
    );
    assert_eq!(projected[0].status, RsvpStatus::Accepted);
    // The stored map iterates in key order: attendee, delegate, owner.
    assert_eq!(
        projected[2].address,
        CalendarAddress::Email("chair@example.test".into())
    );
    assert_eq!(
        projected[1].address,
        CalendarAddress::Uri("urn:example:delegate".into())
    );

    projected[0].name = Some("Guest".into());
    let edited = reconcile_participants(Some(&stored), &projected).unwrap();
    assert_eq!(edited.len(), stored.len());
    assert_eq!(edited["attendee"]["name"], "Guest");
    assert_eq!(
        edited["attendee"]["calendarAddress"],
        stored["attendee"]["calendarAddress"]
    );
    assert_eq!(edited["delegate"], stored["delegate"]);

    projected.remove(0);
    let edited = reconcile_participants(Some(&stored), &projected).unwrap();
    assert!(!edited.contains_key("attendee"));
    assert_eq!(edited["owner"], stored["owner"]);
    assert_eq!(edited["delegate"], stored["delegate"]);
    assert_eq!(edited["invalid"], stored["invalid"]);
}

/// A participant scheduled at a non-mailto URI is an attendee an Outlook
/// user sees and can remove, matched by that URI even when it also carries a
/// contact email; two such participants sharing one contact email stay
/// distinct, and a new URI attendee is written without inventing an email.
#[test]
fn uri_attendees_project_by_scheduling_address_and_are_editable() {
    let stored: Map<String, Value> = serde_json::from_value(json!({
        "r1": {
            "calendarAddress": "urn:uuid:room-1",
            "email": "office@example.test",
            "name": "Room 1",
            "roles": {"attendee": true},
            "participationStatus": "accepted",
            "x-kept": true
        },
        "r2": {
            "calendarAddress": "urn:uuid:room-2",
            "email": "office@example.test",
            "roles": {"attendee": true},
            "participationStatus": "tentative"
        }
    }))
    .unwrap();
    let mut projected = attendees(Some(&stored)).unwrap();
    assert_eq!(
        projected
            .iter()
            .map(|a| a.address.clone())
            .collect::<Vec<_>>(),
        [
            CalendarAddress::Uri("urn:uuid:room-1".into()),
            CalendarAddress::Uri("urn:uuid:room-2".into()),
        ]
    );
    assert_eq!(projected[0].name.as_deref(), Some("Room 1"));

    projected[0].name = Some("Big room".into());
    projected.remove(1);
    let edited = reconcile_participants(Some(&stored), &projected).unwrap();
    assert_eq!(edited.len(), 1);
    assert_eq!(edited["r1"]["name"], "Big room");
    assert_eq!(edited["r1"]["email"], "office@example.test");
    assert_eq!(edited["r1"]["x-kept"], true);

    projected.push(EventAttendee {
        address: CalendarAddress::Uri("sip:desk@example.test".into()),
        name: None,
        role: AttendeeRole::Required,
        status: RsvpStatus::NeedsAction,
    });
    let edited = reconcile_participants(Some(&stored), &projected).unwrap();
    let added = edited["p0"].as_object().unwrap();
    assert_eq!(added["calendarAddress"], "sip:desk@example.test");
    assert!(!added.contains_key("email"));

    projected[1].address = CalendarAddress::Uri("sip:bad address".into());
    assert!(reconcile_participants(Some(&stored), &projected).is_err());
}

/// A URI participant whose role the shared model cannot carry stays out of
/// the projection and survives an attendee edit, instead of failing the read;
/// a participant with a malformed calendarAddress is never matched by its
/// contact email.
#[test]
fn unprojectable_uri_and_malformed_address_participants_are_kept_aside() {
    let stored: Map<String, Value> = serde_json::from_value(json!({
        "odd": {"calendarAddress": "urn:uuid:odd", "roles": {"example.test:observer": true}},
        "bad": {"calendarAddress": 7, "email": "bad@example.test",
                "roles": {"attendee": true}}
    }))
    .unwrap();
    assert!(attendees(Some(&stored)).unwrap().is_empty());
    let added = EventAttendee {
        address: CalendarAddress::Email("bad@example.test".into()),
        name: None,
        role: AttendeeRole::Required,
        status: RsvpStatus::NeedsAction,
    };
    let edited = reconcile_participants(Some(&stored), &[added]).unwrap();
    assert_eq!(edited["odd"], stored["odd"]);
    assert_eq!(edited["bad"], stored["bad"]);
    assert_eq!(edited["p0"]["calendarAddress"], "mailto:bad@example.test");
    assert_eq!(edited.len(), 3);
}

#[test]
fn recurrence_validation_rejects_unsupported_rrule_parts() {
    let recurrence = EventRecurrence {
        rrule: Some("FREQ=DAILY;BYHOUR=9".to_string()),
        rdate: Vec::new(),
        exdate: Vec::new(),
        recurrence_id: None,
        incomplete: false,
    };

    let create =
        validate_shared_recurrence(&recurrence, None, false, AccountOperation::EventCreate)
            .expect_err("unsupported create recurrence should fail");
    assert!(matches!(
        create.kind(),
        bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventCreate)
    ));

    let update =
        validate_shared_recurrence(&recurrence, None, false, AccountOperation::EventUpdate)
            .expect_err("unsupported update recurrence should fail");
    assert!(matches!(
        update.kind(),
        bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
    ));
}

#[test]
fn recurrence_overrides_read_simple_rdate_and_exdate() {
    let event = jmap_event(json!({
        "id": "e1",
        "recurrenceOverrides": {
            "2026-06-03T12:00:00": {},
            "2026-06-04T12:00:00": {"excluded": true},
            // Only ignored members: still an unmodified added occurrence.
            "2026-06-05T12:00:00": {"excluded": false, "uid": "x"}
        }
    }));
    let classified = classify_overrides(&event).expect("representable overrides");

    assert_eq!(
        classified.rdate,
        vec![
            okey("2026-06-03T12:00:00").into(),
            okey("2026-06-05T12:00:00").into()
        ]
    );
    assert_eq!(classified.exdate, vec![okey("2026-06-04T12:00:00")]);
    assert!(classified.patched.is_empty());
    assert!(!classified.incomplete);
}

/// On an all-day series a midnight override key is the shared bare date, and
/// writes back as midnight; `excludedDates` naming the same day as an excluded
/// override is one exclusion. A key that is no LocalDateTime is dropped and
/// marks the recurrence incomplete rather than failing the series.
#[test]
fn all_day_override_keys_are_dates_and_bad_keys_mark_the_series_incomplete() {
    let event = jmap_event(json!({
        "id": "e1",
        "start": "2026-06-02T00:00:00",
        "showWithoutTime": true,
        "duration": "P1D",
        "recurrenceRules": [{"@type": "RecurrenceRule", "frequency": "daily"}],
        "recurrenceOverrides": {
            "2026-06-03T00:00:00": {"excluded": true},
            "not a key": {"excluded": true}
        },
        "excludedDates": {"2026-06-03T00:00:00": true, "2026-06-04T00:00:00": true}
    }));
    let master = event_from_jmap(event, AccountOperation::EventGet).expect("projects");
    assert_eq!(
        master.recurrence.exdate,
        [okey("2026-06-03"), okey("2026-06-04")]
    );
    assert!(master.recurrence.incomplete);
    let start = EventTime::parse("2026-06-02", None).unwrap();
    let written = recurrence_overrides_from_shared(
        &master.recurrence,
        Some(&start),
        AccountOperation::EventUpdate,
    )
    .expect("writes");
    assert_eq!(
        Value::Object(written),
        json!({
            "2026-06-03T00:00:00": {"excluded": true},
            "2026-06-04T00:00:00": {"excluded": true},
        })
    );
}

/// A gap time and the time after the gap name one instant: two such keys
/// mark the recurrence incomplete.
#[test]
fn aliased_gap_keys_mark_the_series_incomplete() {
    let event = jmap_event(json!({
        "id": "e1",
        "start": "2026-03-28T02:30:00",
        "timeZone": "Europe/Oslo",
        "recurrenceRules": [{"@type": "RecurrenceRule", "frequency": "daily"}],
        "recurrenceOverrides": {
            "2026-03-29T02:30:00": {},
            "2026-03-29T03:30:00": {"excluded": true}
        }
    }));
    let master = event_from_jmap(event, AccountOperation::EventGet).expect("projects");
    assert!(master.recurrence.incomplete);
    // An edited occurrence's key collides the same way.
    let event = jmap_event(json!({
        "id": "e1",
        "start": "2026-03-28T02:30:00",
        "timeZone": "Europe/Oslo",
        "recurrenceRules": [{"@type": "RecurrenceRule", "frequency": "daily"}],
        "recurrenceOverrides": {
            "2026-03-29T02:30:00": {"title": "Moved"},
            "2026-03-29T03:30:00": {"excluded": true}
        }
    }));
    let series = series_from_jmap(event, AccountOperation::EventGet).expect("projects");
    assert!(series.master.recurrence.incomplete);
}

#[test]
fn alerts_project_offset_and_absolute_reminders() {
    let alerts = serde_json::from_value(json!({
        "a1": {
            "@type": "Alert",
            "trigger": {
                "@type": "OffsetTrigger",
                "offset": "-PT15M"
            },
            "action": "display"
        },
        "a2": {
            "@type": "Alert",
            "trigger": {
                "@type": "OffsetTrigger",
                "offset": "PT5M",
                "relativeTo": "end"
            },
            "action": "email"
        },
        "a3": {
            "@type": "Alert",
            "trigger": {
                "@type": "AbsoluteTrigger",
                "when": "2026-06-02T11:00:00Z"
            }
        }
    }))
    .expect("alerts");

    let reminders = reminders_from_alerts(Some(&alerts));

    assert_eq!(reminders.len(), 3);
    assert!(reminders.iter().any(|reminder| reminder.trigger
        == ReminderTrigger::Relative {
            offset: "-PT15M".parse().unwrap(),
            relative_to: ReminderRelativeTo::Start,
        }
        && reminder.action.as_deref() == Some("DISPLAY")));
    assert!(reminders.iter().any(|reminder| reminder.trigger
        == ReminderTrigger::Relative {
            offset: "PT5M".parse().unwrap(),
            relative_to: ReminderRelativeTo::End,
        }
        && reminder.action.as_deref() == Some("EMAIL")));
    assert!(reminders.iter().any(|reminder| reminder.trigger
        == ReminderTrigger::Absolute("2026-06-02T11:00:00Z".parse().unwrap())
        && reminder.action.is_none()));
}

#[test]
fn attendees_read_roles_from_jscalendar_roles() {
    let participants = serde_json::from_value(json!({
        "p1": {
            "email": "required@example.test",
            "roles": {"attendee": true},
            "participationStatus": "accepted"
        },
        "p2": {
            "email": "optional@example.test",
            "roles": {"optional": true}
        },
        "p3": {
            "email": "room@example.test",
            "roles": {"resource": true}
        },
        "p4": {
            "email": "chair@example.test",
            "roles": {"chair": true}
        }
    }))
    .expect("participants");

    let attendees = attendees(Some(&participants)).expect("supported participants");

    assert_eq!(attendees[0].role, AttendeeRole::Required);
    assert_eq!(attendees[1].role, AttendeeRole::Optional);
    assert_eq!(attendees[2].role, AttendeeRole::Resource);
    assert_eq!(attendees[3].role, AttendeeRole::Chair);
    assert_eq!(attendees[0].status, RsvpStatus::Accepted);
}

#[test]
fn participants_write_roles_to_jscalendar_roles() {
    let participants = participants_from_attendees(&[
        EventAttendee {
            address: CalendarAddress::Email("required?tag+info@example.test".to_string()),
            name: None,
            role: AttendeeRole::Required,
            status: RsvpStatus::NeedsAction,
        },
        EventAttendee {
            address: CalendarAddress::Email("room@example.test".to_string()),
            name: None,
            role: AttendeeRole::Resource,
            status: RsvpStatus::Accepted,
        },
    ])
    .expect("participants");

    assert_eq!(
        participants["p0"]["calendarAddress"],
        "mailto:required%3Ftag+info@example.test"
    );
    assert_eq!(
        participants["p0"]["roles"]["attendee"].as_bool(),
        Some(true)
    );
    assert_eq!(
        participants["p1"]["roles"]["resource"].as_bool(),
        Some(true)
    );
    assert_eq!(participants["p0"]["expectReply"].as_bool(), Some(true));
    assert_eq!(participants["p1"]["expectReply"].as_bool(), Some(true));
}

#[test]
fn scheduling_regression_uri_comparison_preserves_non_host_case_and_separators() {
    assert!(same_calendar_address(
        "HTTPS://User@[2001:DB8::1]:443/a/%2E%2e/B//?q=/../#f",
        "https://User@[2001:db8::1]:443/B//?q=/../#f",
    ));
    let address = "https://User@cal.example.test/A//%2F?q=/../#a";
    for different in [
        "https://user@cal.example.test/A//%2F?q=/../#a",
        "https://User@cal.example.test/a//%2F?q=/../#a",
        "https://User@cal.example.test/A/%2F?q=/../#a",
        "https://User@cal.example.test/A///?q=/../#a",
        "https://User@cal.example.test/A//%2F?q=/#a",
        "https://User@cal.example.test/A//%2F?q=/../#A",
        "https://User@cal.example.test:443/A//%2F?q=/../#a",
    ] {
        assert!(!same_calendar_address(address, different), "{different}");
    }
}

#[test]
fn scheduling_regression_attendee_edit_preserves_uri_and_roles() {
    let stored = json!({
        "guest": {
            "calendarAddress": "mailto:guest@example.test",
            "roles": {"required": true, "optional": true}
        },
        "observer": {
            "calendarAddress": "https://CAL.example.test/users/./ada",
            "roles": {"informational": true},
            "participationStatus": "accepted"
        }
    });
    let stored = stored.as_object().unwrap();
    let mut projected = attendees(Some(stored)).unwrap();
    assert_eq!(projected.len(), 2);
    assert_eq!(projected[0].role, AttendeeRole::Required);
    assert_eq!(projected[1].role, AttendeeRole::Informational);
    projected[1].address = CalendarAddress::Uri("https://cal.example.test/users/ada".into());
    projected[1].name = Some("Ada".into());
    let edited = reconcile_participants(Some(stored), &projected).unwrap();
    assert_eq!(edited.len(), 2);
    assert_eq!(edited["observer"]["name"], "Ada");
    assert_eq!(
        edited["observer"]["calendarAddress"],
        stored["observer"]["calendarAddress"]
    );
    assert_eq!(edited["observer"]["roles"], stored["observer"]["roles"]);
    assert_eq!(edited["observer"]["participationStatus"], "accepted");
}

#[test]
fn informational_recipient_copies_without_requesting_a_reply() {
    let stored = json!({
        "p0": {
            "calendarAddress": "mailto:fyi@example.test",
            "roles": {"informational": true},
            "participationStatus": "needs-action",
            "expectReply": false
        }
    });
    let projected = attendees(stored.as_object()).unwrap();
    assert_eq!(projected[0].role, AttendeeRole::Informational);
    let copied = participants_from_attendees(&projected).unwrap();
    assert_eq!(copied["p0"]["roles"], json!({"informational": true}));
    assert_eq!(copied["p0"]["expectReply"], false);
}

#[test]
fn informational_role_edit_switches_the_reply_request() {
    let stored = json!({
        "a": {
            "calendarAddress": "mailto:a@example.test",
            "roles": {"optional": true},
            "participationStatus": "needs-action",
            "expectReply": true
        },
        "b": {
            "calendarAddress": "mailto:b@example.test",
            "roles": {"informational": true},
            "participationStatus": "needs-action",
            "expectReply": false
        }
    });
    let stored = stored.as_object().unwrap();
    let mut projected = attendees(Some(stored)).unwrap();
    projected[0].role = AttendeeRole::Informational;
    projected[1].role = AttendeeRole::Optional;
    let edited = reconcile_participants(Some(stored), &projected).unwrap();
    assert_eq!(edited["a"]["roles"], json!({"informational": true}));
    assert_eq!(edited["a"]["expectReply"], false);
    assert_eq!(edited["b"]["roles"], json!({"optional": true}));
    assert_eq!(edited["b"]["expectReply"], true);
}

#[tokio::test]
async fn scheduling_regression_read_prefers_event_organizer_address() {
    let mut transport = ScriptedQueryTransport::new(Vec::new());
    transport.event_properties.insert(
        "organizerCalendarAddress".into(),
        json!("https://CAL.example.test/users/./ada"),
    );
    transport.event_properties.insert(
        "participants".into(),
        json!({
            "owner": {
                "calendarAddress": "mailto:editor@example.test",
                "name": "Editor",
                "roles": {"owner": true}
            },
            "organizer": {
                "calendarAddress": "https://cal.example.test/users/ada",
                "name": "Ada"
            }
        }),
    );

    let event = get(transport.account(), EventId("one".into()))
        .await
        .unwrap();
    let organizer = event.organizer.unwrap();
    assert_eq!(
        organizer.address,
        CalendarAddress::Uri("https://CAL.example.test/users/./ada".into())
    );
    assert_eq!(organizer.name.as_deref(), Some("Ada"));
}

#[test]
fn unknown_participation_vocabulary_is_not_presented_as_success() {
    let participants = serde_json::from_value(json!({
        "p0": {
            "email": "future@example.test",
            "roles": {"future-role": true},
            "participationStatus": "future-status"
        }
    }))
    .expect("participants");
    assert!(attendees(Some(&participants)).is_err());
}

#[test]
fn scheduling_regression_create_writes_mailbox_organizer() {
    let create = create_payload(&EventCreate {
        calendar_id: CalendarId("cal".to_string()),
        title: None,
        description: None,
        location: None,
        start: time("2026-06-02T12:00:00Z"),
        end: time("2026-06-02T13:00:00Z"),
        status: EventStatus::Confirmed,
        availability: EventAvailability::Busy,
        visibility: EventVisibility::Default,
        organizer: Some(EventOrganizer {
            address: CalendarAddress::Email("owner@example.test".to_string()),
            name: Some("Owner".to_string()),
        }),
        attendees: Vec::new(),
        recurrence: EventRecurrence::default(),
    });

    assert_eq!(
        create.properties["organizerCalendarAddress"],
        "mailto:owner@example.test"
    );
    let participants = create
        .properties
        .get("participants")
        .and_then(Value::as_object)
        .expect("participants");
    assert_eq!(
        participants["owner"]["email"].as_str(),
        Some("owner@example.test")
    );
    assert_eq!(
        participants["owner"]["calendarAddress"],
        "mailto:owner@example.test"
    );
    assert_eq!(
        participants["owner"]["roles"]["owner"].as_bool(),
        Some(true)
    );
}

#[test]
fn scheduling_regression_create_merges_equivalent_uri_organizer() {
    let create = create_payload(&EventCreate {
        calendar_id: CalendarId("cal".into()),
        title: None,
        description: None,
        location: None,
        start: time("2026-06-02T12:00:00Z"),
        end: time("2026-06-02T13:00:00Z"),
        status: EventStatus::Confirmed,
        availability: EventAvailability::Busy,
        visibility: EventVisibility::Default,
        organizer: Some(EventOrganizer {
            address: CalendarAddress::Uri("https://CAL.example.test/users/./ada".into()),
            name: Some("Organizer".into()),
        }),
        attendees: vec![
            EventAttendee {
                address: CalendarAddress::Uri("HTTPS://cal.example.test/users/ada".into()),
                name: Some("Chair".into()),
                role: AttendeeRole::Chair,
                status: RsvpStatus::Accepted,
            },
            EventAttendee {
                address: CalendarAddress::Email("guest@example.test".into()),
                name: None,
                role: AttendeeRole::Required,
                status: RsvpStatus::NeedsAction,
            },
        ],
        recurrence: EventRecurrence::default(),
    });
    assert_eq!(
        create.properties["organizerCalendarAddress"],
        "https://CAL.example.test/users/./ada"
    );
    let participants = create.properties["participants"].as_object().unwrap();
    assert_eq!(participants.len(), 2);
    assert_eq!(participants["p1"]["email"], "guest@example.test");
    let owner = &participants["owner"];
    assert_eq!(owner["roles"], json!({"owner": true, "chair": true}));
    assert_eq!(owner["name"], "Organizer");
    assert_eq!(owner["expectReply"], true);
    assert_eq!(owner["participationStatus"], "accepted");
    let reply = jmap_rsvp_patch_from_participants(
        Some(participants),
        &["https://cal.example.test/users/a/../%61da".into()],
        RsvpStatus::Declined,
    )
    .expect("one scheduling identity for the organizer");
    assert_eq!(
        reply.properties["participants/owner/participationStatus"],
        "declined"
    );
}

#[tokio::test]
async fn a_personal_calendar_rsvp_refuses_an_unmatched_sole_attendee() {
    let transport =
        ScriptedQueryTransport::new(Vec::new()).with_identity("mailto:other@example.test");
    let error = rsvp(
        transport.account(),
        EventId("one".into()),
        RsvpStatus::Accepted,
    )
    .await
    .expect_err("the sole attendee is somebody else");
    assert_eq!(
        error.kind(),
        &bifrost_types::AccountErrorKind::Unsupported(AccountOperation::EventRsvp)
    );
    assert!(
        transport
            .calls()
            .iter()
            .all(|(method, _)| method != "CalendarEvent/set")
    );
}

/// BITES delegate selection. On a colleague's calendar the participant
/// answered for is the one whose `calendarAddress` is the owner's identity -
/// not the signed-in user, not a participant whose `email` merely names the
/// owner's mailbox, and never a sole-attendee guess.
#[test]
fn a_delegate_rsvp_answers_for_the_identity_matched_by_calendar_address() {
    let participants: Map<String, Value> = serde_json::from_value(json!({
        "me": {
            "email": "me@example.test",
            "calendarAddress": "mailto:me@example.test",
            "roles": {"attendee": true}
        },
        "boss": {
            "email": "other@example.test",
            "calendarAddress": "MAILTO:Boss@EXAMPLE.test",
            "roles": {"attendee": true}
        },
        "lookalike": {
            "email": "Boss@example.test",
            "calendarAddress": "mailto:scheduler@example.test",
            "roles": {"attendee": true}
        }
    }))
    .expect("participants");
    let identities = ["mailto:Boss@example.test".to_string()];
    let patch =
        jmap_rsvp_patch_from_participants(Some(&participants), &identities, RsvpStatus::Accepted)
            .expect("the owner's participant");
    assert_eq!(
        patch
            .properties
            .get("participants/boss/participationStatus")
            .and_then(Value::as_str),
        Some("accepted")
    );

    // Percent-encoded unreserved characters are the characters themselves.
    assert!(same_calendar_address(
        "mailto:%42oss@example.test",
        "MAILTO:Boss@EXAMPLE.test"
    ));
    assert!(same_calendar_address("mailto:a%2fb@x", "mailto:a%2Fb@x"));
    assert!(!same_calendar_address("mailto:a%2Fb@x", "mailto:a/b@x"));

    // The local part keeps its case: `boss@` is another mailbox.
    let error = jmap_rsvp_patch_from_participants(
        Some(&participants),
        &["mailto:boss@example.test".to_string()],
        RsvpStatus::Accepted,
    )
    .expect_err("no participant is that identity");
    assert!(error.contains("no participant"), "{error}");

    // No identity at all is a refusal, not the sole-attendee fallback.
    let sole: Map<String, Value> = serde_json::from_value(json!({
        "p1": {"email": "x@example.test", "calendarAddress": "mailto:x@example.test"}
    }))
    .expect("participants");
    assert!(jmap_rsvp_patch_from_participants(Some(&sole), &[], RsvpStatus::Accepted).is_err());
}

#[test]
fn scheduling_identity_mailto_headers() {
    assert!(!same_calendar_address(
        "mailto:ada@example.test?subject=FOO",
        "mailto:ada@example.test?subject=foo"
    ));
    assert!(same_calendar_address(
        "mailto:ada@EXAMPLE.test?subject=Meet%40Noon",
        "MAILTO:ada@example.test?subject=Meet%40Noon"
    ));
    assert!(same_calendar_address(
        "mailto:ada@EXAMPLE.test,bea@EXAMPLE.test?cc=copy@other.test",
        "mailto:ada@example.test,bea@example.test?cc=copy@other.test"
    ));
    assert!(!same_calendar_address(
        "mailto:ada@example.test,Bea@example.test",
        "mailto:ada@example.test,bea@example.test"
    ));
}

#[test]
fn create_payload_does_not_synthesize_uid() {
    let create = create_payload(&EventCreate {
        calendar_id: CalendarId("cal".to_string()),
        title: Some("Planning".to_string()),
        description: None,
        location: None,
        start: time("2026-06-02T12:00:00Z"),
        end: time("2026-06-02T13:00:00Z"),
        status: EventStatus::Tentative,
        availability: EventAvailability::Busy,
        visibility: EventVisibility::Default,
        organizer: None,
        attendees: Vec::new(),
        recurrence: EventRecurrence::default(),
    });

    assert!(!create.properties.contains_key("uid"));
    assert!(create.properties.contains_key("calendarIds"));
    assert_eq!(create.properties.get("status"), Some(&json!("tentative")));
}

#[test]
fn visibility_maps_to_and_from_jscalendar_privacy() {
    assert_eq!(visibility(Some("public")), EventVisibility::Public);
    assert_eq!(visibility(Some("private")), EventVisibility::Private);
    assert_eq!(visibility(Some("secret")), EventVisibility::Confidential);
    assert_eq!(jmap_visibility(EventVisibility::Confidential), "secret");

    let patch = patch_with_patch_context(
        &EventPatch {
            visibility: Some(EventVisibility::Private),
            status: Some(EventStatus::Cancelled),
            ..EventPatch::default()
        },
        AccountOperation::EventUpdate,
    )
    .expect("patch");
    assert_eq!(patch.properties.get("privacy"), Some(&json!("private")));
    assert_eq!(patch.properties.get("status"), Some(&json!("cancelled")));
}

#[test]
fn create_payload_writes_privacy() {
    let create = create_payload(&EventCreate {
        calendar_id: CalendarId("cal".to_string()),
        title: None,
        description: None,
        location: None,
        start: time("2026-06-02T12:00:00Z"),
        end: time("2026-06-02T13:00:00Z"),
        status: EventStatus::Confirmed,
        availability: EventAvailability::Busy,
        visibility: EventVisibility::Confidential,
        organizer: None,
        attendees: Vec::new(),
        recurrence: EventRecurrence::default(),
    });

    assert_eq!(create.properties.get("privacy"), Some(&json!("secret")));
}

#[test]
fn create_payload_writes_recurrence_rules_as_objects() {
    let create = create_payload(&EventCreate {
        calendar_id: CalendarId("cal".to_string()),
        title: None,
        description: None,
        location: None,
        start: time("2026-06-02T12:00:00Z"),
        end: time("2026-06-02T13:00:00Z"),
        status: EventStatus::Confirmed,
        availability: EventAvailability::Busy,
        visibility: EventVisibility::Default,
        organizer: None,
        attendees: Vec::new(),
        recurrence: EventRecurrence {
            rrule: Some("FREQ=DAILY;COUNT=2".to_string()),
            rdate: vec![okey("2026-06-03T12:00:00").into()],
            exdate: vec![okey("2026-06-04T12:00:00")],
            recurrence_id: None,
            incomplete: false,
        },
    });

    let rule = &create.properties["recurrenceRule"];
    assert_eq!(rule["frequency"].as_str(), Some("daily"));
    assert_eq!(rule["count"].as_u64(), Some(2));
    assert_eq!(
        create.properties["recurrenceOverrides"]["2026-06-03T12:00:00"],
        json!({})
    );
    assert_eq!(
        create.properties["recurrenceOverrides"]["2026-06-04T12:00:00"]["excluded"].as_bool(),
        Some(true)
    );
}

#[test]
fn calendar_event_rights_come_from_the_write_rights_not_may_delete() {
    assert!(!rights_can_write_events(None));
    let rights =
        |write_all: Option<bool>, write_own: Option<bool>, delete: Option<bool>| CalendarRights {
            may_read_free_busy: Some(true),
            may_read_items: Some(true),
            may_write_all: write_all,
            may_write_own: write_own,
            may_update_private: None,
            may_rsvp: None,
            may_share: None,
            may_delete: delete,
        };
    // A writer share: event writes, but not the right to delete the calendar.
    let writer = calendar_from_jmap(
        serde_json::from_value(json!({
            "id": "team",
            "myRights": {"mayWriteAll": true, "mayWriteOwn": true, "mayDelete": false}
        }))
        .expect("calendar"),
    )
    .expect("listed calendar");
    assert!(writer.can_create_events && writer.can_update_events && writer.can_delete_events);
    // An own-only grant: a `false` mayWriteAll must not mask mayWriteOwn.
    assert!(rights_can_write_events(Some(&rights(
        Some(false),
        Some(true),
        Some(false)
    ))));
    assert!(rights_can_write_events(Some(&rights(
        None,
        Some(true),
        None
    ))));
    // Calendar deletion alone grants no event write.
    assert!(!rights_can_write_events(Some(&rights(
        Some(false),
        Some(false),
        Some(true)
    ))));
    assert!(!rights_can_write_events(Some(&rights(None, None, None))));
}

/// RFC 8984 section 1.4.6 across the Oslo spring-forward on 2026-03-29:
/// whole days move the wall clock, the time part is exact elapsed time.
#[test]
fn zoned_durations_add_days_to_the_wall_clock_and_time_exactly() {
    let oslo = Some("Europe/Oslo");
    for (start, duration, end) in [
        // 11 elapsed hours across the gap end at 08:00, not 07:00.
        ("2026-03-28T20:00:00", "PT11H", "2026-03-29T08:00:00"),
        ("2026-03-28T00:30:00", "PT27H", "2026-03-29T04:30:00"),
        // A whole day keeps the wall clock.
        ("2026-03-28T20:00:00", "P1D", "2026-03-29T20:00:00"),
        // Day first on the wall clock, then the exact hour.
        ("2026-03-28T01:30:00", "P1DT1H", "2026-03-29T03:30:00"),
    ] {
        assert_eq!(
            end_from_start_duration(start, duration, false, oslo).as_deref(),
            Some(end),
            "{start} + {duration}"
        );
    }
    // Floating: no zone, civil arithmetic.
    assert_eq!(
        end_from_start_duration("2026-03-28T20:00:00", "PT11H", false, None).as_deref(),
        Some("2026-03-29T07:00:00")
    );

    let zoned = |value: &str| EventTime::from_observed(value, Some("Europe/Oslo".into()));
    let op = AccountOperation::EventCreate;
    for (start, end, duration) in [
        ("2026-03-28T20:00:00", "2026-03-29T08:00:00", "PT39600S"),
        ("2026-03-28T00:30:00", "2026-03-29T04:30:00", "P1DT10800S"),
        ("2026-03-28T20:00:00", "2026-03-29T20:00:00", "P1D"),
        ("2026-06-02T12:00:00", "2026-06-02T13:30:00", "PT5400S"),
    ] {
        let written = event_duration(&zoned(start), &zoned(end), false, op).expect("duration");
        assert_eq!(written, duration, "{start} to {end}");
        assert_eq!(
            end_from_start_duration(start, written.as_str(), false, oslo).as_deref(),
            Some(end),
            "round trip {start} to {end}"
        );
    }
    // Each bound is resolved in its own zone: noon Oslo to noon New York.
    let new_york = EventTime::from_observed("2026-06-02T12:00:00", Some("America/New_York".into()));
    assert_eq!(
        event_duration(&zoned("2026-06-02T12:00:00"), &new_york, false, op).expect("cross zone"),
        "PT21600S"
    );
    // Ordered by instant: 02:45 in the gap resolves to 03:45, after 03:15.
    assert_eq!(
        event_duration(
            &zoned("2026-03-29T03:15:00"),
            &zoned("2026-03-29T02:45:00"),
            false,
            op
        )
        .expect("gap end"),
        "PT1800S"
    );
    // A fold across midnight: the end is still 2009-10-31 in both written
    // zones, yet one whole day of St. John's wall clock fits before it.
    assert_eq!(
        event_duration(
            &EventTime::from_observed("2009-10-31T00:00:00", Some("America/St_Johns".into())),
            &EventTime::from_observed("2009-10-31T23:00:00", Some("America/New_York".into())),
            false,
            op
        )
        .expect("fold seed"),
        "P1DT1800S"
    );
    let error = event_duration(&time("2026-06-02T12:00:00"), &new_york, false, op)
        .expect_err("floating start, zoned end");
    assert_malformed_field(&error, "end");
}
/// BITES the fall-back end: Oslo 02:45 plus PT30M ends in the SECOND 02:15,
/// and the projection carries that instant, so the pair measures back to
/// thirty minutes instead of being refused as backwards. An echo of the read
/// writes no time field at all, a genuine edit still does, and a start that
/// carries the second pass is refused like an explicit one.
#[test]
fn a_fall_back_end_survives_a_read_modify_write() {
    let op = AccountOperation::EventUpdate;
    let fold = jmap_event(json!({
        "id": "e1",
        "start": "2026-10-25T02:45:00",
        "timeZone": "Europe/Oslo",
        "duration": "PT30M"
    }));
    let read = series_from_jmap(fold, op).expect("series").master;
    let end = read.end.clone().expect("end");
    assert_eq!(
        end.local_datetime(),
        Some("2026-10-25T02:15:00".parse().unwrap())
    );
    assert_eq!(
        end.resolved_instant(),
        Some("2026-10-25T01:15:00Z".parse().unwrap())
    );
    assert_eq!(
        event_duration(&read.start, &end, false, op).expect("fold pair"),
        "PT1800S"
    );

    let day = jmap_event(json!({
        "id": "e2",
        "start": "2026-10-24T12:00:00",
        "timeZone": "Europe/Oslo",
        "duration": "PT24H"
    }));
    let read = series_from_jmap(day.clone(), op).expect("series").master;
    let echo = EventPatch {
        start: Some(read.start.clone()),
        end: read.end.clone(),
        ..EventPatch::default()
    };
    let built =
        jmap_patch_from_event_patch(&echo, &event_context_from_patch(&echo, Some(&day)), op)
            .expect("echo");
    for name in ["start", "timeZone", "duration"] {
        assert!(!built.properties.contains_key(name), "{name}");
    }
    // Bounds rebuilt from their wall clock and zone are the same echo: the
    // stored PT24H is not re-encoded as P1D.
    let ordinary = jmap_event(json!({
        "id": "e3",
        "start": "2026-06-01T12:00:00",
        "timeZone": "Europe/Oslo",
        "duration": "PT24H"
    }));
    let rebuilt = EventPatch {
        start: Some(EventTime::from_observed(
            "2026-06-01T12:00:00",
            Some("Europe/Oslo".into()),
        )),
        end: Some(EventTime::from_observed(
            "2026-06-02T12:00:00",
            Some("Europe/Oslo".into()),
        )),
        ..EventPatch::default()
    };
    let built = jmap_patch_from_event_patch(
        &rebuilt,
        &event_context_from_patch(&rebuilt, Some(&ordinary)),
        op,
    )
    .expect("rebuilt echo");
    assert!(!built.properties.contains_key("duration"));
    let mut moved = echo.clone();
    moved.start = Some(EventTime::from_observed(
        "2026-10-24T13:00:00",
        Some("Europe/Oslo".into()),
    ));
    let built =
        jmap_patch_from_event_patch(&moved, &event_context_from_patch(&moved, Some(&day)), op)
            .expect("edit");
    assert!(built.properties.contains_key("duration"));

    let second_pass = EventTime::zoned_at(
        "2026-10-25T02:15:00".parse().unwrap(),
        "Europe/Oslo",
        "2026-10-25T01:15:00Z".parse().unwrap(),
    );
    assert!(jmap_time_from_shared(&second_pass, false, op).is_err());
}

/// An explicit-instant start pairs with a zoned end in a known zone, and an
/// end in a zone nobody knows is not measured against a known start.
#[test]
fn mixed_time_shapes_are_measured_on_one_basis() {
    let op = AccountOperation::EventUpdate;
    let start = EventTime::from_observed("2026-06-02T10:00:00+00:00", Some("Europe/Oslo".into()));
    let end = EventTime::from_observed("2026-06-02T13:00:00", Some("Europe/Oslo".into()));
    assert_eq!(
        event_duration(&start, &end, false, op).expect("mixed"),
        "PT3600S"
    );
    // An explicit start naming no zone has no clock a floating end is in.
    let error = event_duration(
        &time("2026-06-02T12:00:00+02:00"),
        &time("2026-06-02T13:00:00"),
        false,
        op,
    )
    .expect_err("floating end beside an explicit start");
    assert_malformed_field(&error, "end");
    let office = EventTime::from_observed("2026-06-02T13:00:00", Some("Custom/Office".into()));
    let error = event_duration(&end, &office, false, op).expect_err("no common basis");
    assert_malformed_field(&error, "end");
    // The same unknown zone keeps each value's own clock.
    let office_start =
        EventTime::from_observed("2026-06-02T12:00:00", Some("Custom/Office".into()));
    assert_eq!(
        event_duration(&office_start, &office, false, op).expect("civil"),
        "PT3600S"
    );
}

#[test]
fn invalid_recurrence_is_malformed_before_provider_projection() {
    for text in [
        "FREQ=DAILY;COUNT=0",
        "FREQ=DAILY;INTERVAL=0",
        "FREQ=DAILY;FREQ=WEEKLY",
        "FREQ=DAILY;BYDAY=1MO",
    ] {
        let recurrence = EventRecurrence {
            rrule: Some(text.into()),
            ..Default::default()
        };
        let error =
            validate_shared_recurrence(&recurrence, None, false, AccountOperation::EventCreate)
                .expect_err("shared grammar must refuse malformed rules");
        assert_malformed_field(&error, "recurrence.rrule");
    }
}

#[test]
fn fractional_duration_survives_the_conversion_boundary() {
    let duration = event_duration(
        &time("2026-06-02T12:00:00Z"),
        &time("2026-06-02T12:00:00.125Z"),
        false,
        AccountOperation::EventCreate,
    )
    .unwrap();
    assert_eq!(duration, "PT0.125S");
    assert_eq!(
        end_from_start_duration("2026-06-02T12:00:00", "PT1H1.10S", false, Some("Etc/UTC"))
            .as_deref(),
        Some("2026-06-02T13:00:01.1")
    );
    assert_eq!(
        end_from_start_duration("2026-06-02T12:00:00", duration.as_str(), false, None).unwrap(),
        "2026-06-02T12:00:00.125"
    );
}

#[test]
fn malformed_server_duration_is_not_a_zero_length_event() {
    for duration in ["PT1H2H", "PT1\u{e9}"] {
        let raw: JmapCalendarEvent = serde_json::from_value(json!({
            "id": "e1", "start": "2026-06-02T12:00:00", "duration": duration
        }))
        .unwrap();
        let error = event_from_jmap(raw, AccountOperation::EventGet).unwrap_err();
        assert!(matches!(
            error.kind(),
            AccountErrorKind::Protocol(bifrost_types::ProtocolErrorKind::ParseFailed)
        ));
    }
}

fn partial_rule() -> RecurrenceEdit {
    RecurrenceEdit::Rule("FREQ=MONTHLY;COUNT=3".parse().expect("rule"))
}

fn partial_end(until: &str) -> RecurrenceEdit {
    let rule: bifrost_types::calendar::RecurrenceRule =
        format!("FREQ=DAILY;UNTIL={until}").parse().expect("rule");
    RecurrenceEdit::End(
        bifrost_types::calendar::RecurrenceEnd::until(rule.until().expect("cutoff")).expect("end"),
    )
}

#[tokio::test]
async fn partial_recurrence_updates_pin_the_snapshot_and_keep_native_dates() {
    use bifrost_types::calendar::RecurrenceEnd;

    let native_rule = json!({
        "@type": "RecurrenceRule", "frequency": "daily",
        "byHour": [15], "x:serverMember": {"value": true}, "until": "2026-07-01T10:00:00"
    });
    for (property, stored_rule) in [
        ("recurrenceRule", native_rule.clone()),
        ("recurrenceRules", json!([native_rule])),
    ] {
        let mut transport = ScriptedQueryTransport::new(Vec::new())
            .with_origin()
            .with_overrides(json!({"unreadable key": {"excluded": true}}));
        transport.event_properties = serde_json::from_value(json!({
            (property): stored_rule,
            "excludedDates": {"2026-06-05T09:00:00": true},
            "timeZone": "Europe/Oslo",
            "showWithoutTime": true
        }))
        .expect("properties");
        for (edit, expected_rule) in [
            (
                partial_rule(),
                json!({"@type": "RecurrenceRule", "frequency": "monthly", "count": 3}),
            ),
            (
                RecurrenceEdit::End(RecurrenceEnd::never()),
                json!({
                    "@type": "RecurrenceRule", "frequency": "daily",
                    "byHour": [15], "x:serverMember": {"value": true}
                }),
            ),
            (
                RecurrenceEdit::End(RecurrenceEnd::count(7).expect("count")),
                json!({
                    "@type": "RecurrenceRule", "frequency": "daily",
                    "byHour": [15], "x:serverMember": {"value": true}, "count": 7
                }),
            ),
            (
                partial_end("20260703"),
                json!({
                    "@type": "RecurrenceRule", "frequency": "daily",
                    "byHour": [15], "x:serverMember": {"value": true},
                    "until": "2026-07-03T23:59:59.999999999"
                }),
            ),
            (
                partial_end("20260703T150000Z"),
                json!({
                    "@type": "RecurrenceRule", "frequency": "daily",
                    "byHour": [15], "x:serverMember": {"value": true}, "until": "2026-07-03T17:00:00"
                }),
            ),
        ] {
            update(
                transport.account(),
                EventId("one".into()),
                EventPatch {
                    recurrence: Some(edit),
                    ..Default::default()
                },
            )
            .await
            .expect("guarded edit");
            let calls = transport.calls();
            let [(get, _), (set, args)] = &calls[calls.len() - 2..] else {
                panic!("expected a read and a write");
            };
            assert_eq!(get, "CalendarEvent/get");
            assert_eq!(set, "CalendarEvent/set");
            assert_eq!(args["ifInState"], "s1");
            let wire_rule = if property == "recurrenceRules" {
                json!([expected_rule])
            } else {
                expected_rule
            };
            assert_eq!(args["update"]["one"], json!({(property): wire_rule}));
        }
    }
}

/// A fetched split-off row (native id, stored `recurrenceId`) has no
/// schedule of its own: every recurrence edit is refused after the read,
/// before any write, scoped to the row; a malformed key counts too.
#[tokio::test]
async fn every_recurrence_edit_on_a_split_off_row_is_refused_before_write() {
    for recurrence_id in [json!("2026-06-01T09:00:00"), json!("not a key")] {
        let mut transport = ScriptedQueryTransport::new(Vec::new()).with_origin();
        transport.event_properties = serde_json::from_value(json!({
            "recurrenceId": recurrence_id,
            "timeZone": "Europe/Oslo"
        }))
        .expect("properties");
        for edit in [
            RecurrenceEdit::Set(EventRecurrence {
                rrule: Some("FREQ=DAILY".into()),
                ..EventRecurrence::default()
            }),
            RecurrenceEdit::Clear,
            partial_rule(),
            partial_end("20260703"),
        ] {
            let error = update(
                transport.account(),
                EventId("one".into()),
                EventPatch {
                    recurrence: Some(edit),
                    ..Default::default()
                },
            )
            .await
            .expect_err("split-off recurrence edit");
            assert!(matches!(error.kind(), AccountErrorKind::Unsupported(_)));
            assert!(matches!(
                error.scope(),
                Some(bifrost_types::ErrorScope::Event { .. })
            ));
        }
        assert!(
            transport
                .calls()
                .iter()
                .all(|(method, _)| method == "CalendarEvent/get")
        );
    }
}

#[test]
fn partial_recurrence_refuses_unsafe_snapshots_and_clock_edits() {
    let operation = AccountOperation::EventUpdate;
    let daily = json!({"frequency": "daily"});
    let encode = |properties: Value, patch: EventPatch| {
        let current = jmap_event(properties);
        jmap_patch_from_event_patch(
            &patch,
            &event_context_from_patch(&patch, Some(&current)),
            operation,
        )
    };
    let patch = |edit| EventPatch {
        recurrence: Some(edit),
        ..Default::default()
    };
    for (key, value) in [
        ("recurrenceRule", daily.clone()),
        ("recurrenceRules", json!([daily, daily])),
        ("recurrenceRules", json!([null])),
        ("recurrenceRules", json!({})),
        ("excludedRecurrenceRules", json!([daily])),
        ("excludedRecurrenceRules", json!({})),
        ("recurrenceOverrides", json!([])),
        ("excludedDates", json!([])),
    ] {
        for edit in [partial_rule(), partial_end("20260703")] {
            let mut stored = json!({"recurrenceRules": [daily]});
            stored[key] = value.clone();
            assert_eq!(
                *encode(stored, patch(edit)).expect_err(key).kind(),
                AccountErrorKind::Unsupported(operation)
            );
        }
    }
    assert!(encode(json!({}), patch(partial_end("20260703"))).is_err());
    assert!(encode(json!({}), patch(partial_rule())).is_ok());

    for edit in [partial_rule(), partial_end("20260703")] {
        for (start, is_all_day) in [
            (Some(time("2026-06-01T09:00:00")), None),
            (None, Some(false)),
        ] {
            let mut patch = patch(edit.clone());
            patch.end = start.as_ref().map(|_| time("2026-06-01T10:00:00"));
            patch.start = start;
            patch.is_all_day = is_all_day;
            assert!(
                encode(
                    json!({
                        "start": "2026-06-01T09:00:00", "duration": "PT1H",
                        "recurrenceRules": [daily], "excludedDates": {"unreadable": true}
                    }),
                    patch.clone()
                )
                .is_err()
            );
            assert_eq!(encode(json!({
                "start": "2026-06-01T09:00:00", "duration": "PT1H", "recurrenceRules": [daily]
            }), patch).is_ok(), matches!(edit, RecurrenceEdit::Rule(_)));
        }
    }
}

#[tokio::test]
async fn partial_recurrence_rejects_folds_gaps_and_rebased_occurrences_before_write() {
    for (edit, overrides) in [
        (partial_end("20261025T003000Z"), json!({})),
        (partial_end("20261025T013000Z"), json!({})),
        (partial_end("20260329T023000"), json!({})),
        (
            partial_end("20260703"),
            json!({"2026-06-02T09:00:00": {"title": "Moved"}}),
        ),
        (
            partial_rule(),
            json!({"2026-06-02T09:00:00": {"title": "Moved"}}),
        ),
    ] {
        let mut transport = ScriptedQueryTransport::new(Vec::new())
            .with_origin()
            .with_overrides(overrides);
        transport.event_properties = serde_json::from_value(json!({
            "recurrenceRules": [{"frequency": "daily"}], "timeZone": "Europe/Oslo"
        }))
        .expect("properties");
        let error = update(
            transport.account(),
            EventId("one".into()),
            EventPatch {
                recurrence: Some(edit),
                ..Default::default()
            },
        )
        .await
        .expect_err("unsafe cutoff or edited occurrence");
        assert_eq!(
            *error.kind(),
            AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        assert_eq!(transport.calls().len(), 1);
        assert_eq!(transport.calls()[0].0, "CalendarEvent/get");
    }
}

#[test]
fn partial_recurrence_rule_cutoff_uses_the_authored_clock() {
    let current = jmap_event(json!({
        "start": "2026-06-01T09:00:00", "timeZone": "Europe/Oslo",
        "duration": "PT1H", "recurrenceRules": [{"frequency": "daily"}]
    }));
    let edit = |until| EventPatch {
        start: Some(EventTime::from_observed(
            "2026-06-01T09:00:00",
            Some("America/New_York".into()),
        )),
        end: Some(EventTime::from_observed(
            "2026-06-01T10:00:00",
            Some("America/New_York".into()),
        )),
        recurrence: Some(RecurrenceEdit::Rule(
            format!("FREQ=WEEKLY;UNTIL={until}").parse().expect("rule"),
        )),
        ..Default::default()
    };
    for (until, expected) in [
        ("20260703T150000Z", "2026-07-03T11:00:00"),
        ("20260703", "2026-07-03T23:59:59.999999999"),
    ] {
        let patch = edit(until);
        let encoded = jmap_patch_from_event_patch(
            &patch,
            &event_context_from_patch(&patch, Some(&current)),
            AccountOperation::EventUpdate,
        )
        .expect("replacement on the new clock");
        assert_eq!(encoded.properties["timeZone"], "America/New_York");
        assert_eq!(encoded.properties["recurrenceRules"][0]["until"], expected);
    }
    for all_day in [false, true] {
        assert_eq!(
            ical_until_from_jmap(
                "2026-07-03T23:59:59.999999999",
                "2026-06-01T09:00:00",
                all_day,
                Some("America/New_York")
            )
            .expect("end of day carries the cutoff date"),
            "20260703",
        );
    }
}

#[test]
fn organizer_requires_an_enabled_owner_role() {
    let participants = json!({
        "a": {"roles": {"owner": false}, "email": "disabled@example.test"},
        "b": {"roles": {"owner": true}, "email": "organizer@example.test"}
    });
    assert_eq!(
        organizer(None, participants.as_object())
            .expect("organizer")
            .address,
        CalendarAddress::Email("organizer@example.test".into())
    );
    // An owner with no scheduling address is not offered as an organizer
    // with an empty address.
    let participants = json!({"a": {"roles": {"owner": true}, "name": "Nobody"}});
    assert_eq!(organizer(None, participants.as_object()), None);
}

#[tokio::test]
async fn received_invitation_allows_only_personal_edits() {
    let key = "2026-06-08T09:00:00";
    for id in ["one".to_string(), format!("one#{key}")] {
        let transport = ScriptedQueryTransport::new(Vec::new())
            .with_overrides(json!({key: {"title": "Original"}}));
        let patch = EventPatch {
            title: Some(Some("Renamed".into())),
            availability: Some(bifrost_types::EventAvailability::Free),
            ..Default::default()
        };
        let error = update(transport.account(), EventId(id.clone()), patch)
            .await
            .expect_err("organizer-only field refuses the whole edit");
        assert_eq!(
            error.kind(),
            &AccountErrorKind::Unsupported(AccountOperation::EventUpdate)
        );
        assert_eq!(
            error.scope(),
            Some(&bifrost_types::ErrorScope::Event {
                id: EventId(pq(&id)),
            })
        );
        assert!(sent_set(&transport).is_none());

        update(
            transport.account(),
            EventId(id.clone()),
            EventPatch {
                availability: Some(bifrost_types::EventAvailability::Free),
                ..Default::default()
            },
        )
        .await
        .expect("personal availability is writable");
        let set = sent_set(&transport).expect("guarded update");
        assert_eq!(set["ifInState"], "s1");
        let update = &set["update"]["one"];
        let edits = if id.contains('#') {
            &update[format!("recurrenceOverrides/{key}")]
        } else {
            update
        };
        assert_eq!(edits["freeBusyStatus"], "free");
    }
}

#[tokio::test]
async fn ignored_override_address_cannot_change_projection_or_rsvp() {
    let key = "2026-06-08T09:00:00";
    let mut transport = ScriptedQueryTransport::new(Vec::new()).with_overrides(json!({
        key: {
            "title": "Moved",
            "participants/p~1~01/calendarAddress": "mailto:wrong@example.test",
            "participants/p1/calendarAddress": "mailto:wrong@example.test",
            "participants/p1/calendarAddress/invalid": true,
            "organizerCalendarAddress": "mailto:wrong@example.test"
        }
    }));
    transport.event_properties.insert(
        "participants".into(),
        json!({
            "p1": {"calendarAddress": "mailto:attendee@example.test", "roles": {"attendee": true}}
        }),
    );
    let id = EventId(format!("one#{key}"));
    let projected = get(transport.account(), id.clone())
        .await
        .expect("occurrence");
    assert_eq!(projected.title.as_deref(), Some("Moved"));
    assert_eq!(
        projected.attendees[0].address.email(),
        Some("attendee@example.test")
    );
    rsvp(transport.account(), id, RsvpStatus::Declined)
        .await
        .expect("the inherited participant can answer");
    let set = sent_set(&transport).expect("reply");
    assert_eq!(set["sendSchedulingMessages"], true);
    assert_eq!(
        set["update"]["one"][format!("recurrenceOverrides/{key}")],
        json!({
            "title": "Moved",
            "participants/p1/participationStatus": "declined"
        })
    );
    assert!(
        compose_override(
            &Map::new(),
            json!({
                "participants/p~1~01/calendarAddress": "mailto:wrong@example.test"
            })
            .as_object()
            .unwrap()
        )
        .is_err()
    );
}

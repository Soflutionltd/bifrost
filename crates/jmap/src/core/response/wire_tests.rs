use crate::Error;
use crate::core::get::GetResponse;
use crate::core::response::Response;
use crate::core::test_support::*;
use serde_json::json;

#[test]
fn response_get_extracts_typed_result() {
    let raw_json = json!({
        "sessionState": "abc",
        "methodResponses": [
            ["Test/get", {
                "accountId": "A1",
                "state": "s1",
                "list": [{"id": "t1", "name": "hello"}],
                "notFound": []
            }, "s0"]
        ]
    });

    let mut response: Response = serde_json::from_value(raw_json).unwrap();
    let handle = make_handle::<TestGet>("s0");
    let result: GetResponse<TestObj> = response.get(&handle).unwrap();

    assert_eq!(result.state(), "s1");
    assert_eq!(result.list().len(), 1);
    assert_eq!(result.list()[0].name.as_deref(), Some("hello"));
}

/// A malformed `createdIds` never fails the envelope: the one entry a caller
/// reads is judged alone, and a repeated key with different values is
/// malformed rather than collapsed last-wins.
#[test]
fn created_ids_entries_are_judged_without_failing_the_envelope() {
    use super::CreatedId;
    let read = |created: &str| {
        let body = format!(r#"{{"sessionState":"s","methodResponses":[],"createdIds":{created}}}"#);
        serde_json::from_str::<Response>(&body)
            .expect("the envelope decodes whatever createdIds holds")
            .created_id("c0")
    };
    assert_eq!(read(r#"{"c0":"A","c1":"B"}"#), CreatedId::Named("A".into()));
    assert_eq!(read(r#"{"c1":"B"}"#), CreatedId::Absent);
    assert_eq!(read("null"), CreatedId::Absent);
    assert_eq!(read(r#"{"c0":"A","c0":"A"}"#), CreatedId::Named("A".into()));
    assert_eq!(read(r#"{"c0":"A","c0":"B"}"#), CreatedId::Malformed);
    assert_eq!(read(r#"{"c0":42}"#), CreatedId::Malformed);
    assert_eq!(read(r#"{"c0":""}"#), CreatedId::Malformed);
    assert_eq!(read("[]"), CreatedId::Unattributable);
    assert_eq!(read("\"c0\""), CreatedId::Unattributable);
    assert_eq!(read(r#"{"c0":"a\u001fb"}"#), CreatedId::Malformed);
    // A malformed entry beside the one read does not taint it.
    assert_eq!(read(r#"{"c0":"A","c1":42}"#), CreatedId::Named("A".into()));
}

/// The RFC 8887 WebSocket door cannot deserialize a frame straight into
/// `Response` - the frame carries `@type` and `requestId` beside the
/// envelope fields - so it decodes the `methodResponses` array through
/// `Response::from_frame_parts`. That path must produce exactly what the
/// HTTP envelope produces: typed extraction on a success entry, and the
/// `"error"` method name split into a `MethodError` rather than handed
/// out as data.
#[test]
fn frame_parts_decode_into_the_same_response_the_envelope_produces() {
    let method_responses = serde_json::value::RawValue::from_string(
        r#"[["Test/get",{"accountId":"A1","state":"s1","list":[{"id":"t1","name":"hello"}],"notFound":[]},"s0"],
            ["error",{"type":"unknownMethod"},"s1"]]"#
            .to_string(),
    )
    .unwrap();

    let mut response = Response::from_frame_parts(
        &method_responses,
        Some(super::CreatedIds::new(
            serde_json::value::RawValue::from_string(r#"{"k":"v"}"#.to_string()).unwrap(),
        )),
        "abc".into(),
    )
    .unwrap();

    assert_eq!(response.session_state(), "abc");
    assert_eq!(
        response.created_id("k"),
        super::CreatedId::Named("v".to_string())
    );

    let result: GetResponse<TestObj> = response.get(&make_handle::<TestGet>("s0")).unwrap();
    assert_eq!(result.list()[0].name.as_deref(), Some("hello"));

    let err = response.get(&make_handle::<TestGet>("s1")).unwrap_err();
    assert!(
        matches!(err, Error::Method(_)),
        "an `error` entry must stay a method error, got {err:?}"
    );
}

/// A `methodResponses` array that is not an array of call triples is a
/// decode failure, not a silently empty response: the WebSocket door
/// reports it as `Error::EnvelopeDecode` while still having read the
/// frame's `sessionState`.
#[test]
fn frame_parts_reject_malformed_method_responses() {
    let method_responses = serde_json::value::RawValue::from_string("[[1,2]]".to_string()).unwrap();

    assert!(Response::from_frame_parts(&method_responses, None, "abc".into()).is_err());
}

/// BITES the per-call confinement of an unreadable error body, on both
/// doors. One `error` answer without a readable `type` (missing, not a
/// string, repeated so key order would pick it, or a positional array)
/// fails only its own call as `ResultDecode`; the success beside it - a
/// created submission, say - still reads. A wrong-typed `description`
/// costs nothing: the readable type still classifies the refusal.
#[test]
fn an_unreadable_error_body_fails_only_its_own_call() {
    let bodies = [
        r"{}",
        r#"{"type":42}"#,
        r#"{"type":"serverPartialFail","type":"serverFail"}"#,
        r#"["serverFail"]"#,
        r"7",
    ];
    for body in bodies {
        let entries = format!(
            r#"[["Test/get",{{"accountId":"A1","state":"s1","list":[{{"id":"t1"}}],"notFound":[]}},"s0"],["error",{body},"s1"]]"#
        );
        let envelope: Response = serde_json::from_str(&format!(
            r#"{{"sessionState":"abc","methodResponses":{entries}}}"#
        ))
        .unwrap_or_else(|err| panic!("{body}: the envelope decodes: {err}"));
        let frame = Response::from_frame_parts(
            &serde_json::value::RawValue::from_string(entries).unwrap(),
            None,
            "abc".into(),
        )
        .unwrap_or_else(|err| panic!("{body}: the frame decodes: {err}"));
        for mut response in [envelope, frame] {
            let ok = response.get(&make_handle::<TestGet>("s0")).expect(body);
            assert_eq!(ok.list().len(), 1);
            let err = response.get(&make_handle::<TestGet>("s1")).unwrap_err();
            assert!(
                matches!(err, Error::ResultDecode { ref call_id, .. } if call_id == "s1"),
                "{body}: got {err:?}"
            );
        }
    }
    for ancillary in [r#""description":42,"limit":[]"#, r#""description":1e400"#] {
        let mut response: Response = serde_json::from_str(&format!(
            r#"{{"sessionState":"abc","methodResponses":[["error",{{"type":"forbidden",{ancillary}}},"s0"]]}}"#
        ))
        .unwrap();
        let err = response.get(&make_handle::<TestGet>("s0")).unwrap_err();
        assert!(
            matches!(&err, Error::Method(error)
                if matches!(error.error_type(), crate::core::error::MethodErrorType::Forbidden)
                    && error.description().is_none()
                    && error.limit().is_none()),
            "{ancillary}: got {err:?}"
        );
    }
}

#[test]
fn response_get_returns_call_not_found_for_wrong_id() {
    let raw_json = json!({
        "sessionState": "abc",
        "methodResponses": [
            ["Test/get", {"accountId": "A1", "state": "s1", "list": [], "notFound": []}, "s0"]
        ]
    });

    let mut response: Response = serde_json::from_value(raw_json).unwrap();
    let handle = make_handle::<TestGet>("s99");
    let err = response.get(&handle).unwrap_err();

    assert!(matches!(err, Error::CallNotFound(id) if id == "s99"));
}

#[test]
fn response_get_returns_method_error() {
    let raw_json = json!({
        "sessionState": "abc",
        "methodResponses": [
            ["error", {"type": "unknownMethod"}, "s0"]
        ]
    });

    let mut response: Response = serde_json::from_value(raw_json).unwrap();
    let handle = make_handle::<TestGet>("s0");
    let err = response.get(&handle).unwrap_err();

    assert!(matches!(err, Error::Method(_)));
}

#[test]
fn response_mixed_success_and_error() {
    let raw_json = json!({
        "sessionState": "abc",
        "methodResponses": [
            ["Test/get", {
                "accountId": "A1",
                "state": "s1",
                "list": [{"id": "t1"}],
                "notFound": []
            }, "s0"],
            ["error", {"type": "unknownMethod"}, "s1"],
            ["Test/query", {
                "accountId": "A1",
                "queryState": "q1",
                "canCalculateChanges": true,
                "position": 0,
                "ids": ["t1", "t2"]
            }, "s2"]
        ]
    });

    let mut response: Response = serde_json::from_value(raw_json).unwrap();

    let handle_get = make_handle::<TestGet>("s0");
    let get_result = response.get(&handle_get).unwrap();
    assert_eq!(get_result.list().len(), 1);

    let handle_err = make_handle::<TestGet>("s1");
    assert!(matches!(response.get(&handle_err), Err(Error::Method(_))));

    let handle_query = make_handle::<TestQuery>("s2");
    let query_result = response.get(&handle_query).unwrap();
    assert_eq!(query_result.ids().len(), 2);
}

#[test]
fn response_get_consumes_entry() {
    let raw_json = json!({
        "sessionState": "abc",
        "methodResponses": [
            ["Test/get", {
                "accountId": "A1",
                "state": "s1",
                "list": [],
                "notFound": []
            }, "s0"]
        ]
    });

    let mut response: Response = serde_json::from_value(raw_json).unwrap();
    let handle = make_handle::<TestGet>("s0");

    let _ = response.get(&handle).unwrap();

    assert!(matches!(response.get(&handle), Err(Error::CallNotFound(_))));
}

/// BITES the call-level contradiction. A call with no implicit slot that the
/// server answered more than once has no outcome: list order would otherwise
/// pick one. Every read of it says so, not only the first, and a read
/// returns the request-stamped context so a write is classified uncertain.
#[test]
fn a_call_answered_more_than_once_is_contradicted_for_every_read() {
    let raw = json!({
        "sessionState": "session-1",
        "methodResponses": [
            ["Test/get", {"accountId": "A1", "state": "s1", "list": [{"id": "first"}], "notFound": []}, "c0"],
            ["Test/get", {"accountId": "A1", "state": "s1", "list": [{"id": "x"}], "notFound": []}, "c1"],
            ["Test/get", {"accountId": "A1", "state": "s1", "list": [{"id": "second"}], "notFound": []}, "c0"]
        ]
    });
    let mut response: Response = serde_json::from_value(raw).expect("response decodes");
    let handle = make_handle::<TestGet>("c0");
    for _ in 0..2 {
        assert!(matches!(
            response.get(&handle),
            Err(Error::CallContradicted { call_id, context })
                if call_id == "c0" && context.method == "Test/get" && !context.write
        ));
    }
    // An unrelated call is untouched by its neighbour's contradiction.
    let other = response.get(&make_handle::<TestGet>("c1")).expect("c1");
    assert_eq!(other.list()[0].id.as_deref(), Some("x"));
}

#[cfg(feature = "mail")]
mod implicit {
    use super::*;
    use crate::core::request::ImplicitSlot;
    use crate::email::EmailSet;
    use crate::email_submission::EmailSubmissionSet;

    const SUBMITTED: &str =
        "[\"EmailSubmission/set\", {\"accountId\": \"A1\", \"newState\": \"s1\"}, \"c0\"]";
    const FILED: &str = "[\"Email/set\", {\"accountId\": \"A1\", \"newState\": \"e2\"}, \"c0\"]";

    fn answers(entries: &[&str]) -> Response {
        let entries = entries
            .iter()
            .map(|entry| serde_json::from_str::<serde_json::Value>(entry).unwrap())
            .collect::<Vec<_>>();
        serde_json::from_value(json!({"sessionState": "s", "methodResponses": entries})).unwrap()
    }

    fn error(kind: &str) -> String {
        format!("[\"error\", {{\"type\": \"{kind}\"}}, \"c0\"]")
    }

    fn submission(slot: bool) -> crate::core::request::CallHandle<EmailSubmissionSet> {
        let mut handle = make_handle::<EmailSubmissionSet>("c0");
        handle.wire_account = Some("A1".into());
        if slot {
            handle.implicit = Some(ImplicitSlot {
                method: "Email/set".into(),
                wire_account: Some("A1".into()),
                account_id: "test".into(),
                guarded: false,
            });
        }
        handle
    }

    /// The one legal multi-answer shape: the submission's own answer, then
    /// the implicit filing it asked for. Both read, each once.
    #[test]
    fn a_requested_implicit_answer_is_read_beside_the_explicit_one() {
        let handle = submission(true);
        let mut response = answers(&[SUBMITTED, FILED]);
        response.get(&handle).expect("submission");
        let filed = response.get_method::<EmailSet>(&handle).expect("filing");
        assert_eq!(
            filed.new_state().map(crate::core::id::ObjectState::as_str),
            Some("e2")
        );
        assert!(matches!(
            response.get_method::<EmailSet>(&handle),
            Err(Error::CallNotFound(_))
        ));
        // Without a requested slot there is no implicit answer to read.
        assert!(matches!(
            answers(&[SUBMITTED]).get_method::<EmailSet>(&submission(false)),
            Err(Error::CallNotFound(_))
        ));
    }

    /// BITES every attribution rule. Each row is the server's answers, then
    /// whether the explicit and the implicit read are contradicted.
    #[test]
    fn answers_that_cannot_be_attributed_contradict_the_slot_they_could_belong_to() {
        let state_mismatch = error("stateMismatch");
        let forbidden = error("forbidden");
        let unknown = error("unknownMethod");
        let stray = "[\"Email/get\", {\"accountId\": \"A1\", \"state\": \"x\", \"list\": [], \"notFound\": []}, \"c0\"]";
        let from_account = error("fromAccountNotFound");
        let unreadable = "[\"error\", {\"description\": \"no type\"}, \"c0\"]";
        let cases: [(&[&str], bool, bool); 11] = [
            // An error whose type cannot be read may be fromAccountNotFound
            // or a second submission answer: never the filing's.
            (&[SUBMITTED, unreadable], true, true),
            // A stray answer under another name cannot be a second
            // submission answer: the send stays proven, the filing is not.
            (&[SUBMITTED, stray], false, true),
            // An implicit /set takes no fromAccountId: this error is the
            // explicit call's.
            (&[SUBMITTED, &from_account], true, true),
            // A guarded write refused and accepted: neither is the outcome.
            (&[&state_mismatch, SUBMITTED], true, true),
            (&[SUBMITTED, SUBMITTED, FILED], true, true),
            // A filing answered twice keeps the proven submission.
            (&[SUBMITTED, FILED, FILED], false, true),
            // An anonymous error beside a named filing could be either call's.
            (&[SUBMITTED, FILED, &forbidden], true, true),
            // The unguarded implicit call cannot fail a state check, so this
            // is a second answer to the submission.
            (&[SUBMITTED, &state_mismatch], true, true),
            // A wrong-named first answer proves no submission to file after.
            (
                &[
                    "[\"Email/set\", {\"accountId\": \"A1\", \"newState\": \"e2\"}, \"c0\"]",
                    &unknown,
                ],
                true,
                true,
            ),
            // A plausible implicit refusal is the filing's own answer.
            (&[SUBMITTED, &forbidden], false, false),
            (&[SUBMITTED], false, false),
        ];
        for (entries, explicit, implicit) in cases {
            let handle = submission(true);
            let mut response = answers(entries);
            let first = response.get(&handle);
            assert_eq!(
                matches!(first, Err(Error::CallContradicted { .. })),
                explicit,
                "{entries:?}: {first:?}"
            );
            let second = response.get_method::<EmailSet>(&handle);
            assert_eq!(
                matches!(second, Err(Error::CallContradicted { context, .. }) if context.method == "Email/set" && context.write),
                implicit,
                "{entries:?}: {second:?}"
            );
            // A contradicted group never touches refusal history.
            if explicit {
                assert!(
                    handle.method_refusals.lock().unwrap().is_empty(),
                    "{entries:?}"
                );
            }
        }
        // Under a call that asked for no implicit answer, a trailing error
        // may be a second answer to the call; a trailing success under
        // another name cannot be, and belongs to nothing.
        let handle = submission(false);
        assert!(matches!(
            answers(&[SUBMITTED, &forbidden]).get(&handle),
            Err(Error::CallContradicted { context, .. }) if context.write
        ));
        let mut response = answers(&[SUBMITTED, FILED]);
        response.get(&handle).expect("the submission stands");
        assert!(matches!(
            response.get_method::<EmailSet>(&handle),
            Err(Error::CallNotFound(_))
        ));
    }
}

#[test]
fn response_get_rejects_a_method_name_mismatch() {
    let raw_json = json!({
        "sessionState": "abc",
        "methodResponses": [
            ["Definitely/not-what-was-asked", {
                "accountId": "A1",
                "state": "s1",
                "list": [{"id": "t1", "name": "hello"}],
                "notFound": []
            }, "s0"]
        ]
    });

    let mut response: Response = serde_json::from_value(raw_json).unwrap();
    let handle = make_handle::<TestGet>("s0");
    let err = response
        .get::<TestGet>(&handle)
        .expect_err("a mismatched method name must be rejected");
    assert!(matches!(
        err,
        Error::UnexpectedMethodResponse {
            call_id,
            expected: "Test/get",
            actual,
            write: false,
        } if call_id == "s0" && actual == "Definitely/not-what-was-asked"
    ));
}

/// `None` omits `accountId` from the answer; `Some(null)` sends it as null.
fn answer_for(account: Option<serde_json::Value>) -> Response {
    let mut args = json!({"state": "s1", "list": [], "notFound": []});
    if let Some(account) = account {
        args["accountId"] = account;
    }
    serde_json::from_value(json!({
        "sessionState": "abc",
        "methodResponses": [["Test/get", args, "s0"]]
    }))
    .unwrap()
}

/// BITES the account check. A success answer filed under the right call id
/// and method but naming another account (or an empty, or no, account) is
/// refused: a colleague's request must never have the user's own same-id
/// objects qualified as the colleague's. Removing `check_account_echo` lets
/// every refused row through.
#[test]
fn response_get_rejects_an_answer_for_another_account() {
    for (echo, accepted) in [
        (Some(json!("A1")), true),
        (Some(json!("A2")), false),
        (Some(json!("")), false),
        (Some(serde_json::Value::Null), false),
        (Some(json!(7)), false),
        (None, false),
    ] {
        let mut handle = make_handle::<TestGet>("s0");
        handle.wire_account = Some("A1".into());
        let result = answer_for(echo.clone()).get::<TestGet>(&handle);
        if accepted {
            result.expect("the addressed account's answer");
        } else {
            let error = result.expect_err("another account's answer");
            assert!(
                matches!(
                    &error,
                    Error::ResponseAccountMismatch { call_id, expected, write: false, .. }
                        if call_id == "s0" && expected == "A1"
                ),
                "{echo:?}: {error:?}"
            );
        }
    }
}

/// `Principal/getAvailability` may omit the echo (draft-26 s2.2 specifies
/// `list` alone), but one it supplies is still compared.
#[test]
fn availability_answers_may_omit_the_account_echo_but_not_contradict_it() {
    type Availability = crate::principal::availability::PrincipalGetAvailabilityRequest;
    let answer = |args: serde_json::Value| -> Response {
        serde_json::from_value(json!({
            "sessionState": "abc",
            "methodResponses": [["Principal/getAvailability", args, "s0"]]
        }))
        .unwrap()
    };
    let mut handle = make_handle::<Availability>("s0");
    handle.wire_account = Some("A1".into());
    answer(json!({"list": []}))
        .get::<Availability>(&handle)
        .expect("draft-26 permits an answer without accountId");
    answer(json!({"accountId": "A1", "list": []}))
        .get::<Availability>(&handle)
        .expect("a matching echo");
    for echo in [json!("A2"), serde_json::Value::Null] {
        assert!(
            matches!(
                answer(json!({"accountId": echo, "list": []})).get::<Availability>(&handle),
                Err(Error::ResponseAccountMismatch { .. })
            ),
            "{echo}"
        );
    }
}

/// An accountless call has nothing to compare, whatever the answer echoes.
#[test]
fn response_get_skips_the_account_check_for_an_accountless_call() {
    let handle = make_handle::<TestGet>("s0");
    answer_for(Some(json!("anything")))
        .get::<TestGet>(&handle)
        .expect("no account was addressed");
}

use super::*;

fn envelope(payload: &str) -> String {
    format!(
        r#"<?xml version="1.0" encoding="utf-8"?>
<s:Envelope xmlns:s="http://schemas.xmlsoap.org/soap/envelope/"><s:Header/><s:Body>{payload}</s:Body></s:Envelope>"#
    )
}

fn subscribe(messages: &str) -> String {
    envelope(&format!(
        r#"<m:SubscribeResponse xmlns:m="m" xmlns:t="t"><m:ResponseMessages>{messages}</m:ResponseMessages></m:SubscribeResponse>"#
    ))
}

fn success(ids: &[&str]) -> String {
    let ids: String = ids
        .iter()
        .map(|id| format!("<m:SubscriptionId>{id}</m:SubscriptionId>"))
        .collect();
    format!(
        r#"<m:SubscribeResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode>{ids}</m:SubscribeResponseMessage>"#
    )
}

fn error(code: &str) -> String {
    format!(
        r#"<m:SubscribeResponseMessage ResponseClass="Error"><m:MessageText>no</m:MessageText><m:ResponseCode>{code}</m:ResponseCode></m:SubscribeResponseMessage>"#
    )
}

fn read(xml: &str) -> SingleResultAnswer {
    interpret_single_result(xml.as_bytes(), SingleResultOp::Subscribe)
}

fn code(answer: &SingleResultAnswer) -> Option<SoapFaultCode> {
    match &answer.verdict {
        Err(EwsError::SoapFault { code, .. }) => Some(*code),
        _ => None,
    }
}

fn malformed(answer: &SingleResultAnswer) -> bool {
    matches!(answer.verdict, Err(EwsError::MalformedXml(_)))
}

#[test]
fn one_success_with_one_id_is_the_only_success() {
    let answer = read(&subscribe(&success(&["sub-1"])));
    assert!(answer.verdict.is_ok(), "{:?}", answer.verdict);
    assert!(answer.sound);
    assert_eq!(answer.ids, ["sub-1"]);
}

/// The executor's whole-response scan refused this answer before anything
/// read the success beside the error, so the created subscription was lost.
#[test]
fn a_mixed_answer_keeps_the_id_its_success_named() {
    let answer = read(&subscribe(&format!(
        "{}{}",
        success(&["live"]),
        error("ErrorServerBusy")
    )));
    assert_eq!(code(&answer), Some(SoapFaultCode::ErrorServerBusy));
    assert!(!answer.sound, "a mixed answer is not one sound outcome");
    assert_eq!(answer.ids, ["live"]);
}

#[test]
fn a_malformed_suffix_keeps_the_ids_closed_before_it() {
    let full = subscribe(&success(&["kept"]));
    let cut = &full[..full.find("</m:SubscribeResponseMessage>").unwrap() + 10];
    let answer = read(cut);
    assert!(malformed(&answer), "{:?}", answer.verdict);
    assert_eq!(answer.ids, ["kept"]);

    let mut bytes = full.into_bytes();
    let at = bytes.len() - 5;
    bytes.insert(at, 0xFF);
    let answer = interpret_single_result(&bytes, SingleResultOp::Subscribe);
    assert!(malformed(&answer), "{:?}", answer.verdict);
    assert_eq!(answer.ids, ["kept"]);
}

/// Only a direct child of the result message is a subscription id: one
/// nested in an unrelated child, under the Header, or in a fault detail is
/// evidence of nothing.
#[test]
fn ids_outside_the_result_position_are_not_collected() {
    let nested = subscribe(
        r#"<m:SubscribeResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode><m:SubscriptionId>real</m:SubscriptionId><t:Other><t:SubscriptionId>nested</t:SubscriptionId></t:Other></m:SubscribeResponseMessage>"#,
    );
    let answer = read(&nested);
    assert!(answer.verdict.is_ok(), "{:?}", answer.verdict);
    assert_eq!(answer.ids, ["real"]);

    let header = format!(
        r#"<s:Envelope xmlns:s="s"><s:Header><m:SubscribeResponseMessage><m:SubscriptionId>hdr</m:SubscriptionId></m:SubscribeResponseMessage></s:Header><s:Body>{}</s:Body></s:Envelope>"#,
        r#"<m:SubscribeResponse><m:ResponseMessages></m:ResponseMessages></m:SubscribeResponse>"#
    );
    let answer = read(&header);
    assert!(answer.ids.is_empty());
    assert!(malformed(&answer));
}

/// Two ids inside ONE result message: both are collected (an earlier
/// parser overwrote the first with the second) and the answer is refused.
#[test]
fn two_ids_in_one_message_are_both_named_and_refused() {
    let answer = read(&subscribe(&success(&["first", "second"])));
    assert!(malformed(&answer));
    assert_eq!(answer.ids, ["first", "second"]);
    let answer = read(&subscribe(&success(&["same", "same"])));
    assert!(malformed(&answer), "one id twice is still two occurrences");
    assert_eq!(answer.ids, ["same", "same"]);
}

#[test]
fn an_id_with_a_child_element_or_cdata_is_not_an_id() {
    for id in ["a<t:x/>b", "<![CDATA[a]]>"] {
        let answer = read(&subscribe(&success(&[id])));
        assert!(answer.ids.is_empty(), "{id}");
        assert!(malformed(&answer), "{id}");
    }
}

#[test]
fn a_success_must_be_coherent_and_alone() {
    let contradictory = subscribe(
        r#"<m:SubscribeResponseMessage ResponseClass="Success"><m:ResponseCode>ErrorAccessDenied</m:ResponseCode><m:SubscriptionId>x</m:SubscriptionId></m:SubscribeResponseMessage>"#,
    );
    assert!(malformed(&read(&contradictory)));
    let two_codes = subscribe(
        r#"<m:SubscribeResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode><m:ResponseCode>NoError</m:ResponseCode><m:SubscriptionId>x</m:SubscriptionId></m:SubscribeResponseMessage>"#,
    );
    assert!(malformed(&read(&two_codes)));
    let empty_code = subscribe(
        r#"<m:SubscribeResponseMessage ResponseClass="Success"><m:ResponseCode></m:ResponseCode><m:SubscriptionId>x</m:SubscriptionId></m:SubscribeResponseMessage>"#,
    );
    assert!(malformed(&read(&empty_code)));
    let second_result = subscribe(&format!(
        "{}{}",
        success(&["x"]),
        r#"<m:SubscribeResponseMessage ResponseClass="Success"/>"#
    ));
    let answer = read(&second_result);
    assert!(malformed(&answer));
    assert_eq!(answer.ids, ["x"]);
    let two_bodies = format!(
        r#"<s:Envelope xmlns:s="s"><s:Body>{0}</s:Body><s:Body>{0}</s:Body></s:Envelope>"#,
        r#"<m:SubscribeResponse><m:ResponseMessages><m:SubscribeResponseMessage ResponseClass="Success"><m:SubscriptionId>x</m:SubscriptionId></m:SubscribeResponseMessage></m:ResponseMessages></m:SubscribeResponse>"#
    );
    assert!(malformed(&read(&two_bodies)));
}

#[test]
fn a_body_fault_is_classified_and_sound_only_alone() {
    let fault = envelope(
        r#"<s:Fault><faultcode>s:Client</faultcode><faultstring>bad</faultstring></s:Fault>"#,
    );
    let answer = read(&fault);
    assert_eq!(code(&answer), Some(SoapFaultCode::Client));
    assert!(answer.sound);

    let two_codes = envelope(
        r#"<s:Fault><faultcode>s:Server</faultcode><faultcode>ErrorSubscriptionNotFound</faultcode></s:Fault>"#,
    );
    assert!(!read(&two_codes).sound, "two fault codes are ambiguous");

    let trailing = format!("{fault}junk");
    assert!(!read(&trailing).sound, "text after the root");
    let trailing = format!("{fault}<![CDATA[junk]]>");
    assert!(!read(&trailing).sound, "CDATA after the root");
    for suffix in ["<!DOCTYPE Envelope>", r#"<?xml version="1.0"?>"#] {
        let trailing = format!("{fault}{suffix}");
        assert!(!read(&trailing).sound, "{suffix} after the root");
    }
    // A processing instruction or comment after the root is valid XML.
    assert!(read(&format!("{fault}<?pi x?><!-- c -->")).sound);
    // Stray text directly in the Body, or a Header after the Body, is not.
    let stray = fault.replace("<s:Body>", "<s:Body>junk");
    assert!(!read(&stray).sound);
    let stray = fault.replace("<s:Body>", "<s:Body><![CDATA[junk]]>");
    assert!(!read(&stray).sound);
    let late_header = fault.replace("</s:Body>", "</s:Body><s:Header/>");
    assert!(!read(&late_header).sound);
    // CDATA in free text is fine.
    let cdata = fault.replace("<faultstring>bad", "<faultstring><![CDATA[bad]]>");
    assert!(read(&cdata).sound);
}

/// An empty second `SubscriptionId` is still a second occurrence: the
/// answer is refused, and the non-empty id is kept for release.
#[test]
fn an_empty_extra_id_element_still_refuses_the_answer() {
    let answer = read(&subscribe(
        r#"<m:SubscribeResponseMessage ResponseClass="Success"><m:SubscriptionId>live</m:SubscriptionId><m:SubscriptionId/></m:SubscribeResponseMessage>"#,
    ));
    assert!(malformed(&answer));
    assert_eq!(answer.ids, ["live"]);
}

/// A `ResponseClass` given twice is ambiguous, never a sound verdict; one
/// that does not unescape refuses the answer but still salvages the id.
#[test]
fn a_bad_or_doubled_response_class_is_never_sound() {
    let doubled = unsubscribe(
        r#"<m:UnsubscribeResponseMessage ResponseClass="Error" ResponseClass="Success"><m:ResponseCode>ErrorSubscriptionNotFound</m:ResponseCode></m:UnsubscribeResponseMessage>"#,
    );
    assert!(!doubled.sound);
    assert!(doubled.verdict.is_err());

    let bad = read(&subscribe(
        r#"<m:SubscribeResponseMessage ResponseClass="&bogus;"><m:SubscriptionId>live</m:SubscriptionId></m:SubscribeResponseMessage>"#,
    ));
    assert!(malformed(&bad));
    assert_eq!(bad.ids, ["live"]);

    // A bad attribute anywhere, not only on the result, unseats soundness.
    let xml = envelope(r#"<m:UnsubscribeResponse xmlns:m="m"><m:ResponseMessages><m:UnsubscribeResponseMessage ResponseClass="Error"><m:ResponseCode>ErrorSubscriptionNotFound</m:ResponseCode></m:UnsubscribeResponseMessage></m:ResponseMessages></m:UnsubscribeResponse>"#)
        .replace("<s:Body>", r#"<s:Body a="1" a="2">"#);
    let answer = interpret_single_result(xml.as_bytes(), SingleResultOp::Unsubscribe);
    assert!(!answer.sound);
}

/// Deep nesting under an ignored element is walked in linear time.
#[test]
fn deep_nesting_in_an_ignored_subtree_stays_cheap() {
    let depth = 20_000;
    let deep = format!("<x>{}{}</x>", "<y>".repeat(depth), "</y>".repeat(depth));
    let xml = envelope(&format!(
        r#"<m:SubscribeResponse><m:ResponseMessages><m:SubscribeResponseMessage ResponseClass="Success"><m:SubscriptionId>s</m:SubscriptionId>{deep}</m:SubscribeResponseMessage></m:ResponseMessages></m:SubscribeResponse>"#
    ));
    let answer = read(&xml);
    assert!(answer.verdict.is_ok(), "{:?}", answer.verdict);
}

fn unsubscribe(messages: &str) -> SingleResultAnswer {
    let xml = envelope(&format!(
        r#"<m:UnsubscribeResponse xmlns:m="m"><m:ResponseMessages>{messages}</m:ResponseMessages></m:UnsubscribeResponse>"#
    ));
    interpret_single_result(xml.as_bytes(), SingleResultOp::Unsubscribe)
}

/// A not-found code retires release debt only as the answer's one sound
/// outcome; from a mixed answer it is still reported, but unsound.
#[test]
fn an_unsubscribe_not_found_is_sound_only_as_the_single_result() {
    let gone = r#"<m:UnsubscribeResponseMessage ResponseClass="Error"><m:ResponseCode>ErrorSubscriptionNotFound</m:ResponseCode></m:UnsubscribeResponseMessage>"#;
    let answer = unsubscribe(gone);
    assert_eq!(
        code(&answer),
        Some(SoapFaultCode::ErrorSubscriptionNotFound)
    );
    assert!(answer.sound);

    let ok = r#"<m:UnsubscribeResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode></m:UnsubscribeResponseMessage>"#;
    let answer = unsubscribe(&format!("{ok}{gone}"));
    assert_eq!(
        code(&answer),
        Some(SoapFaultCode::ErrorSubscriptionNotFound)
    );
    assert!(!answer.sound);

    let answer = unsubscribe(ok);
    assert!(answer.verdict.is_ok(), "{:?}", answer.verdict);

    // The code nested away from the result position is not the verdict.
    let nested = r#"<m:UnsubscribeResponseMessage ResponseClass="Success"><m:ResponseCode>NoError</m:ResponseCode><t:Detail ResponseClass="Error"><m:ResponseCode>ErrorSubscriptionNotFound</m:ResponseCode></t:Detail></m:UnsubscribeResponseMessage>"#;
    assert!(unsubscribe(nested).verdict.is_ok());
}

#[test]
fn unsubscribed_maps_to_the_gone_code_and_invalid_does_not() {
    assert_eq!(
        SoapFaultCode::parse("ErrorSubscriptionUnsubscribed"),
        SoapFaultCode::ErrorSubscriptionNotFound
    );
    assert_eq!(
        SoapFaultCode::parse("ErrorInvalidSubscription"),
        SoapFaultCode::ErrorStreamingSubscriptionInvalid
    );
}

#[test]
fn internal_transient_error_keeps_its_own_code() {
    assert_eq!(
        SoapFaultCode::parse("ErrorInternalServerTransientError"),
        SoapFaultCode::ErrorInternalServerTransientError
    );
}
